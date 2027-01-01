package store

import (
	"cmp"
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

// ErrReservationConflict reports that reconciling a request would take over a
// resource reservation held by another request.
var ErrReservationConflict = errors.New("reservation conflict")

// Reconcile aligns database rows, callers, and resource reservations with the
// committed WAL and observed live execution scopes in three passes. Pass 1
// adopts terminal events and releases unstarted claims so their locks are freed
// before Pass 2 marks uncertain or reattaches running requests and reconciles
// their locks. Pass 3 synthesizes and synchronizes pre-claim queue state.
func (s *Store) Reconcile(ctx context.Context, liveScopes map[string]bool, now time.Time) ([]wal.ReconcileAction, error) {
	if s.wal == nil {
		return nil, ErrWALRequired
	}
	ts := normalizeNow(now).Format(fixedTimeLayout)
	var actions []wal.ReconcileAction
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var ids []string
		stateByID := map[string]contract.RequestState{}
		deployRefByID := map[string]string{}
		supersededByID := map[string]string{}
		existing := map[string]bool{}
		if err := s.queryTx(ctx, tx, "SELECT id, state, deploy_ref, superseded_by FROM requests ORDER BY id ASC", nil, func(r *sql.Rows) error {
			var id, st, ref, sup string
			if err := r.Scan(&id, &st, &ref, &sup); err != nil {
				return err
			}
			ids = append(ids, id)
			stateByID[id] = contract.RequestState(st)
			deployRefByID[id] = ref
			supersededByID[id] = sup
			existing[id] = true
			return nil
		}); err != nil {
			return fmt.Errorf("load requests for reconcile: %w", err)
		}
		resByID := map[string][]string{}
		if err := s.loadPairs(ctx, tx, "SELECT resource, request_id FROM reservations ORDER BY resource ASC", nil, func(res, id string) {
			resByID[id] = append(resByID[id], res)
		}); err != nil {
			return fmt.Errorf("load reservations for reconcile: %w", err)
		}
		callersByID := map[string][]wal.CallerRecord{}
		if err := s.queryTx(ctx, tx,
			"SELECT request_id, caller_id, idempotency_key, canceled FROM request_callers ORDER BY request_id ASC, caller_id ASC, idempotency_key ASC",
			nil,
			func(r *sql.Rows) error {
				var reqID, cID, iKey string
				var canceled int
				if err := r.Scan(&reqID, &cID, &iKey, &canceled); err != nil {
					return err
				}
				callersByID[reqID] = append(callersByID[reqID], wal.CallerRecord{
					CallerID:       cID,
					IdempotencyKey: iKey,
					Canceled:       canceled != 0,
				})
				return nil
			},
		); err != nil {
			return fmt.Errorf("load callers for reconcile: %w", err)
		}
		snapshots := make([]wal.DBSnapshot, 0, len(ids))
		for _, id := range ids {
			snapshots = append(snapshots, wal.DBSnapshot{
				RequestID:    id,
				State:        stateByID[id],
				DeployRef:    deployRefByID[id],
				SupersededBy: supersededByID[id],
				Resources:    resByID[id],
				Callers:      callersByID[id],
			})
		}

		events := s.wal.Events()
		fold, _ := foldWALWithCallers(events)
		planned, err := wal.PlanReconciliation(events, snapshots, liveScopes)
		if err != nil {
			return err
		}

		// Pre-allocate deterministic FIFO created_seq values for all synthesized rows.
		var toInsert []wal.ReconcileAction
		for _, act := range planned {
			if existing[act.RequestID] {
				continue
			}
			switch act.Kind {
			case wal.ActionAdoptTerminal, wal.ActionMarkUncertain, wal.ActionReattachRunning, wal.ActionSyncQueue:
				toInsert = append(toInsert, act)
			case wal.ActionReleaseUnstartedClaim:
				if act.RequestMeta != nil && len(act.RequestResources) > 0 {
					toInsert = append(toInsert, act)
				}
			}
		}
		seqFor := make(map[string]int64, len(toInsert))
		if len(toInsert) > 0 {
			var maxSeq int64
			if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(created_seq), 0) FROM requests").Scan(&maxSeq); err != nil {
				return fmt.Errorf("read max created_seq: %w", err)
			}
			slices.SortFunc(toInsert, func(a, b wal.ReconcileAction) int {
				if c := cmp.Compare(a.FirstSeq, b.FirstSeq); c != 0 {
					return c
				}
				return cmp.Compare(a.RequestID, b.RequestID)
			})
			for _, act := range toInsert {
				maxSeq++
				seqFor[act.RequestID] = maxSeq
			}
		}

		applied := make([]wal.ReconcileAction, 0, len(planned))

		// Pass 1: adopt terminal events and release unstarted claims first.
		for _, act := range planned {
			switch act.Kind {
			case wal.ActionAdoptTerminal:
				plansJSON, err := marshalStringSlice(act.UnresolvedPlans)
				if err != nil {
					return fmt.Errorf("marshal unresolved plans for %s: %w", act.RequestID, err)
				}
				if !existing[act.RequestID] {
					synthRes := act.RequestResources
					if len(synthRes) == 0 {
						if st := fold[act.RequestID]; st != nil {
							synthRes = st.resources
						}
					}
					resJSON, err := marshalStringSlice(synthRes)
					if err != nil {
						return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
					}
					if err := s.insertReconciledTx(ctx, tx, act, seqFor[act.RequestID], resJSON, plansJSON, ts); err != nil {
						return err
					}
				} else {
					cols := []string{"state = ?", "outcome = ?", "reason = ?"}
					args := []any{string(act.TargetState), string(act.Outcome), act.Reason}
					if len(act.UnresolvedPlans) > 0 || act.TargetState == contract.StateSucceeded {
						cols = append(cols, "unresolved_plans_json = ?")
						args = append(args, plansJSON)
					}
					if act.DeployRef != "" {
						cols = append(cols, "deploy_ref = ?")
						args = append(args, act.DeployRef)
					}
					if act.SupersededBy != "" {
						cols = append(cols, "superseded_by = ?")
						args = append(args, act.SupersededBy)
					}
					cols = append(cols, "updated_at = ?")
					args = append(args, ts, act.RequestID)
					if err := s.execTx(ctx, tx, "UPDATE requests SET "+strings.Join(cols, ", ")+" WHERE id = ?", args...); err != nil {
						return fmt.Errorf("adopt terminal %s: %w", act.RequestID, err)
					}
					if err := s.syncCallersTx(ctx, tx, act.RequestID, act.Callers, ts); err != nil {
						return err
					}
				}
				if err := s.execTx(ctx, tx, "DELETE FROM reservations WHERE request_id = ?", act.RequestID); err != nil {
					return fmt.Errorf("release reservations for %s: %w", act.RequestID, err)
				}
				applied = append(applied, act)
			case wal.ActionReleaseUnstartedClaim:
				if !existing[act.RequestID] {
					if act.RequestMeta == nil || len(act.RequestResources) == 0 {
						continue
					}
					resJSON, err := marshalStringSlice(act.RequestResources)
					if err != nil {
						return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
					}
					if err := s.insertReconciledTx(ctx, tx, act, seqFor[act.RequestID], resJSON, "[]", ts); err != nil {
						return err
					}
				} else {
					if err := s.execTx(
						ctx, tx,
						"UPDATE requests SET state = ?, outcome = '', updated_at = ? WHERE id = ?",
						string(contract.StateQueued), ts, act.RequestID,
					); err != nil {
						return fmt.Errorf("release unstarted claim %s: %w", act.RequestID, err)
					}
					if err := s.syncCallersTx(ctx, tx, act.RequestID, act.Callers, ts); err != nil {
						return err
					}
				}
				if err := s.execTx(ctx, tx, "DELETE FROM reservations WHERE request_id = ?", act.RequestID); err != nil {
					return fmt.Errorf("release reservations for %s: %w", act.RequestID, err)
				}
				applied = append(applied, act)
			}
		}

		// Pass 2: mark uncertain or reattach running requests and reconcile locks.
		for _, act := range planned {
			if act.Kind != wal.ActionMarkUncertain && act.Kind != wal.ActionReattachRunning {
				continue
			}
			if !existing[act.RequestID] {
				synthRes := act.Resources
				if len(synthRes) == 0 && len(act.RequestResources) > 0 {
					synthRes = act.RequestResources
				}
				resJSON, err := marshalStringSlice(synthRes)
				if err != nil {
					return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
				}
				if err := s.insertReconciledTx(ctx, tx, act, seqFor[act.RequestID], resJSON, "[]", ts); err != nil {
					return err
				}
			} else {
				cols := []string{"state = ?", "outcome = ?"}
				args := []any{string(act.TargetState), string(act.Outcome)}
				if act.Reason != "" {
					cols = append(cols, "reason = ?")
					args = append(args, act.Reason)
				}
				if act.DeployRef != "" {
					cols = append(cols, "deploy_ref = ?")
					args = append(args, act.DeployRef)
				}
				cols = append(cols, "updated_at = ?")
				args = append(args, ts, act.RequestID)
				if err := s.execTx(ctx, tx, "UPDATE requests SET "+strings.Join(cols, ", ")+" WHERE id = ?", args...); err != nil {
					return fmt.Errorf("reconcile %s: %w", act.RequestID, err)
				}
				if err := s.syncCallersTx(ctx, tx, act.RequestID, act.Callers, ts); err != nil {
					return err
				}
			}
			if err := s.reconcileLocksTx(ctx, tx, act, ts); err != nil {
				return err
			}
			applied = append(applied, act)
		}

		// Pass 3: synthesize and synchronize pre-claim queue state.
		for _, act := range planned {
			if act.Kind != wal.ActionSyncQueue {
				continue
			}
			if !existing[act.RequestID] {
				resJSON, err := marshalStringSlice(act.RequestResources)
				if err != nil {
					return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
				}
				if err := s.insertReconciledTx(ctx, tx, act, seqFor[act.RequestID], resJSON, "[]", ts); err != nil {
					return err
				}
			} else {
				if err := s.execTx(
					ctx, tx,
					"UPDATE requests SET state = ?, updated_at = ? WHERE id = ?",
					string(act.TargetState), ts, act.RequestID,
				); err != nil {
					return fmt.Errorf("sync queue %s: %w", act.RequestID, err)
				}
				if err := s.syncCallersTx(ctx, tx, act.RequestID, act.Callers, ts); err != nil {
					return err
				}
			}
			applied = append(applied, act)
		}

		// Pass 4: reconcile complete rollback-refusal hold rows (including
		// pending terminal-latch holds and metadata repair) from the WAL.
		// Terminal latches for requests already terminal in the DB are treated
		// as historical so holds cleared before EventClearHold existed are not
		// resurrected.
		pendingTerminalIDs := make(map[string]bool)
		for _, act := range planned {
			if act.Kind == wal.ActionAdoptTerminal && (!existing[act.RequestID] || !stateByID[act.RequestID].IsTerminal()) {
				pendingTerminalIDs[act.RequestID] = true
			}
		}
		var dbHolds []wal.DBHold
		if err := s.queryTx(ctx, tx, "SELECT target_key, ref, reason, request_id, recorded_at FROM failed_deploys ORDER BY target_key ASC, ref ASC", nil, func(r *sql.Rows) error {
			var h wal.DBHold
			var recordedAt string
			if err := r.Scan(&h.TargetKey, &h.Ref, &h.Reason, &h.RequestID, &recordedAt); err != nil {
				return err
			}
			parsed, parseErr := time.Parse(time.RFC3339Nano, recordedAt)
			if parseErr != nil {
				return fmt.Errorf("parse failed deploy recorded_at for (%s, %s): %w", h.TargetKey, h.Ref, parseErr)
			}
			h.RecordedAt = parsed.UTC()
			dbHolds = append(dbHolds, h)
			return nil
		}); err != nil {
			return fmt.Errorf("load failed_deploys for reconcile: %w", err)
		}
		holdActions, err := wal.PlanHoldReconciliation(events, dbHolds, pendingTerminalIDs)
		if err != nil {
			return err
		}
		for _, h := range holdActions {
			if h.Hold {
				recTS := h.RecordedAt.UTC().Format(fixedTimeLayout)
				if err := s.execTx(
					ctx, tx,
					`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at)
					 VALUES (?, ?, ?, ?, ?)
					 ON CONFLICT (target_key, ref) DO UPDATE SET
						reason = excluded.reason,
						request_id = excluded.request_id,
						recorded_at = excluded.recorded_at`,
					h.TargetKey, h.DeployRef, h.Reason, h.RequestID, recTS,
				); err != nil {
					return fmt.Errorf("reconcile hold (%s, %s): %w", h.TargetKey, h.DeployRef, err)
				}
			} else {
				if err := s.execTx(
					ctx, tx,
					"DELETE FROM failed_deploys WHERE target_key = ? AND ref = ?",
					h.TargetKey, h.DeployRef,
				); err != nil {
					return fmt.Errorf("reconcile clear hold (%s, %s): %w", h.TargetKey, h.DeployRef, err)
				}
			}
		}

		actions = applied
		return nil
	})
	if err != nil {
		return nil, err
	}
	return actions, nil
}

func (s *Store) insertReconciledTx(ctx context.Context, tx *sql.Tx, act wal.ReconcileAction, seq int64, resJSON, plansJSON, ts string) error {
	callerID := "wal-reconcile"
	idemKey := "wal-reconcile:" + act.RequestID
	class, prio := string(contract.ClassOperator), 0
	op := "reconciled"
	target := act.TargetKey
	joinKey := ""
	callerRef := ""
	deployRef := act.DeployRef
	notBeforeStr := ""
	createdAtStr := ts
	if !act.CreatedAt.IsZero() {
		createdAtStr = act.CreatedAt.UTC().Format(fixedTimeLayout)
	}
	if m := act.RequestMeta; m != nil {
		p, err := m.Class.Priority()
		if err != nil {
			return fmt.Errorf("reconciled request %s metadata: %w", act.RequestID, err)
		}
		callerID = m.CallerID
		idemKey = m.IdempotencyKey
		class, prio = string(m.Class), p
		op = m.Operation
		if target == "" {
			target = m.TargetKey
		}
		joinKey = m.JoinKey
		callerRef = m.CallerDeployRef
		if deployRef == "" {
			deployRef = m.CallerDeployRef
		}
		notBeforeStr = formatOptionalTime(m.NotBefore)
	} else if deployRef != "" {
		class, prio = string(contract.ClassDeploy), 1
	}
	if target == "" {
		target = "reconciled"
	}
	if err := s.execTx(
		ctx, tx,
		`INSERT INTO requests (
			id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
			join_key, caller_deploy_ref, deploy_ref, resources_json, state, outcome, not_before, reason, superseded_by,
			unresolved_plans_json, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		act.RequestID, seq, callerID, idemKey, class, prio, op, target, joinKey, callerRef, deployRef, resJSON,
		string(act.TargetState), string(act.Outcome), notBeforeStr, act.Reason, act.SupersededBy, plansJSON, createdAtStr, ts,
	); err != nil {
		return fmt.Errorf("insert reconciled request %s: %w", act.RequestID, err)
	}
	callers := act.Callers
	if len(callers) == 0 && act.RequestMeta != nil {
		callers = act.RequestMeta.Callers
		if len(callers) == 0 {
			callers = []wal.CallerRecord{{CallerID: act.RequestMeta.CallerID, IdempotencyKey: act.RequestMeta.IdempotencyKey}}
		}
	}
	return s.syncCallersTx(ctx, tx, act.RequestID, callers, createdAtStr)
}

func (s *Store) syncCallersTx(ctx context.Context, tx *sql.Tx, requestID string, callers []wal.CallerRecord, createdAtStr string) error {
	for _, c := range callers {
		canceled := 0
		if c.Canceled {
			canceled = 1
		}
		if err := s.execTx(
			ctx, tx,
			`INSERT INTO request_callers (request_id, caller_id, idempotency_key, canceled, created_at)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (request_id, caller_id, idempotency_key) DO UPDATE SET canceled = excluded.canceled`,
			requestID, c.CallerID, c.IdempotencyKey, canceled, createdAtStr,
		); err != nil {
			return fmt.Errorf("sync reconciled caller (%s, %s) for %s: %w", c.CallerID, c.IdempotencyKey, requestID, err)
		}
	}
	return nil
}

func (s *Store) reconcileLocksTx(ctx context.Context, tx *sql.Tx, act wal.ReconcileAction, ts string) error {
	if err := s.execTx(ctx, tx, "DELETE FROM reservations WHERE request_id = ?", act.RequestID); err != nil {
		return fmt.Errorf("clear reservations for %s: %w", act.RequestID, err)
	}
	for _, res := range act.Resources {
		var holder string
		err := tx.QueryRowContext(ctx, s.rebind("SELECT request_id FROM reservations WHERE resource = ?"), res).Scan(&holder)
		if err == nil {
			if holder != act.RequestID {
				return fmt.Errorf("%w: resource %q held by %s while reconciling %s", ErrReservationConflict, res, holder, act.RequestID)
			}
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check reservation %q for %s: %w", res, act.RequestID, err)
		}
		if err := s.execTx(
			ctx, tx,
			"INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)",
			res, act.RequestID, ts,
		); err != nil {
			return fmt.Errorf("insert reservation %q for %s: %w", res, act.RequestID, err)
		}
	}
	return nil
}

func marshalStringSlice(in []string) (string, error) {
	if len(in) == 0 {
		return "[]", nil
	}
	b, err := jsonv2.Marshal(in, jsonv2.Deterministic(true))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

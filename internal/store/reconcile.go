package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

// ErrReservationConflict reports that reconciling a request would take over a
// resource reservation held by another request.
var ErrReservationConflict = errors.New("reservation conflict")

// Reconcile aligns database rows and resource reservations with the committed
// WAL and observed live execution scopes in two passes. Pass 1 adopts terminal
// events and releases unstarted claims so their locks are freed before Pass 2
// marks uncertain or reattaches running requests and reconciles their locks.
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
		existing := map[string]bool{}
		if err := s.queryTx(ctx, tx, "SELECT id, state, deploy_ref FROM requests ORDER BY id ASC", nil, func(r *sql.Rows) error {
			var id, st, ref string
			if err := r.Scan(&id, &st, &ref); err != nil {
				return err
			}
			ids = append(ids, id)
			stateByID[id] = contract.RequestState(st)
			deployRefByID[id] = ref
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
		snapshots := make([]wal.DBSnapshot, 0, len(ids))
		for _, id := range ids {
			snapshots = append(snapshots, wal.DBSnapshot{
				RequestID: id,
				State:     stateByID[id],
				DeployRef: deployRefByID[id],
				Resources: resByID[id],
			})
		}

		events := s.wal.Events()
		fold := foldWALEvents(events)
		planned, err := wal.PlanReconciliation(events, snapshots, liveScopes)
		if err != nil {
			return err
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
					var synthRes []string
					if st := fold[act.RequestID]; st != nil {
						synthRes = st.resources
					}
					resJSON, err := marshalStringSlice(synthRes)
					if err != nil {
						return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
					}
					if err := s.insertReconciledTx(ctx, tx, act, resJSON, plansJSON, ts); err != nil {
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
					cols = append(cols, "updated_at = ?")
					args = append(args, ts, act.RequestID)
					if err := s.execTx(ctx, tx, "UPDATE requests SET "+strings.Join(cols, ", ")+" WHERE id = ?", args...); err != nil {
						return fmt.Errorf("adopt terminal %s: %w", act.RequestID, err)
					}
				}
				if err := s.execTx(ctx, tx, "DELETE FROM reservations WHERE request_id = ?", act.RequestID); err != nil {
					return fmt.Errorf("release reservations for %s: %w", act.RequestID, err)
				}
				if act.LatchFailedDeploy && act.TargetKey != "" && act.DeployRef != "" {
					fdReason := act.Reason
					if fdReason == "" {
						fdReason = "deploy finished with state " + string(act.TargetState)
					}
					if err := s.execTx(
						ctx, tx,
						`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at)
						 VALUES (?, ?, ?, ?, ?) ON CONFLICT (target_key, ref) DO NOTHING`,
						act.TargetKey, act.DeployRef, fdReason, act.RequestID, ts,
					); err != nil {
						return fmt.Errorf("record failed deploy for %s: %w", act.RequestID, err)
					}
				}
				applied = append(applied, act)
			case wal.ActionReleaseUnstartedClaim:
				if !existing[act.RequestID] {
					continue
				}
				if err := s.execTx(
					ctx, tx,
					"UPDATE requests SET state = ?, outcome = '', updated_at = ? WHERE id = ?",
					string(contract.StateQueued), ts, act.RequestID,
				); err != nil {
					return fmt.Errorf("release unstarted claim %s: %w", act.RequestID, err)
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
				resJSON, err := marshalStringSlice(act.Resources)
				if err != nil {
					return fmt.Errorf("marshal resources for %s: %w", act.RequestID, err)
				}
				if err := s.insertReconciledTx(ctx, tx, act, resJSON, "[]", ts); err != nil {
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
			}
			if err := s.reconcileLocksTx(ctx, tx, act, ts); err != nil {
				return err
			}
			applied = append(applied, act)
		}

		actions = applied
		return nil
	})
	if err != nil {
		return nil, err
	}
	return actions, nil
}

func (s *Store) insertReconciledTx(ctx context.Context, tx *sql.Tx, act wal.ReconcileAction, resJSON, plansJSON, ts string) error {
	var nextSeq int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(created_seq), 0) + 1 FROM requests").Scan(&nextSeq); err != nil {
		return fmt.Errorf("allocate created_seq for %s: %w", act.RequestID, err)
	}
	callerID := "wal-reconcile"
	idemKey := "wal-reconcile:" + act.RequestID
	class, prio := string(contract.ClassOperator), 0
	op := "reconciled"
	target := act.TargetKey
	joinKey := ""
	callerRef := ""
	deployRef := act.DeployRef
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
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, '', ?, ?, ?)`,
		act.RequestID, nextSeq, callerID, idemKey, class, prio, op, target, joinKey, callerRef, deployRef, resJSON,
		string(act.TargetState), string(act.Outcome), act.Reason, plansJSON, ts, ts,
	); err != nil {
		return fmt.Errorf("insert reconciled request %s: %w", act.RequestID, err)
	}
	if m := act.RequestMeta; m != nil {
		callers := m.Callers
		if len(callers) == 0 {
			callers = []wal.CallerRecord{{CallerID: m.CallerID, IdempotencyKey: m.IdempotencyKey}}
		}
		for _, c := range callers {
			canceled := 0
			if c.Canceled {
				canceled = 1
			}
			if err := s.execTx(
				ctx, tx,
				`INSERT INTO request_callers (request_id, caller_id, idempotency_key, canceled, created_at)
				 VALUES (?, ?, ?, ?, ?)
				 ON CONFLICT (request_id, caller_id, idempotency_key) DO NOTHING`,
				act.RequestID, c.CallerID, c.IdempotencyKey, canceled, ts,
			); err != nil {
				return fmt.Errorf("insert reconciled caller (%s, %s) for %s: %w", c.CallerID, c.IdempotencyKey, act.RequestID, err)
			}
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

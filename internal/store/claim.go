package store

import (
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

var (
	ErrWALRequired         = errors.New("wal log is required")
	ErrReservationConflict = errors.New("reservation conflict")
)

// Reservation represents one active resource lock held by a request.
type Reservation struct {
	Resource   string
	RequestID  string
	AcquiredAt time.Time
}

// Contention explains why no ready request could claim its resource chain.
type Contention struct {
	Code                 contract.ContentionCode
	RequestID            string
	ConflictingResources []string
	HolderRequestIDs     []string
}

// ClaimResult reports the outcome of ClaimNext.
type ClaimResult struct {
	Claimed    bool
	Request    Request
	Contention *Contention
}

// CompleteInput describes a terminal execution outcome to record after claim.
type CompleteInput struct {
	RequestID       string
	State           contract.RequestState
	Outcome         contract.Outcome
	Reason          string
	UnresolvedPlans []string
	ViaReconcile    bool
	Now             time.Time
}

// ClaimNext atomically claims the highest-priority ready queued request whose
// entire resource chain is free, writing WAL events before DB updates.
func (s *Store) ClaimNext(ctx context.Context, now time.Time) (ClaimResult, error) {
	if s.wal == nil {
		return ClaimResult{}, ErrWALRequired
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var result ClaimResult
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		candidates, err := s.loadQueuedTx(ctx, tx)
		if err != nil {
			return err
		}
		ready := make([]Request, 0, len(candidates))
		deployBlockers := make(map[string][]string)
		for _, c := range candidates {
			if !c.NotBefore.IsZero() && c.NotBefore.After(normNow) {
				continue
			}
			ready = append(ready, c)
			if c.Class == contract.ClassDeploy {
				for _, r := range c.Resources {
					deployBlockers[r] = append(deployBlockers[r], c.ID)
				}
			}
		}
		locks, err := s.loadLockPairsTx(ctx, tx)
		if err != nil {
			return err
		}
		reserved := make(map[string]string, len(locks))
		for _, l := range locks {
			reserved[l.resource] = l.requestID
		}
		var first *Contention
		for _, c := range ready {
			conflicts, holders := findConflicts(c, reserved, deployBlockers)
			if len(conflicts) > 0 {
				if first == nil {
					first = &Contention{Code: contract.ContentionBusyRetryable, RequestID: c.ID, ConflictingResources: conflicts, HolderRequestIDs: holders}
				}
				continue
			}
			if _, err := s.wal.Append(ctx, wal.Event{Time: normNow, Kind: wal.EventClaim, RequestID: c.ID}); err != nil {
				return err
			}
			if _, err := s.wal.Append(ctx, wal.Event{Time: normNow, Kind: wal.EventReserve, RequestID: c.ID, Resources: c.Resources}); err != nil {
				return err
			}
			for _, r := range c.Resources {
				if _, err := tx.ExecContext(ctx, s.rebind("INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)"), r, c.ID, nowStr); err != nil {
					return fmt.Errorf("insert reservation %q for %s: %w", r, c.ID, err)
				}
			}
			if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET state = ?, updated_at = ? WHERE id = ?"), string(contract.StateRunning), nowStr, c.ID); err != nil {
				return fmt.Errorf("mark request %s running: %w", c.ID, err)
			}
			c.State, c.UpdatedAt = contract.StateRunning, normNow
			result = ClaimResult{Claimed: true, Request: c}
			return nil
		}
		result = ClaimResult{Claimed: false, Contention: first}
		return nil
	})
	return result, err
}

// MarkStarted appends EventStart if missing before updating updated_at.
func (s *Store) MarkStarted(ctx context.Context, requestID string, now time.Time) (Request, error) {
	return s.withWALReqTx(ctx, requestID, now, func(tx *sql.Tx, req *Request, normNow time.Time, nowStr string) error {
		if req.State != contract.StateRunning {
			return fmt.Errorf("%w: mark started requires running state, got %s", contract.ErrInvalidTransition, req.State)
		}
		var claimed, started bool
		for _, ev := range s.wal.Events() {
			if ev.RequestID != requestID {
				continue
			}
			switch ev.Kind {
			case wal.EventClaim:
				claimed = true
			case wal.EventStart:
				started = true
			case wal.EventTerminal, wal.EventOverride, wal.EventUncertain:
				return fmt.Errorf("%w: wal already recorded %s for %s", contract.ErrInvalidTransition, ev.Kind, requestID)
			}
		}
		if !claimed {
			return fmt.Errorf("%w: wal missing prior claim for %s", ErrInvalidRequest, requestID)
		}
		if !started {
			if _, err := s.wal.Append(ctx, wal.Event{Time: normNow, Kind: wal.EventStart, RequestID: requestID}); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET updated_at = ? WHERE id = ?"), nowStr, requestID); err != nil {
			return fmt.Errorf("update started request %s: %w", requestID, err)
		}
		req.UpdatedAt = normNow
		return nil
	})
}

// MarkUncertain appends EventUncertain and marks the request uncertain while
// retaining all reservations.
func (s *Store) MarkUncertain(ctx context.Context, requestID, reason string, now time.Time) (Request, error) {
	if err := requireTrimmed("reason", reason); err != nil {
		return Request{}, err
	}
	return s.withWALReqTx(ctx, requestID, now, func(tx *sql.Tx, req *Request, normNow time.Time, nowStr string) error {
		if err := contract.ValidateTransition(req.State, contract.StateUncertain, contract.TransitionOptions{}); err != nil {
			return err
		}
		if err := s.ensureNoWALEvents(requestID, wal.EventUncertain, wal.EventTerminal, wal.EventOverride); err != nil {
			return err
		}
		locks, err := s.loadLockPairsTx(ctx, tx)
		if err != nil {
			return err
		}
		var held []string
		for _, l := range locks {
			if l.requestID == requestID {
				held = append(held, l.resource)
			}
		}
		if len(held) == 0 {
			held = slices.Clone(req.Resources)
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time: normNow, Kind: wal.EventUncertain, RequestID: requestID,
			State: contract.StateUncertain, Outcome: contract.OutcomeUncertain, Resources: held, Reason: reason,
		}); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET state = ?, outcome = ?, reason = ?, updated_at = ? WHERE id = ?"),
			string(contract.StateUncertain), string(contract.OutcomeUncertain), reason, nowStr, requestID); err != nil {
			return fmt.Errorf("mark request %s uncertain: %w", requestID, err)
		}
		req.State, req.Outcome, req.Reason, req.UpdatedAt = contract.StateUncertain, contract.OutcomeUncertain, reason, normNow
		return nil
	})
}

// Complete appends EventTerminal before transitioning a running or reconciled
// uncertain request to succeeded, partial, or failed and releasing its locks.
func (s *Store) Complete(ctx context.Context, in CompleteInput) (Request, error) {
	if in.State != contract.StateSucceeded && in.State != contract.StatePartial && in.State != contract.StateFailed {
		return Request{}, fmt.Errorf("%w: complete requires succeeded, partial, or failed, got %q", contract.ErrInvalidTransition, in.State)
	}
	if !in.Outcome.Valid() {
		return Request{}, fmt.Errorf("%w: invalid outcome %q", ErrInvalidRequest, in.Outcome)
	}
	if err := requireTrimmed("reason", in.Reason); err != nil {
		return Request{}, err
	}
	unresolved, err := canonicalUnresolvedPlans(in.UnresolvedPlans)
	if err != nil {
		return Request{}, err
	}
	if in.State == contract.StatePartial && len(unresolved) == 0 {
		return Request{}, fmt.Errorf("%w: partial state requires unresolved_plans", ErrInvalidRequest)
	}
	if in.State == contract.StateSucceeded && len(unresolved) > 0 {
		return Request{}, fmt.Errorf("%w: succeeded state must not carry unresolved_plans", ErrInvalidRequest)
	}
	unresolvedJSON, err := marshalStrings(unresolved)
	if err != nil {
		return Request{}, fmt.Errorf("marshal unresolved plans: %w", err)
	}
	return s.withWALReqTx(ctx, in.RequestID, in.Now, func(tx *sql.Tx, req *Request, normNow time.Time, nowStr string) error {
		if err := contract.ValidateTransition(req.State, in.State, contract.TransitionOptions{ViaReconcile: in.ViaReconcile}); err != nil {
			return err
		}
		if err := s.ensureNoWALEvents(in.RequestID, wal.EventTerminal, wal.EventOverride); err != nil {
			return err
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time: normNow, Kind: wal.EventTerminal, RequestID: in.RequestID,
			State: in.State, Outcome: in.Outcome, Reason: in.Reason, UnresolvedPlans: unresolved,
		}); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET state = ?, outcome = ?, reason = ?, unresolved_plans_json = ?, updated_at = ? WHERE id = ?"),
			string(in.State), string(in.Outcome), in.Reason, unresolvedJSON, nowStr, in.RequestID); err != nil {
			return fmt.Errorf("complete request %s: %w", in.RequestID, err)
		}
		if err := s.deleteReservationsTx(ctx, tx, in.RequestID); err != nil {
			return err
		}
		req.State, req.Outcome, req.Reason, req.UnresolvedPlans, req.UpdatedAt = in.State, in.Outcome, in.Reason, unresolved, normNow
		return nil
	})
}

// Override appends EventOverride before forcing a running or uncertain request
// to failed, preserving existing unresolved_plans_json and releasing locks.
func (s *Store) Override(ctx context.Context, requestID, reason string, outcome contract.Outcome, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("reason", reason); err != nil {
		return Request{}, err
	}
	if !outcome.Valid() {
		return Request{}, fmt.Errorf("%w: invalid outcome %q", ErrInvalidRequest, outcome)
	}
	return s.withWALReqTx(ctx, requestID, now, func(tx *sql.Tx, req *Request, normNow time.Time, nowStr string) error {
		if err := contract.ValidateTransition(req.State, contract.StateFailed, contract.TransitionOptions{ViaReconcile: req.State == contract.StateUncertain}); err != nil {
			return err
		}
		if err := s.ensureNoWALEvents(requestID, wal.EventTerminal, wal.EventOverride); err != nil {
			return err
		}
		if _, err := s.wal.Append(ctx, wal.Event{
			Time: normNow, Kind: wal.EventOverride, RequestID: requestID,
			State: contract.StateFailed, Outcome: outcome, Reason: reason,
		}); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET state = ?, outcome = ?, reason = ?, updated_at = ? WHERE id = ?"),
			string(contract.StateFailed), string(outcome), reason, nowStr, requestID); err != nil {
			return fmt.Errorf("override request %s: %w", requestID, err)
		}
		if err := s.deleteReservationsTx(ctx, tx, requestID); err != nil {
			return err
		}
		req.State, req.Outcome, req.Reason, req.UpdatedAt = contract.StateFailed, outcome, reason, normNow
		return nil
	})
}

// Supersede transitions a queued request to superseded with outcome canceled.
func (s *Store) Supersede(ctx context.Context, requestID, supersededBy, reason string, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("superseded_by", supersededBy); err != nil {
		return Request{}, err
	}
	if supersededBy == requestID {
		return Request{}, fmt.Errorf("%w: superseded_by must differ from request_id", ErrInvalidRequest)
	}
	return s.preClaimTerminal(ctx, requestID, contract.StateSuperseded, contract.OutcomeCanceled, supersededBy, reason, now)
}

// Refuse transitions a waiting_approval or queued request to refused.
func (s *Store) Refuse(ctx context.Context, requestID, reason string, now time.Time) (Request, error) {
	return s.preClaimTerminal(ctx, requestID, contract.StateRefused, contract.OutcomeRefused, "", reason, now)
}

// Expire transitions a waiting_approval request to expired with outcome canceled.
func (s *Store) Expire(ctx context.Context, requestID, reason string, now time.Time) (Request, error) {
	return s.preClaimTerminal(ctx, requestID, contract.StateExpired, contract.OutcomeCanceled, "", reason, now)
}

func (s *Store) preClaimTerminal(ctx context.Context, requestID string, state contract.RequestState, outcome contract.Outcome, supersededBy, reason string, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("request_id", requestID); err != nil {
		return Request{}, err
	}
	if err := requireTrimmed("reason", reason); err != nil {
		return Request{}, err
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var getErr error
		req, getErr = s.getRequestTx(ctx, tx, requestID)
		if getErr != nil {
			return getErr
		}
		if err := s.ensureNoWALActivity(requestID); err != nil {
			return err
		}
		if err := contract.ValidateTransition(req.State, state, contract.TransitionOptions{}); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET state = ?, outcome = ?, superseded_by = ?, reason = ?, updated_at = ? WHERE id = ?"),
			string(state), string(outcome), supersededBy, reason, nowStr, requestID); err != nil {
			return fmt.Errorf("transition request %s to %s: %w", requestID, state, err)
		}
		req.State, req.Outcome, req.SupersededBy, req.Reason, req.UpdatedAt = state, outcome, supersededBy, reason, normNow
		return nil
	})
	return req, err
}

// ListReservations returns all active resource locks ordered by resource ascending.
func (s *Store) ListReservations(ctx context.Context) (out []Reservation, err error) {
	rows, err := s.db.QueryContext(ctx, "SELECT resource, request_id, acquired_at FROM reservations ORDER BY resource ASC")
	if err != nil {
		return nil, fmt.Errorf("list reservations: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close reservation rows: %w", closeErr))
		}
	}()
	out = make([]Reservation, 0)
	for rows.Next() {
		var r Reservation
		var acquiredStr string
		if scanErr := rows.Scan(&r.Resource, &r.RequestID, &acquiredStr); scanErr != nil {
			return nil, fmt.Errorf("scan reservation: %w", scanErr)
		}
		parsed, parseErr := time.Parse(time.RFC3339Nano, acquiredStr)
		if parseErr != nil {
			return nil, fmt.Errorf("parse reservation acquired_at: %w", parseErr)
		}
		r.AcquiredAt = parsed.UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// Reconcile aligns DB rows and reservations with the WAL and live scopes in
// two passes so locks released in pass 1 can be reacquired in pass 2.
func (s *Store) Reconcile(ctx context.Context, liveScopes map[string]bool, now time.Time) ([]wal.ReconcileAction, error) {
	if s.wal == nil {
		return nil, ErrWALRequired
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var actions []wal.ReconcileAction
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		snapshots, existing, err := s.loadSnapshotsTx(ctx, tx)
		if err != nil {
			return err
		}
		actions, err = wal.PlanReconciliation(s.wal.Events(), snapshots, liveScopes)
		if err != nil {
			return err
		}
		if actions == nil {
			actions = []wal.ReconcileAction{}
		}
		for _, act := range actions {
			if act.Kind != wal.ActionAdoptTerminal && act.Kind != wal.ActionReleaseUnstartedClaim {
				continue
			}
			isTerm := act.Kind == wal.ActionAdoptTerminal
			if !existing[act.RequestID] {
				if isTerm {
					if err := s.insertReconciledRowTx(ctx, tx, act, nowStr, true); err != nil {
						return err
					}
				}
				continue
			}
			setUnresolved := isTerm && (len(act.UnresolvedPlans) > 0 || act.TargetState == contract.StateSucceeded)
			if err := s.updateReconciledRowTx(ctx, tx, act, nowStr, setUnresolved); err != nil {
				return err
			}
			if err := s.deleteReservationsTx(ctx, tx, act.RequestID); err != nil {
				return err
			}
		}
		for _, act := range actions {
			if act.Kind != wal.ActionMarkUncertain && act.Kind != wal.ActionReattachRunning {
				continue
			}
			if !existing[act.RequestID] {
				if err := s.insertReconciledRowTx(ctx, tx, act, nowStr, false); err != nil {
					return err
				}
			} else if err := s.updateReconciledRowTx(ctx, tx, act, nowStr, false); err != nil {
				return err
			}
			if err := s.deleteReservationsTx(ctx, tx, act.RequestID); err != nil {
				return err
			}
			for _, res := range act.Resources {
				var holder string
				lookupErr := tx.QueryRowContext(ctx, s.rebind("SELECT request_id FROM reservations WHERE resource = ?"), res).Scan(&holder)
				if lookupErr == nil {
					if holder != act.RequestID {
						return fmt.Errorf("%w: resource %q held by %s while reconciling %s", ErrReservationConflict, res, holder, act.RequestID)
					}
					continue
				}
				if !errors.Is(lookupErr, sql.ErrNoRows) {
					return fmt.Errorf("check reservation %q: %w", res, lookupErr)
				}
				if _, err := tx.ExecContext(ctx, s.rebind("INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)"), res, act.RequestID, nowStr); err != nil {
					return fmt.Errorf("restore reservation %q for %s: %w", res, act.RequestID, err)
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return actions, nil
}

// ensureNoWALActivity rejects any WAL event for requestID because
// PlanReconciliation rejects any terminal DB row with any WAL entry lacking a
// WAL terminal (including a lone EventClaim).
func (s *Store) ensureNoWALActivity(requestID string) error {
	if s.wal == nil {
		return nil
	}
	for _, ev := range s.wal.Events() {
		if ev.RequestID == requestID {
			return fmt.Errorf("%w: wal already has %s for %s; reconcile first", contract.ErrInvalidTransition, ev.Kind, requestID)
		}
	}
	return nil
}

func (s *Store) ensureNoWALEvents(requestID string, forbidden ...wal.EventKind) error {
	if s.wal == nil {
		return nil
	}
	for _, ev := range s.wal.Events() {
		if ev.RequestID == requestID && slices.Contains(forbidden, ev.Kind) {
			return fmt.Errorf("%w: wal already has %s for %s; reconcile first", contract.ErrInvalidTransition, ev.Kind, requestID)
		}
	}
	return nil
}

func (s *Store) withWALReqTx(ctx context.Context, requestID string, now time.Time, fn func(*sql.Tx, *Request, time.Time, string) error) (Request, error) {
	if s.wal == nil {
		return Request{}, ErrWALRequired
	}
	if err := requireNonEmptyTrimmed("request_id", requestID); err != nil {
		return Request{}, err
	}
	normNow := normalizeNow(now)
	nowStr := normNow.Format(fixedTimeLayout)
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var getErr error
		req, getErr = s.getRequestTx(ctx, tx, requestID)
		if getErr != nil {
			return getErr
		}
		return fn(tx, &req, normNow, nowStr)
	})
	return req, err
}

type lockPair struct{ resource, requestID string }

func (s *Store) loadQueuedTx(ctx context.Context, tx *sql.Tx) (out []Request, err error) {
	rows, err := tx.QueryContext(ctx, s.rebind("SELECT "+requestColumns+" FROM requests WHERE state = ? ORDER BY priority ASC, created_seq ASC"), string(contract.StateQueued))
	if err != nil {
		return nil, fmt.Errorf("load queued requests: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	out = make([]Request, 0)
	for rows.Next() {
		req, scanErr := scanRequest(rows.Scan)
		if scanErr != nil {
			return nil, fmt.Errorf("scan queued request: %w", scanErr)
		}
		out = append(out, req)
	}
	return out, rows.Err()
}

func (s *Store) loadLockPairsTx(ctx context.Context, tx *sql.Tx) (out []lockPair, err error) {
	rows, err := tx.QueryContext(ctx, "SELECT resource, request_id FROM reservations ORDER BY resource ASC")
	if err != nil {
		return nil, fmt.Errorf("load reservations: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var p lockPair
		if scanErr := rows.Scan(&p.resource, &p.requestID); scanErr != nil {
			return nil, fmt.Errorf("scan reservation: %w", scanErr)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) loadSnapshotsTx(ctx context.Context, tx *sql.Tx) ([]wal.DBSnapshot, map[string]bool, error) {
	reqRows, err := tx.QueryContext(ctx, "SELECT id, state FROM requests ORDER BY id ASC")
	if err != nil {
		return nil, nil, fmt.Errorf("load snapshot requests: %w", err)
	}
	var ids []string
	states := make(map[string]contract.RequestState)
	existing := make(map[string]bool)
	for reqRows.Next() {
		var id, stateStr string
		if scanErr := reqRows.Scan(&id, &stateStr); scanErr != nil {
			return nil, nil, errors.Join(fmt.Errorf("scan snapshot request: %w", scanErr), reqRows.Close())
		}
		ids = append(ids, id)
		states[id], existing[id] = contract.RequestState(stateStr), true
	}
	if err := errors.Join(reqRows.Err(), reqRows.Close()); err != nil {
		return nil, nil, fmt.Errorf("finish snapshot requests: %w", err)
	}
	locks, err := s.loadLockPairsTx(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	resByReq := make(map[string][]string)
	for _, l := range locks {
		resByReq[l.requestID] = append(resByReq[l.requestID], l.resource)
	}
	snapshots := make([]wal.DBSnapshot, 0, len(ids))
	for _, id := range ids {
		snapshots = append(snapshots, wal.DBSnapshot{RequestID: id, State: states[id], Resources: resByReq[id]})
	}
	return snapshots, existing, nil
}

func (s *Store) deleteReservationsTx(ctx context.Context, tx *sql.Tx, requestID string) error {
	if _, err := tx.ExecContext(ctx, s.rebind("DELETE FROM reservations WHERE request_id = ?"), requestID); err != nil {
		return fmt.Errorf("delete reservations for %s: %w", requestID, err)
	}
	return nil
}

func (s *Store) updateReconciledRowTx(ctx context.Context, tx *sql.Tx, act wal.ReconcileAction, nowStr string, setUnresolved bool) error {
	sets := []string{"state = ?", "outcome = ?"}
	args := []any{string(act.TargetState), string(act.Outcome)}
	if act.Kind == wal.ActionAdoptTerminal || act.Reason != "" {
		sets, args = append(sets, "reason = ?"), append(args, act.Reason)
	}
	if setUnresolved {
		uJSON, err := marshalStrings(act.UnresolvedPlans)
		if err != nil {
			return fmt.Errorf("marshal reconciled unresolved plans: %w", err)
		}
		sets, args = append(sets, "unresolved_plans_json = ?"), append(args, uJSON)
	}
	sets, args = append(sets, "updated_at = ?"), append(args, nowStr, act.RequestID)
	if _, err := tx.ExecContext(ctx, s.rebind("UPDATE requests SET "+strings.Join(sets, ", ")+" WHERE id = ?"), args...); err != nil {
		return fmt.Errorf("update reconciled request %s: %w", act.RequestID, err)
	}
	return nil
}

func (s *Store) insertReconciledRowTx(ctx context.Context, tx *sql.Tx, act wal.ReconcileAction, nowStr string, tombstone bool) error {
	var nextSeq int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(created_seq), 0) + 1 FROM requests").Scan(&nextSeq); err != nil {
		return fmt.Errorf("allocate reconciled created_seq: %w", err)
	}
	resJSON, uJSON := "[]", "[]"
	var err error
	if tombstone {
		uJSON, err = marshalStrings(act.UnresolvedPlans)
	} else {
		resJSON, err = marshalStrings(act.Resources)
	}
	if err != nil {
		return fmt.Errorf("marshal reconciled row %s: %w", act.RequestID, err)
	}
	_, err = tx.ExecContext(ctx, s.rebind(`INSERT INTO requests (
		id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
		join_key, resources_json, state, outcome, not_before, reason, superseded_by,
		unresolved_plans_json, created_at, updated_at
	) VALUES (?, ?, 'wal-reconcile', ?, 'operator', 0, 'reconciled', 'reconciled', '', ?, ?, ?, '', ?, '', ?, ?, ?)`),
		act.RequestID, nextSeq, "wal-reconcile:"+act.RequestID, resJSON,
		string(act.TargetState), string(act.Outcome), act.Reason, uJSON, nowStr, nowStr)
	if err != nil {
		return fmt.Errorf("insert reconciled request %s: %w", act.RequestID, err)
	}
	return nil
}

func findConflicts(cand Request, reserved map[string]string, deployBlockers map[string][]string) ([]string, []string) {
	var conflicts, holders []string
	for _, r := range cand.Resources {
		hit := false
		if h, ok := reserved[r]; ok {
			hit, holders = true, append(holders, h)
		}
		if cand.Class == contract.ClassCheck && len(deployBlockers[r]) > 0 {
			hit, holders = true, append(holders, deployBlockers[r]...)
		}
		if hit {
			conflicts = append(conflicts, r)
		}
	}
	if len(conflicts) == 0 {
		return nil, nil
	}
	slices.Sort(conflicts)
	slices.Sort(holders)
	return slices.Clip(slices.Compact(conflicts)), slices.Clip(slices.Compact(holders))
}

func canonicalUnresolvedPlans(plans []string) ([]string, error) {
	if len(plans) == 0 {
		return []string{}, nil
	}
	out := make([]string, len(plans))
	for i, p := range plans {
		if err := requireNonEmptyTrimmed("unresolved_plans item", p); err != nil {
			return nil, err
		}
		out[i] = p
	}
	slices.Sort(out)
	return slices.Clip(slices.Compact(out)), nil
}

func requireTrimmed(name, val string) error {
	if strings.TrimSpace(val) != val {
		return fmt.Errorf("%w: %s must not have surrounding whitespace", ErrInvalidRequest, name)
	}
	return nil
}

func marshalStrings(vals []string) (string, error) {
	if len(vals) == 0 {
		return "[]", nil
	}
	b, err := jsonv2.Marshal(vals, jsonv2.Deterministic(true))
	return string(b), err
}

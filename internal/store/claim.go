package store

import (
	"context"
	"database/sql"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

var (
	ErrWALRequired       = errors.New("wal log is required")
	ErrReconcileRequired = errors.New("wal is ahead of database; reconcile first")
)

type Reservation struct {
	Resource   string
	RequestID  string
	AcquiredAt time.Time
}

type Contention struct {
	Code                 contract.ContentionCode
	RequestID            string
	ConflictingResources []string
	HolderRequestIDs     []string
}

type ClaimResult struct {
	Claimed    bool
	Request    Request
	Contention *Contention
}

type CompleteInput struct {
	RequestID          string
	State              contract.RequestState
	Outcome            contract.Outcome
	Reason             string
	UnresolvedPlans    []string
	ViaReconcile       bool
	RecordFailedDeploy bool
	Now                time.Time
}

type callerKey struct {
	caller string
	key    string
}

type walSummary struct {
	enqueued, approved, claimed, reserved, started, uncertain, terminal bool
	initialState, queueState                                            contract.RequestState
	class                                                               contract.RequestClass
	operation, targetKey, joinKey, callerDeployRef                      string
	enqueuedResources, resources                                        []string
	callers                                                             map[callerKey]bool
}

func recErr(msg string, a ...any) error {
	return fmt.Errorf("%w: %w: %s", ErrReconcileRequired, contract.ErrInvalidTransition, fmt.Sprintf(msg, a...))
}

func (s *Store) foldWAL() map[string]*walSummary {
	fold, _ := foldWALWithCallers(s.wal.Events())
	return fold
}

func foldWALWithCallers(events []wal.Event) (map[string]*walSummary, map[callerKey]string) {
	out := map[string]*walSummary{}
	byCaller := map[callerKey]string{}
	for _, ev := range events {
		st := out[ev.RequestID]
		if st == nil {
			st = &walSummary{callers: map[callerKey]bool{}}
			out[ev.RequestID] = st
		}
		switch ev.Kind {
		case wal.EventEnqueue:
			st.enqueued = true
			st.initialState = ev.State
			st.queueState = ev.State
			st.enqueuedResources = append(st.enqueuedResources, ev.Resources...)
			if ev.RequestMeta != nil {
				st.class = ev.RequestMeta.Class
				st.operation = ev.RequestMeta.Operation
				st.targetKey = ev.RequestMeta.TargetKey
				st.joinKey = ev.RequestMeta.JoinKey
				st.callerDeployRef = ev.RequestMeta.CallerDeployRef
				ck := callerKey{ev.RequestMeta.CallerID, ev.RequestMeta.IdempotencyKey}
				st.callers[ck] = false
				byCaller[ck] = ev.RequestID
			}
		case wal.EventJoin:
			if ev.Caller != nil {
				ck := callerKey{ev.Caller.CallerID, ev.Caller.IdempotencyKey}
				st.callers[ck] = false
				byCaller[ck] = ev.RequestID
			}
		case wal.EventApprove:
			st.approved = true
			st.queueState = contract.StateQueued
		case wal.EventCancelCaller:
			if ev.Caller != nil {
				ck := callerKey{ev.Caller.CallerID, ev.Caller.IdempotencyKey}
				st.callers[ck] = true
				byCaller[ck] = ev.RequestID
			}
			if ev.State == contract.StateCanceled {
				st.terminal = true
			}
		case wal.EventClaim:
			st.claimed = true
			if ev.RequestMeta != nil {
				if len(ev.RequestMeta.Callers) > 0 {
					for _, c := range ev.RequestMeta.Callers {
						ck := callerKey{c.CallerID, c.IdempotencyKey}
						st.callers[ck] = c.Canceled
						byCaller[ck] = ev.RequestID
					}
				} else {
					byCaller[callerKey{ev.RequestMeta.CallerID, ev.RequestMeta.IdempotencyKey}] = ev.RequestID
				}
			}
		case wal.EventReserve:
			st.reserved, st.resources = true, append(st.resources, ev.Resources...)
		case wal.EventStart:
			st.started = true
		case wal.EventUncertain:
			st.uncertain, st.resources = true, append(st.resources, ev.Resources...)
		case wal.EventTerminal, wal.EventOverride:
			st.terminal = true
		}
	}
	for _, st := range out {
		if len(st.resources) > 1 {
			st.resources = sortedCompact(st.resources)
		}
		if len(st.enqueuedResources) > 1 {
			st.enqueuedResources = sortedCompact(st.enqueuedResources)
		}
	}
	return out, byCaller
}

func (s *Store) checkWALCallersMatchDB(ctx context.Context, tx *sql.Tx, requestID string, st *walSummary) error {
	if st == nil || len(st.callers) == 0 {
		return nil
	}
	dbCallers := map[callerKey]bool{}
	if err := s.queryTx(ctx, tx,
		"SELECT caller_id, idempotency_key, canceled FROM request_callers WHERE request_id = ?",
		[]any{requestID},
		func(r *sql.Rows) error {
			var cID, iKey string
			var canceled int
			if err := r.Scan(&cID, &iKey, &canceled); err != nil {
				return err
			}
			dbCallers[callerKey{cID, iKey}] = canceled != 0
			return nil
		},
	); err != nil {
		return fmt.Errorf("load callers for %s: %w", requestID, err)
	}
	for ck, wantCanceled := range st.callers {
		gotCanceled, ok := dbCallers[ck]
		if !ok || gotCanceled != wantCanceled {
			return recErr("wal callers ahead for %s", requestID)
		}
	}
	return nil
}

func checkWALReadyForClaimTx(fold map[string]*walSummary, queued, waiting map[string]bool, active map[string]contract.RequestState, res map[string]string, locks map[string]int) error {
	for _, id := range slices.Sorted(maps.Keys(active)) {
		if active[id] == contract.StateUncertain && locks[id] == 0 {
			return recErr("uncertain request %s holds no reservations", id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(fold)) {
		st := fold[id]
		if st.terminal {
			if queued[id] || waiting[id] || active[id] != "" || locks[id] > 0 {
				return recErr("terminal ahead for %s", id)
			}
			continue
		}
		if st.reserved || st.started || st.uncertain {
			if active[id] == "" || (st.uncertain && active[id] != contract.StateUncertain) {
				return recErr("active/uncertain ahead for %s (%s)", id, active[id])
			}
			for _, r := range st.resources {
				if res[r] != id {
					return recErr("missing reservation %s for %s", r, id)
				}
			}
			continue
		}
		if st.claimed {
			if (st.enqueued && !queued[id]) || waiting[id] {
				return recErr("claim ahead for %s", id)
			}
			continue
		}
		if st.enqueued {
			if st.queueState == contract.StateQueued && !queued[id] {
				return recErr("enqueue(queued) ahead for %s", id)
			}
			if st.queueState == contract.StateWaitingApproval && !waiting[id] {
				return recErr("enqueue(waiting_approval) ahead for %s", id)
			}
			continue
		}
		if st.approved && !queued[id] {
			return recErr("approve ahead for %s", id)
		}
	}
	return nil
}

func (s *Store) ClaimNext(ctx context.Context, now time.Time) (ClaimResult, error) {
	if s.wal == nil {
		return ClaimResult{}, ErrWALRequired
	}
	now = normalizeNow(now)
	ts := now.Format(fixedTimeLayout)
	var out ClaimResult
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var cands []Request
		queued, waiting, res, locks, active := map[string]bool{}, map[string]bool{}, map[string]string{}, map[string]int{}, map[string]contract.RequestState{}
		if e := s.queryTx(ctx, tx, "SELECT "+requestColumns+" FROM requests WHERE state=? ORDER BY priority ASC, created_seq ASC", []any{string(contract.StateQueued)}, func(r *sql.Rows) error {
			req, e := scanRequest(r.Scan)
			if e == nil {
				cands, queued[req.ID] = append(cands, req), true
			}
			return e
		}); e != nil {
			return e
		}
		if e := s.queryTx(ctx, tx, "SELECT id FROM requests WHERE state=?", []any{string(contract.StateWaitingApproval)}, func(r *sql.Rows) error {
			var id string
			if e := r.Scan(&id); e != nil {
				return e
			}
			waiting[id] = true
			return nil
		}); e != nil {
			return e
		}
		if e := s.loadPairs(ctx, tx, "SELECT resource, request_id FROM reservations", nil, func(k, v string) { res[k], locks[v] = v, locks[v]+1 }); e != nil {
			return e
		}
		if e := s.loadPairs(ctx, tx, "SELECT id, state FROM requests WHERE state IN (?, ?)", []any{string(contract.StateRunning), string(contract.StateUncertain)}, func(k, v string) { active[k] = contract.RequestState(v) }); e != nil {
			return e
		}
		fold := s.foldWAL()
		if e := checkWALReadyForClaimTx(fold, queued, waiting, active, res, locks); e != nil {
			return e
		}
		ready := func(c Request) bool { return c.NotBefore.IsZero() || !c.NotBefore.After(now) }
		dep := map[string][]string{}
		for _, c := range cands {
			if c.Class == contract.ClassDeploy && ready(c) {
				for _, r := range c.Resources {
					dep[r] = append(dep[r], c.ID)
				}
			}
		}
		var first *Contention
		for _, c := range cands {
			if !ready(c) {
				continue
			}
			var cf, hd []string
			for _, r := range c.Resources {
				if h, ok := res[r]; ok {
					cf, hd = append(cf, r), append(hd, h)
				}
				if c.Class == contract.ClassCheck && len(dep[r]) > 0 {
					cf, hd = append(cf, r), append(hd, dep[r]...)
				}
			}
			if len(cf) > 0 {
				if first == nil {
					first = &Contention{Code: contract.ContentionBusyRetryable, RequestID: c.ID, ConflictingResources: sortedCompact(cf), HolderRequestIDs: sortedCompact(hd)}
				}
				continue
			}
			if st := fold[c.ID]; st == nil || !st.claimed {
				callers := make([]wal.CallerRecord, 0)
				dbCallers := map[callerKey]bool{}
				if e := s.queryTx(ctx, tx,
					"SELECT caller_id, idempotency_key, canceled FROM request_callers WHERE request_id = ? ORDER BY caller_id ASC, idempotency_key ASC",
					[]any{c.ID},
					func(r *sql.Rows) error {
						var cr wal.CallerRecord
						var canceled int
						if scanErr := r.Scan(&cr.CallerID, &cr.IdempotencyKey, &canceled); scanErr != nil {
							return scanErr
						}
						cr.Canceled = canceled != 0
						dbCallers[callerKey{cr.CallerID, cr.IdempotencyKey}] = cr.Canceled
						callers = append(callers, cr)
						return nil
					},
				); e != nil {
					return fmt.Errorf("load callers for claim %s: %w", c.ID, e)
				}
				if st != nil {
					for ck, wantCanceled := range st.callers {
						gotCanceled, ok := dbCallers[ck]
						if !ok || gotCanceled != wantCanceled {
							return recErr("wal callers ahead for %s", c.ID)
						}
					}
				}
				meta := &wal.RequestMetadata{
					CallerID:        c.CallerID,
					IdempotencyKey:  c.IdempotencyKey,
					Class:           c.Class,
					Operation:       c.Operation,
					TargetKey:       c.TargetKey,
					JoinKey:         c.JoinKey,
					CallerDeployRef: c.CallerDeployRef,
					NotBefore:       c.NotBefore,
					Callers:         callers,
				}
				if _, e := s.wal.Append(ctx, wal.Event{Time: now, Kind: wal.EventClaim, RequestID: c.ID, RequestMeta: meta}); e != nil {
					return e
				}
			}
			if _, e := s.wal.Append(ctx, wal.Event{Time: now, Kind: wal.EventReserve, RequestID: c.ID, Resources: c.Resources}); e != nil {
				return e
			}
			for _, r := range c.Resources {
				if e := s.execTx(ctx, tx, "INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", r, c.ID, ts); e != nil {
					return e
				}
			}
			if e := s.execTx(ctx, tx, "UPDATE requests SET state=?, updated_at=? WHERE id=?", string(contract.StateRunning), ts, c.ID); e != nil {
				return e
			}
			c.State, c.UpdatedAt = contract.StateRunning, now
			out = ClaimResult{Claimed: true, Request: c}
			return nil
		}
		out = ClaimResult{Contention: first}
		return nil
	})
	return out, err
}

func (s *Store) MarkStarted(ctx context.Context, id string, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("request_id", id); err != nil {
		return Request{}, err
	}
	if s.wal == nil {
		return Request{}, ErrWALRequired
	}
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var err error
		if req, err = s.getRequestTx(ctx, tx, id); err != nil {
			return err
		}
		if req.State != contract.StateRunning {
			return fmt.Errorf("%w: start %s in %s", contract.ErrInvalidTransition, id, req.State)
		}
		st := s.foldWAL()[id]
		if st == nil || !st.claimed {
			return recErr("missing claim for %s", id)
		}
		if st.uncertain || st.terminal {
			return recErr("wal ahead for %s", id)
		}
		if st.started {
			return nil
		}
		ev := wal.Event{Time: normalizeNow(now), Kind: wal.EventStart, RequestID: id}
		if req.DeployRef != "" {
			ev.TargetKey = req.TargetKey
			ev.DeployRef = req.DeployRef
		}
		_, err = s.wal.Append(ctx, ev)
		return err
	})
	return req, err
}

type trans struct {
	id, reason, sup                                            string
	state                                                      contract.RequestState
	outcome                                                    contract.Outcome
	now                                                        time.Time
	kind                                                       wal.EventKind
	plans                                                      []string
	requireWAL, preClaim, viaRec, dropLock, recordFailedDeploy bool
}

func (s *Store) apply(ctx context.Context, t trans) (Request, error) {
	if err := requireNonEmptyTrimmed("request_id", t.id); err != nil {
		return Request{}, err
	}
	if strings.TrimSpace(t.reason) != t.reason {
		return Request{}, fmt.Errorf("%w: reason has surrounding whitespace", ErrInvalidRequest)
	}
	if t.requireWAL && s.wal == nil {
		return Request{}, ErrWALRequired
	}
	now := normalizeNow(t.now)
	ts := now.Format(fixedTimeLayout)
	var req Request
	err := s.withWriteTx(ctx, func(tx *sql.Tx) error {
		var err error
		if req, err = s.getRequestTx(ctx, tx, t.id); err != nil {
			if errors.Is(err, ErrNotFound) && s.wal != nil && s.foldWAL()[t.id] != nil {
				return recErr("wal ahead for missing request %s", t.id)
			}
			return err
		}
		via := t.viaRec || (t.kind == wal.EventOverride && req.State == contract.StateUncertain)
		if err := contract.ValidateTransition(req.State, t.state, contract.TransitionOptions{ViaReconcile: via}); err != nil {
			return err
		}
		if s.wal != nil {
			st := s.foldWAL()[t.id]
			if t.preClaim {
				if st != nil && (st.claimed || st.reserved || st.started || st.uncertain || st.terminal) {
					return recErr("wal ahead for %s", t.id)
				}
				if t.state == contract.StateExpired && st != nil && st.approved {
					return recErr("wal approve ahead for %s", t.id)
				}
			} else {
				if st != nil && (st.terminal || (t.kind == wal.EventUncertain && st.uncertain)) {
					return recErr("wal ahead for %s", t.id)
				}
				if t.kind == wal.EventTerminal && st != nil && st.uncertain && !t.viaRec {
					return recErr("wal uncertain for %s", t.id)
				}
			}
		}
		if t.kind == wal.EventTerminal && t.recordFailedDeploy {
			if req.Class != contract.ClassDeploy || req.DeployRef == "" ||
				(t.state != contract.StateFailed && t.state != contract.StatePartial) {
				return fmt.Errorf("%w: record_failed_deploy requires failed or partial deploy with deploy_ref", ErrInvalidRequest)
			}
		}
		latch := t.kind == wal.EventTerminal &&
			t.recordFailedDeploy &&
			req.Class == contract.ClassDeploy &&
			req.DeployRef != "" &&
			(t.state == contract.StateFailed || t.state == contract.StatePartial)
		var termSeq uint64
		if t.kind != "" && s.wal != nil {
			ev := wal.Event{Time: now, Kind: t.kind, RequestID: t.id, State: t.state, Outcome: t.outcome, Reason: t.reason, UnresolvedPlans: t.plans}
			if t.kind == wal.EventTerminal && t.sup != "" {
				ev.SupersededBy = t.sup
			}
			if (t.kind == wal.EventTerminal || t.kind == wal.EventUncertain) && req.DeployRef != "" {
				ev.TargetKey = req.TargetKey
				ev.DeployRef = req.DeployRef
				if latch {
					ev.LatchFailedDeploy = true
				}
			}
			if t.kind == wal.EventUncertain {
				if err := s.queryTx(ctx, tx, "SELECT resource FROM reservations WHERE request_id=? ORDER BY resource ASC", []any{t.id}, func(r *sql.Rows) error {
					var res string
					if err := r.Scan(&res); err != nil {
						return err
					}
					ev.Resources = append(ev.Resources, res)
					return nil
				}); err != nil {
					return err
				}
				if len(ev.Resources) == 0 {
					ev.Resources = slices.Clone(req.Resources)
				}
			} else if t.kind == wal.EventOverride {
				ev.UnresolvedPlans = req.UnresolvedPlans
			}
			appended, err := s.wal.Append(ctx, ev)
			if err != nil {
				return err
			}
			termSeq = appended.Seq
		}
		q, a := "UPDATE requests SET state=?, outcome=?, reason=?, superseded_by=?, updated_at=? WHERE id=?", []any{string(t.state), string(t.outcome), t.reason, req.SupersededBy, ts, t.id}
		if t.sup != "" {
			a[3], req.SupersededBy = t.sup, t.sup
		}
		if t.plans != nil {
			b, e := jsonv2.Marshal(t.plans, jsonv2.Deterministic(true))
			if e != nil {
				return e
			}
			q, a[3], req.UnresolvedPlans = "UPDATE requests SET state=?, outcome=?, reason=?, unresolved_plans_json=?, updated_at=? WHERE id=?", string(b), t.plans
		}
		if err = s.execTx(ctx, tx, q, a...); err != nil {
			return err
		}
		if t.dropLock {
			if err := s.execTx(ctx, tx, "DELETE FROM reservations WHERE request_id=?", t.id); err != nil {
				return err
			}
		}
		if latch {
			fdReason := t.reason
			if fdReason == "" {
				fdReason = "deploy finished with state " + string(t.state)
			}
			if err := s.execTx(
				ctx, tx,
				`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at)
				 VALUES (?, ?, ?, ?, ?) ON CONFLICT (target_key, ref) DO NOTHING`,
				req.TargetKey, req.DeployRef, fdReason, t.id, ts,
			); err != nil {
				return fmt.Errorf("record failed deploy: %w", err)
			}
		}
		if t.kind == wal.EventTerminal && t.state == contract.StateSucceeded && req.Class == contract.ClassDeploy && req.DeployRef != "" {
			if err := s.recordLastSucceededTx(ctx, tx, req.TargetKey, req.DeployRef, termSeq); err != nil {
				return err
			}
		}
		req.State, req.Outcome, req.Reason, req.UpdatedAt = t.state, t.outcome, t.reason, now
		return nil
	})
	return req, err
}

func (s *Store) MarkUncertain(ctx context.Context, id, reason string, now time.Time) (Request, error) {
	return s.apply(ctx, trans{id: id, reason: reason, state: contract.StateUncertain, outcome: contract.OutcomeUncertain, now: now, kind: wal.EventUncertain, requireWAL: true})
}

func (s *Store) Complete(ctx context.Context, in CompleteInput) (Request, error) {
	if s.wal == nil {
		return Request{}, ErrWALRequired
	}
	p, err := canonicalPlans(in.UnresolvedPlans)
	if err != nil {
		return Request{}, err
	}
	if !validComplete(in.State, in.Outcome, len(p)) {
		return Request{}, fmt.Errorf("%w: %s/%s (%d plans)", ErrInvalidRequest, in.State, in.Outcome, len(p))
	}
	return s.apply(ctx, trans{id: in.RequestID, reason: in.Reason, state: in.State, outcome: in.Outcome, now: in.Now, kind: wal.EventTerminal, plans: p, requireWAL: true, viaRec: in.ViaReconcile, dropLock: true, recordFailedDeploy: in.RecordFailedDeploy})
}

func (s *Store) Override(ctx context.Context, id, reason string, out contract.Outcome, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("reason", reason); err != nil {
		return Request{}, err
	}
	if out != contract.OutcomeCanceled && out != contract.OutcomeRefused {
		return Request{}, fmt.Errorf("%w: invalid override outcome %q", ErrInvalidRequest, out)
	}
	return s.apply(ctx, trans{id: id, reason: reason, state: contract.StateFailed, outcome: out, now: now, kind: wal.EventOverride, requireWAL: true, dropLock: true})
}

func (s *Store) Supersede(ctx context.Context, id, by, reason string, now time.Time) (Request, error) {
	if err := requireNonEmptyTrimmed("superseded_by", by); err != nil {
		return Request{}, err
	}
	if err := validateOptionalText("superseded_by", by); err != nil {
		return Request{}, err
	}
	if by == id {
		return Request{}, fmt.Errorf("%w: superseded_by equals request_id", ErrInvalidRequest)
	}
	return s.apply(ctx, trans{id: id, sup: by, reason: reason, state: contract.StateSuperseded, outcome: contract.OutcomeCanceled, now: now, kind: wal.EventTerminal, preClaim: true})
}

func (s *Store) Refuse(ctx context.Context, id, reason string, now time.Time) (Request, error) {
	return s.apply(ctx, trans{id: id, reason: reason, state: contract.StateRefused, outcome: contract.OutcomeRefused, now: now, kind: wal.EventTerminal, preClaim: true})
}

func (s *Store) Expire(ctx context.Context, id, reason string, now time.Time) (Request, error) {
	return s.apply(ctx, trans{id: id, reason: reason, state: contract.StateExpired, outcome: contract.OutcomeCanceled, now: now, kind: wal.EventTerminal, preClaim: true})
}

func (s *Store) ListReservations(ctx context.Context) ([]Reservation, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT resource, request_id, acquired_at FROM reservations ORDER BY resource ASC")
	out := make([]Reservation, 0)
	if err := scanRows(rows, err, func(r *sql.Rows) error {
		var x Reservation
		var ts string
		if err := r.Scan(&x.Resource, &x.RequestID, &ts); err != nil {
			return err
		}
		p, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			return err
		}
		x.AcquiredAt = p.UTC()
		out = append(out, x)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) loadPairs(ctx context.Context, tx *sql.Tx, q string, args []any, fn func(string, string)) error {
	return s.queryTx(ctx, tx, q, args, func(r *sql.Rows) error {
		var a, b string
		e := r.Scan(&a, &b)
		if e == nil {
			fn(a, b)
		}
		return e
	})
}

func (s *Store) queryTx(ctx context.Context, tx *sql.Tx, q string, args []any, fn func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, s.rebind(q), args...)
	return scanRows(rows, err, fn)
}

func (s *Store) execTx(ctx context.Context, tx *sql.Tx, q string, args ...any) error {
	_, err := tx.ExecContext(ctx, s.rebind(q), args...)
	return err
}

func scanRows(rows *sql.Rows, qErr error, fn func(*sql.Rows) error) (err error) {
	if qErr != nil {
		return qErr
	}
	defer func() {
		if c := rows.Close(); c != nil {
			err = errors.Join(err, c)
		}
	}()
	for rows.Next() {
		if err = fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func sortedCompact(in []string) []string {
	slices.Sort(in)
	return slices.Clip(slices.Compact(in))
}

func canonicalPlans(in []string) ([]string, error) {
	if len(in) == 0 {
		return []string{}, nil
	}
	out := make([]string, len(in))
	for i, p := range in {
		if err := requireNonEmptyTrimmed("unresolved_plans", p); err != nil {
			return nil, err
		}
		out[i] = p
	}
	return sortedCompact(out), nil
}

func validComplete(st contract.RequestState, out contract.Outcome, n int) bool {
	return (st == contract.StateSucceeded && out == contract.OutcomeOK && n == 0) ||
		(st == contract.StatePartial && (out == contract.OutcomeOK || out == contract.OutcomeCanceled) && n > 0) ||
		(st == contract.StateFailed && (out == contract.OutcomeOK || out == contract.OutcomeCanceled || out == contract.OutcomeRefused || out == contract.OutcomeInvalidRequest))
}

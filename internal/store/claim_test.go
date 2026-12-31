package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

type openStoreFunc func(t *testing.T, w *wal.Log) *store.Store
type execSQLFunc func(t *testing.T, query string, args ...any)

func rebindPG(q string) string {
	var b strings.Builder
	n := 1
	for i := range len(q) {
		if q[i] == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			n++
			continue
		}
		b.WriteByte(q[i])
	}
	return b.String()
}

func makeExecSQL(driver, dsn string, pg bool) execSQLFunc {
	return func(t *testing.T, query string, args ...any) {
		t.Helper()
		if pg {
			query = rebindPG(query)
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			t.Fatalf("sql.Open(%s): %v", driver, err)
		}
		defer func() { _ = db.Close() }()
		if _, err := db.ExecContext(context.Background(), query, args...); err != nil {
			t.Fatalf("exec %s: %v", driver, err)
		}
	}
}

func TestClaimSQLite(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "claim.sqlite")
	open := func(t *testing.T, w *wal.Log) *store.Store {
		t.Helper()
		s, err := store.OpenSQLite(context.Background(), dbPath, w)
		if err != nil {
			t.Fatalf("OpenSQLite: %v", err)
		}
		return s
	}
	runClaimSuite(t, open, makeExecSQL("sqlite", dbPath, false))
}

func TestClaimPostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	exec := makeExecSQL("pgx", dsn, true)
	reset := func(t *testing.T) {
		exec(t, "DROP TABLE IF EXISTS reservations, request_callers, failed_deploys, requests, schema_migrations")
	}
	reset(t)
	t.Cleanup(func() { reset(t) })
	open := func(t *testing.T, w *wal.Log) *store.Store {
		t.Helper()
		s, err := store.OpenPostgres(context.Background(), dsn, w)
		if err != nil {
			t.Fatalf("OpenPostgres: %v", err)
		}
		return s
	}
	runClaimSuite(t, open, exec)
}

func openWALForTest(t *testing.T, name string) *wal.Log {
	t.Helper()
	w, err := wal.Open(filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatalf("wal.Open(%s): %v", name, err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("wal.Close(%s): %v", name, err)
		}
	})
	return w
}

func mustEnqueueReq(t *testing.T, s *store.Store, key string, class contract.RequestClass, res []string, notBefore, now time.Time) store.Request {
	t.Helper()
	out, err := s.Enqueue(context.Background(), store.EnqueueInput{
		CallerID: "c-" + key, IdempotencyKey: "k-" + key, Operation: "op", TargetKey: "t-" + key,
		Class: class, Resources: res, NotBefore: notBefore, Now: now,
	})
	if err != nil {
		t.Fatalf("Enqueue(%s): %v", key, err)
	}
	return out.Request
}

func runClaimSuite(t *testing.T, open openStoreFunc, execSQL execSQLFunc) {
	t.Helper()
	ctx := context.Background()
	t0 := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	venv1, err := contract.ControllerVenvResource("node-01.example.test")
	if err != nil {
		t.Fatalf("ControllerVenvResource: %v", err)
	}
	wantErr := func(t *testing.T, label string, got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("%s: got %v, want %v", label, got, want)
		}
	}
	mustDone := func(t *testing.T, s *store.Store, id string) {
		t.Helper()
		if _, err := s.Complete(ctx, store.CompleteInput{RequestID: id, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0}); err != nil {
			t.Fatalf("Complete(%s): %v", id, err)
		}
	}
	walOps := func(s *store.Store, id string) []struct {
		name string
		fn   func() error
	} {
		return []struct {
			name string
			fn   func() error
		}{
			{"ClaimNext", func() error { _, err := s.ClaimNext(ctx, t0); return err }},
			{"MarkStarted", func() error { _, err := s.MarkStarted(ctx, id, t0); return err }},
			{"MarkUncertain", func() error { _, err := s.MarkUncertain(ctx, id, "lost", t0); return err }},
			{"Complete", func() error {
				_, err := s.Complete(ctx, store.CompleteInput{RequestID: id, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0})
				return err
			}},
			{"Override", func() error { _, err := s.Override(ctx, id, "abort", contract.OutcomeCanceled, t0); return err }},
		}
	}

	t.Run("wal_required", func(t *testing.T) {
		s := open(t, nil)
		defer func() { _ = s.Close() }()
		for _, op := range walOps(s, "req-1") {
			wantErr(t, op.name, op.fn(), store.ErrWALRequired)
		}
		_, err := s.Reconcile(ctx, nil, t0)
		wantErr(t, "Reconcile", err, store.ErrWALRequired)
	})

	t.Run("claim_order_not_before_deploy_block_and_atomicity", func(t *testing.T) {
		w := openWALForTest(t, "claim.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()

		if res, err := s.ClaimNext(ctx, t0); err != nil || res.Claimed || res.Contention != nil || len(w.Events()) != 0 {
			t.Fatalf("empty ClaimNext: %+v err=%v events=%d", res, err, len(w.Events()))
		}
		if locks, err := s.ListReservations(ctx); err != nil || locks == nil || len(locks) != 0 {
			t.Fatalf("ListReservations(empty): %#v err=%v", locks, err)
		}

		// Future deploy must not block a ready check on the same resource.
		futDep := mustEnqueueReq(t, s, "fut-dep", contract.ClassDeploy, []string{"host:future"}, t0.Add(time.Hour), t0)
		chkFut := mustEnqueueReq(t, s, "chk-fut", contract.ClassCheck, []string{"host:future"}, time.Time{}, t0)
		if got, err := s.ClaimNext(ctx, t0); err != nil || !got.Claimed || got.Request.ID != chkFut.ID {
			t.Fatalf("check blocked by future deploy: %+v err=%v", got, err)
		}
		mustDone(t, s, chkFut.ID)
		if _, err := s.Refuse(ctx, futDep.ID, "cleanup", t0); err != nil {
			t.Fatalf("Refuse(futDep): %v", err)
		}

		opReq := mustEnqueueReq(t, s, "op-1", contract.ClassOperator, []string{"host:node-01.example.test", venv1}, time.Time{}, t0)
		dep1 := mustEnqueueReq(t, s, "dep-1", contract.ClassDeploy, []string{venv1, "host:node-02.example.test"}, time.Time{}, t0)
		dep2 := mustEnqueueReq(t, s, "dep-2", contract.ClassDeploy, []string{"host:node-03.example.test"}, time.Time{}, t0)
		dep3 := mustEnqueueReq(t, s, "dep-3", contract.ClassDeploy, []string{"host:node-07.example.test"}, time.Time{}, t0)
		conv1 := mustEnqueueReq(t, s, "conv-1", contract.ClassConverge, []string{"host:node-04.example.test"}, time.Time{}, t0)
		chkBlk := mustEnqueueReq(t, s, "chk-blk", contract.ClassCheck, []string{"host:node-02.example.test", "host:node-05.example.test"}, time.Time{}, t0)
		chkFree := mustEnqueueReq(t, s, "chk-free", contract.ClassCheck, []string{"host:node-06.example.test"}, time.Time{}, t0)

		for _, want := range []string{opReq.ID, dep2.ID, dep3.ID, conv1.ID, chkFree.ID} {
			if got, err := s.ClaimNext(ctx, t0); err != nil || !got.Claimed || got.Request.ID != want {
				t.Fatalf("ClaimNext: got %+v err=%v want %s", got, err, want)
			}
		}
		c, err := s.ClaimNext(ctx, t0)
		if err != nil || c.Claimed || c.Contention == nil || c.Contention.Code != contract.ContentionBusyRetryable ||
			c.Contention.RequestID != dep1.ID || !slices.Equal(c.Contention.ConflictingResources, []string{venv1}) ||
			!slices.Equal(c.Contention.HolderRequestIDs, []string{opReq.ID}) {
			t.Fatalf("unexpected contention: %+v err=%v", c, err)
		}
		locks, err := s.ListReservations(ctx)
		if err != nil {
			t.Fatalf("ListReservations: %v", err)
		}
		gotRes := make([]string, len(locks))
		for i, l := range locks {
			gotRes[i] = l.Resource
		}
		wantRes := []string{venv1, "host:node-01.example.test", "host:node-03.example.test", "host:node-04.example.test", "host:node-06.example.test", "host:node-07.example.test"}
		if !slices.Equal(gotRes, wantRes) {
			t.Fatalf("locks: got %v, want %v", gotRes, wantRes)
		}
		for _, id := range []string{opReq.ID, dep2.ID, dep3.ID, conv1.ID, chkFree.ID} {
			mustDone(t, s, id)
		}
		if _, err := s.Supersede(ctx, dep1.ID, opReq.ID, "superseded", t0); err != nil {
			t.Fatalf("Supersede(dep1): %v", err)
		}
		if got, err := s.ClaimNext(ctx, t0); err != nil || !got.Claimed || got.Request.ID != chkBlk.ID {
			t.Fatalf("expected chkBlk after supersede, got %+v err=%v", got, err)
		}
		mustDone(t, s, chkBlk.ID)
	})

	t.Run("wal_closed_leaves_db_untouched", func(t *testing.T) {
		w := openWALForTest(t, "closed.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()
		qReq := mustEnqueueReq(t, s, "wc-q", contract.ClassDeploy, []string{"host:wc-1"}, time.Time{}, t0)
		rReq := mustEnqueueReq(t, s, "wc-r", contract.ClassDeploy, []string{"host:wc-2"}, time.Time{}, t0)
		claimed, err := s.ClaimNext(ctx, t0)
		if err != nil || !claimed.Claimed {
			t.Fatalf("ClaimNext setup: %+v err=%v", claimed, err)
		}
		if claimed.Request.ID == qReq.ID {
			qReq, rReq = rReq, qReq
		}
		if err := w.Close(); err != nil {
			t.Fatalf("w.Close: %v", err)
		}
		for _, op := range walOps(s, rReq.ID) {
			wantErr(t, op.name, op.fn(), wal.ErrClosed)
		}
		if g, err := s.Get(ctx, qReq.ID); err != nil || g.State != contract.StateQueued {
			t.Fatalf("queued row mutated: %+v err=%v", g, err)
		}
		if g, err := s.Get(ctx, rReq.ID); err != nil || g.State != contract.StateRunning {
			t.Fatalf("running row mutated: %+v err=%v", g, err)
		}
		if locks, err := s.ListReservations(ctx); err != nil || len(locks) != 1 || locks[0].RequestID != rReq.ID {
			t.Fatalf("locks mutated: %+v err=%v", locks, err)
		}
		wClean := openWALForTest(t, "closed-clean.wal")
		sClean := open(t, wClean)
		defer func() { _ = sClean.Close() }()
		if _, err := wClean.Append(ctx, wal.Event{Time: t0, Kind: wal.EventTerminal, RequestID: rReq.ID, State: contract.StateFailed, Outcome: contract.OutcomeCanceled, Reason: "cleanup"}); err != nil {
			t.Fatalf("wClean.Append: %v", err)
		}
		if _, err := sClean.Reconcile(ctx, nil, t0); err != nil {
			t.Fatalf("sClean.Reconcile: %v", err)
		}
		if _, err := sClean.Refuse(ctx, qReq.ID, "cleanup", t0); err != nil {
			t.Fatalf("Refuse cleanup: %v", err)
		}
	})

	t.Run("lifecycle_transitions_and_overrides", func(t *testing.T) {
		w := openWALForTest(t, "lifecycle.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()

		r1 := mustEnqueueReq(t, s, "lc-1", contract.ClassDeploy, []string{"host:lc-1"}, time.Time{}, t0)
		if c, err := s.ClaimNext(ctx, t0); err != nil || !c.Claimed || c.Request.ID != r1.ID {
			t.Fatalf("ClaimNext(r1): %+v err=%v", c, err)
		}
		if _, err := s.MarkStarted(ctx, r1.ID, t0.Add(time.Second)); err != nil {
			t.Fatalf("MarkStarted(1): %v", err)
		}
		if _, err := s.MarkStarted(ctx, r1.ID, t0.Add(2*time.Second)); err != nil {
			t.Fatalf("MarkStarted(2): %v", err)
		}
		starts := 0
		for _, ev := range w.Events() {
			if ev.RequestID == r1.ID && ev.Kind == wal.EventStart {
				starts++
			}
		}
		if starts != 1 {
			t.Fatalf("want 1 EventStart, got %d", starts)
		}
		_, err = s.Supersede(ctx, r1.ID, "req-other", "no", t0)
		wantErr(t, "Supersede running", err, contract.ErrInvalidTransition)
		_, err = s.Refuse(ctx, r1.ID, "no", t0)
		wantErr(t, "Refuse running", err, contract.ErrInvalidTransition)
		_, err = s.Expire(ctx, r1.ID, "no", t0)
		wantErr(t, "Expire running", err, contract.ErrInvalidTransition)

		if unc, err := s.MarkUncertain(ctx, r1.ID, "ssh dropped", t0.Add(3*time.Second)); err != nil || unc.State != contract.StateUncertain {
			t.Fatalf("MarkUncertain: %+v err=%v", unc, err)
		}
		if locks, err := s.ListReservations(ctx); err != nil || len(locks) != 1 || locks[0].RequestID != r1.ID {
			t.Fatalf("uncertain must keep lock: %+v err=%v", locks, err)
		}
		_, err = s.Complete(ctx, store.CompleteInput{RequestID: r1.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK, UnresolvedPlans: []string{"plan-b"}, Now: t0})
		wantErr(t, "Complete !ViaReconcile", err, contract.ErrInvalidTransition)
		_, err = s.Complete(ctx, store.CompleteInput{RequestID: r1.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK, ViaReconcile: true, Now: t0})
		wantErr(t, "partial empty plans", err, store.ErrInvalidRequest)
		_, err = s.Complete(ctx, store.CompleteInput{RequestID: r1.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, UnresolvedPlans: []string{"plan-a"}, ViaReconcile: true, Now: t0})
		wantErr(t, "succeeded with plans", err, store.ErrInvalidRequest)
		if done, err := s.Complete(ctx, store.CompleteInput{RequestID: r1.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK, Reason: "reconciled", UnresolvedPlans: []string{"plan-b", "plan-a", "plan-b"}, ViaReconcile: true, Now: t0.Add(4 * time.Second)}); err != nil || !slices.Equal(done.UnresolvedPlans, []string{"plan-a", "plan-b"}) {
			t.Fatalf("Complete(partial): %+v err=%v", done, err)
		}

		r2 := mustEnqueueReq(t, s, "lc-2", contract.ClassDeploy, []string{"host:lc-2"}, time.Time{}, t0)
		if _, err := s.ClaimNext(ctx, t0); err != nil {
			t.Fatalf("ClaimNext(r2): %v", err)
		}
		if done, err := s.Complete(ctx, store.CompleteInput{RequestID: r2.ID, State: contract.StateFailed, Outcome: contract.OutcomeRefused, UnresolvedPlans: []string{"p1"}, Now: t0}); err != nil || !slices.Equal(done.UnresolvedPlans, []string{"p1"}) {
			t.Fatalf("Complete(failed): %+v err=%v", done, err)
		}

		r3 := mustEnqueueReq(t, s, "lc-3", contract.ClassDeploy, []string{"host:lc-3"}, time.Time{}, t0)
		if _, err := s.ClaimNext(ctx, t0); err != nil {
			t.Fatalf("ClaimNext(r3): %v", err)
		}
		_, err = s.Override(ctx, r3.ID, "   ", contract.OutcomeCanceled, t0)
		wantErr(t, "Override empty reason", err, store.ErrInvalidRequest)
		execSQL(t, "UPDATE requests SET unresolved_plans_json = ? WHERE id = ?", `["keep-run"]`, r3.ID)
		if ov, err := s.Override(ctx, r3.ID, "abort", contract.OutcomeCanceled, t0); err != nil || ov.State != contract.StateFailed || !slices.Equal(ov.UnresolvedPlans, []string{"keep-run"}) {
			t.Fatalf("Override(running): %+v err=%v", ov, err)
		}

		r4 := mustEnqueueReq(t, s, "lc-4", contract.ClassDeploy, []string{"host:lc-4"}, time.Time{}, t0)
		if _, err := s.ClaimNext(ctx, t0); err != nil {
			t.Fatalf("ClaimNext(r4): %v", err)
		}
		if _, err := s.MarkUncertain(ctx, r4.ID, "stuck", t0); err != nil {
			t.Fatalf("MarkUncertain(r4): %v", err)
		}
		_, err = s.Refuse(ctx, r4.ID, "no", t0)
		wantErr(t, "Refuse uncertain", err, contract.ErrInvalidTransition)
		execSQL(t, "UPDATE requests SET unresolved_plans_json = ? WHERE id = ?", `["keep-unc"]`, r4.ID)
		if ov, err := s.Override(ctx, r4.ID, "dead", contract.OutcomeCanceled, t0); err != nil || ov.State != contract.StateFailed || !slices.Equal(ov.UnresolvedPlans, []string{"keep-unc"}) {
			t.Fatalf("Override(uncertain): %+v err=%v", ov, err)
		}
		if locks, err := s.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("expected 0 locks after overrides: %+v err=%v", locks, err)
		}

		rWait, err := s.Enqueue(ctx, store.EnqueueInput{CallerID: "cw", IdempotencyKey: "kw", Operation: "deploy", TargetKey: "tw", Class: contract.ClassDeploy, Resources: []string{"host:w"}, NeedsApproval: true, Now: t0})
		if err != nil {
			t.Fatalf("Enqueue(wait): %v", err)
		}
		if exp, err := s.Expire(ctx, rWait.Request.ID, "timeout", t0); err != nil || exp.State != contract.StateExpired || exp.Outcome != contract.OutcomeCanceled {
			t.Fatalf("Expire: %+v err=%v", exp, err)
		}
		rSup := mustEnqueueReq(t, s, "lc-sup", contract.ClassDeploy, []string{"host:sup"}, time.Time{}, t0)
		_, err = s.Supersede(ctx, rSup.ID, rSup.ID, "self", t0)
		wantErr(t, "self Supersede", err, store.ErrInvalidRequest)
		if sup, err := s.Supersede(ctx, rSup.ID, r1.ID, "replaced", t0); err != nil || sup.State != contract.StateSuperseded || sup.SupersededBy != r1.ID {
			t.Fatalf("Supersede: %+v err=%v", sup, err)
		}
		rRef := mustEnqueueReq(t, s, "lc-ref", contract.ClassDeploy, []string{"host:ref"}, time.Time{}, t0)
		if ref, err := s.Refuse(ctx, rRef.ID, "denied", t0); err != nil || ref.State != contract.StateRefused || ref.Outcome != contract.OutcomeRefused {
			t.Fatalf("Refuse: %+v err=%v", ref, err)
		}
	})

	t.Run("reconcile_failover_and_two_pass_handoff", func(t *testing.T) {
		wPrim := openWALForTest(t, "prim.wal")
		sPrim := open(t, wPrim)
		defer func() { _ = sPrim.Close() }()
		ts := t0.Format(time.RFC3339Nano)
		dbLive := mustEnqueueReq(t, sPrim, "st-live", contract.ClassDeploy, []string{"host:st-live"}, time.Time{}, t0)
		dbLost := mustEnqueueReq(t, sPrim, "st-lost", contract.ClassDeploy, []string{"host:st-lost"}, time.Time{}, t0)
		dbTerm := mustEnqueueReq(t, sPrim, "st-term", contract.ClassDeploy, []string{"host:st-term"}, time.Time{}, t0)
		dbClear := mustEnqueueReq(t, sPrim, "st-clr", contract.ClassDeploy, []string{"host:st-clr"}, time.Time{}, t0)
		dbOv := mustEnqueueReq(t, sPrim, "st-ov", contract.ClassDeploy, []string{"host:st-ov"}, time.Time{}, t0)
		execSQL(t, "UPDATE requests SET state = 'running' WHERE id = ?", dbTerm.ID)
		execSQL(t, "INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", "host:st-term", dbTerm.ID, ts)
		execSQL(t, "UPDATE requests SET state = 'running', reason = 'stale uncertain', unresolved_plans_json = ? WHERE id = ?", `["stale-plan"]`, dbClear.ID)
		execSQL(t, "INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", "host:st-clr", dbClear.ID, ts)
		execSQL(t, "UPDATE requests SET state = 'running', unresolved_plans_json = ? WHERE id = ?", `["keep-rec-ov"]`, dbOv.ID)
		execSQL(t, "INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", "host:st-ov", dbOv.ID, ts)
		execSQL(t, "INSERT INTO requests (id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key, join_key, resources_json, state, outcome, not_before, reason, superseded_by, unresolved_plans_json, created_at, updated_at) VALUES ('req-z', 9001, 'seed', 'seed-z', 'deploy', 1, 'op', 'tz', '', '[\"host:handoff\"]', 'running', '', '', '', '', '[]', ?, ?)", ts, ts)
		execSQL(t, "INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", "host:handoff", "req-z", ts)

		wRec := openWALForTest(t, "rec.wal")
		add := func(ev wal.Event) {
			ev.Time = t0
			if _, err := wRec.Append(ctx, ev); err != nil {
				t.Fatalf("wRec.Append: %v", err)
			}
		}
		for _, ev := range []wal.Event{
			{Kind: wal.EventClaim, RequestID: dbLive.ID},
			{Kind: wal.EventReserve, RequestID: dbLive.ID, Resources: []string{"host:st-live"}},
			{Kind: wal.EventStart, RequestID: dbLive.ID},
			{Kind: wal.EventClaim, RequestID: dbLost.ID},
			{Kind: wal.EventReserve, RequestID: dbLost.ID, Resources: []string{"host:st-lost"}},
			{Kind: wal.EventStart, RequestID: dbLost.ID},
			{Kind: wal.EventClaim, RequestID: dbTerm.ID},
			{Kind: wal.EventReserve, RequestID: dbTerm.ID, Resources: []string{"host:st-term"}},
			{Kind: wal.EventTerminal, RequestID: dbTerm.ID, State: contract.StateFailed, Outcome: contract.OutcomeRefused, Reason: "boom", UnresolvedPlans: []string{"p1"}},
			{Kind: wal.EventClaim, RequestID: dbClear.ID},
			{Kind: wal.EventReserve, RequestID: dbClear.ID, Resources: []string{"host:st-clr"}},
			{Kind: wal.EventTerminal, RequestID: dbClear.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK},
			{Kind: wal.EventClaim, RequestID: dbOv.ID},
			{Kind: wal.EventReserve, RequestID: dbOv.ID, Resources: []string{"host:st-ov"}},
			{Kind: wal.EventOverride, RequestID: dbOv.ID, State: contract.StateFailed, Outcome: contract.OutcomeCanceled, Reason: "aborted"},
			{Kind: wal.EventClaim, RequestID: "req-synth"},
			{Kind: wal.EventReserve, RequestID: "req-synth", Resources: []string{"host:synth"}},
			{Kind: wal.EventStart, RequestID: "req-synth"},
			{Kind: wal.EventClaim, RequestID: "req-z"},
			{Kind: wal.EventReserve, RequestID: "req-z", Resources: []string{"host:handoff"}},
			{Kind: wal.EventTerminal, RequestID: "req-z", State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Reason: "done"},
			{Kind: wal.EventClaim, RequestID: "req-a"},
			{Kind: wal.EventReserve, RequestID: "req-a", Resources: []string{"host:handoff"}},
			{Kind: wal.EventStart, RequestID: "req-a"},
		} {
			add(ev)
		}

		sRec := open(t, wRec)
		defer func() { _ = sRec.Close() }()
		live := map[string]bool{dbLive.ID: true, "req-a": true}
		actions, err := sRec.Reconcile(ctx, live, t0.Add(time.Second))
		if err != nil || len(actions) != 8 {
			t.Fatalf("Reconcile: len=%d err=%v actions=%+v", len(actions), err, actions)
		}
		for _, tc := range []struct {
			id    string
			state contract.RequestState
		}{{dbLive.ID, contract.StateRunning}, {dbLost.ID, contract.StateUncertain}, {dbTerm.ID, contract.StateFailed}, {dbClear.ID, contract.StateSucceeded}, {dbOv.ID, contract.StateFailed}, {"req-synth", contract.StateUncertain}, {"req-z", contract.StateSucceeded}, {"req-a", contract.StateRunning}} {
			if g, err := sRec.Get(ctx, tc.id); err != nil || g.State != tc.state {
				t.Fatalf("row %s: got %+v err=%v, want %s", tc.id, g, err, tc.state)
			}
		}
		if g, err := sRec.Get(ctx, dbTerm.ID); err != nil || !slices.Equal(g.UnresolvedPlans, []string{"p1"}) {
			t.Fatalf("dbTerm unresolved: %+v err=%v", g, err)
		}
		if g, err := sRec.Get(ctx, dbClear.ID); err != nil || g.Reason != "" || len(g.UnresolvedPlans) != 0 {
			t.Fatalf("dbClear stale fields not cleared: %+v err=%v", g, err)
		}
		if g, err := sRec.Get(ctx, dbOv.ID); err != nil || !slices.Equal(g.UnresolvedPlans, []string{"keep-rec-ov"}) {
			t.Fatalf("dbOv unresolved wiped: %+v err=%v", g, err)
		}
		locks, err := sRec.ListReservations(ctx)
		if err != nil {
			t.Fatalf("ListReservations: %v", err)
		}
		owner := make(map[string]string, len(locks))
		for _, l := range locks {
			owner[l.Resource] = l.RequestID
		}
		if owner["host:st-live"] != dbLive.ID || owner["host:st-lost"] != dbLost.ID || owner["host:synth"] != "req-synth" || owner["host:handoff"] != "req-a" || owner["host:st-term"] != "" || owner["host:st-clr"] != "" || owner["host:st-ov"] != "" {
			t.Fatalf("unexpected lock owners: %v", owner)
		}

		blk := mustEnqueueReq(t, sRec, "blk-synth", contract.ClassDeploy, []string{"host:synth"}, time.Time{}, t0)
		if res, err := sRec.ClaimNext(ctx, t0); err != nil || res.Claimed || res.Contention == nil || res.Contention.Code != contract.ContentionBusyRetryable || res.Contention.RequestID != blk.ID || !slices.Equal(res.Contention.HolderRequestIDs, []string{"req-synth"}) {
			t.Fatalf("expected BUSY_RETRYABLE on host:synth, got %+v err=%v", res, err)
		}
		if second, err := sRec.Reconcile(ctx, live, t0.Add(2*time.Second)); err != nil || second == nil || len(second) != 0 {
			t.Fatalf("second Reconcile: %#v err=%v", second, err)
		}

		wConf := openWALForTest(t, "conflict.wal")
		for _, ev := range append(wRec.Events(),
			wal.Event{Time: t0, Kind: wal.EventClaim, RequestID: "req-conflict"},
			wal.Event{Time: t0, Kind: wal.EventReserve, RequestID: "req-conflict", Resources: []string{"host:synth"}},
			wal.Event{Time: t0, Kind: wal.EventStart, RequestID: "req-conflict"},
		) {
			if _, err := wConf.Append(ctx, ev); err != nil {
				t.Fatalf("wConf.Append: %v", err)
			}
		}
		sConf := open(t, wConf)
		defer func() { _ = sConf.Close() }()
		confActs, err := sConf.Reconcile(ctx, map[string]bool{dbLive.ID: true, "req-a": true, "req-conflict": true}, t0)
		wantErr(t, "conflict Reconcile", err, store.ErrReservationConflict)
		if confActs != nil {
			t.Fatalf("expected nil actions on rollback, got %+v", confActs)
		}
		_, err = sConf.Get(ctx, "req-conflict")
		wantErr(t, "conflict rollback", err, store.ErrNotFound)

		mustDone(t, sRec, dbLive.ID)
		mustDone(t, sRec, "req-a")
		for _, id := range []string{dbLost.ID, "req-synth"} {
			if _, err := sRec.Override(ctx, id, "cleanup", contract.OutcomeCanceled, t0); err != nil {
				t.Fatalf("Override(%s): %v", id, err)
			}
		}
		if _, err := sRec.Refuse(ctx, blk.ID, "cleanup", t0); err != nil {
			t.Fatalf("Refuse(blk): %v", err)
		}
	})

	t.Run("orphaned_wal_claim_blocks_pre_claim_terminals", func(t *testing.T) {
		w := openWALForTest(t, "orphan.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()

		qReq := mustEnqueueReq(t, s, "orph-q", contract.ClassDeploy, []string{"host:orph-q"}, time.Time{}, t0)
		wReq, err := s.Enqueue(ctx, store.EnqueueInput{CallerID: "c-orph-w", IdempotencyKey: "k-orph-w", Operation: "deploy", TargetKey: "t-orph-w", Class: contract.ClassDeploy, Resources: []string{"host:orph-w"}, NeedsApproval: true, Now: t0})
		if err != nil {
			t.Fatalf("Enqueue(orph-w): %v", err)
		}
		for _, ev := range []wal.Event{
			{Time: t0, Kind: wal.EventClaim, RequestID: qReq.ID},
			{Time: t0, Kind: wal.EventReserve, RequestID: qReq.ID, Resources: []string{"host:orph-q"}},
			{Time: t0, Kind: wal.EventClaim, RequestID: wReq.Request.ID},
			{Time: t0, Kind: wal.EventReserve, RequestID: wReq.Request.ID, Resources: []string{"host:orph-w"}},
		} {
			if _, err := w.Append(ctx, ev); err != nil {
				t.Fatalf("w.Append: %v", err)
			}
		}

		_, err = s.Supersede(ctx, qReq.ID, "req-other", "replace", t0)
		wantErr(t, "Supersede orphan", err, contract.ErrInvalidTransition)
		_, err = s.Refuse(ctx, qReq.ID, "deny", t0)
		wantErr(t, "Refuse orphan", err, contract.ErrInvalidTransition)
		_, err = s.CancelCaller(ctx, qReq.ID, "c-orph-q", "k-orph-q", t0)
		wantErr(t, "CancelCaller orphan", err, contract.ErrInvalidTransition)
		_, err = s.Expire(ctx, wReq.Request.ID, "timeout", t0)
		wantErr(t, "Expire orphan", err, contract.ErrInvalidTransition)
		_, err = s.Refuse(ctx, wReq.Request.ID, "deny", t0)
		wantErr(t, "Refuse waiting orphan", err, contract.ErrInvalidTransition)

		if g, err := s.Get(ctx, qReq.ID); err != nil || g.State != contract.StateQueued {
			t.Fatalf("orph-q mutated: %+v err=%v", g, err)
		}
		if g, err := s.Get(ctx, wReq.Request.ID); err != nil || g.State != contract.StateWaitingApproval {
			t.Fatalf("orph-w mutated: %+v err=%v", g, err)
		}
		if _, err := s.Reconcile(ctx, nil, t0.Add(time.Second)); err != nil {
			t.Fatalf("Reconcile orphan: %v", err)
		}
		for _, id := range []string{qReq.ID, wReq.Request.ID} {
			if g, err := s.Get(ctx, id); err != nil || g.State != contract.StateUncertain {
				t.Fatalf("reconciled %s: %+v err=%v, want uncertain", id, g, err)
			}
			if _, err := s.Override(ctx, id, "cleanup", contract.OutcomeCanceled, t0); err != nil {
				t.Fatalf("Override(%s): %v", id, err)
			}
		}
	})

	t.Run("wal_ahead_of_db_blocks_duplicate_events", func(t *testing.T) {
		w := openWALForTest(t, "ahead.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()

		enqueueAndClaim := func(key, res string) store.Request {
			t.Helper()
			req := mustEnqueueReq(t, s, key, contract.ClassDeploy, []string{res}, time.Time{}, t0)
			got, err := s.ClaimNext(ctx, t0)
			if err != nil || !got.Claimed || got.Request.ID != req.ID {
				t.Fatalf("ClaimNext(%s): got %+v err=%v want %s", key, got, err, req.ID)
			}
			return req
		}
		assertLockHeld := func(label, res, reqID string) {
			t.Helper()
			locks, err := s.ListReservations(ctx)
			if err != nil {
				t.Fatalf("ListReservations(%s): %v", label, err)
			}
			for _, l := range locks {
				if l.Resource == res && l.RequestID == reqID {
					return
				}
			}
			t.Fatalf("%s: lock %s not held by %s: %+v", label, res, reqID, locks)
		}

		termReq := enqueueAndClaim("ahead-term", "host:ahead-term")
		if _, err := w.Append(ctx, wal.Event{
			Time: t0, Kind: wal.EventTerminal, RequestID: termReq.ID,
			State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Reason: "already done",
		}); err != nil {
			t.Fatalf("append term: %v", err)
		}
		eventsBefore := len(w.Events())
		_, err := s.MarkUncertain(ctx, termReq.ID, "retry", t0)
		wantErr(t, "MarkUncertain after WAL terminal", err, contract.ErrInvalidTransition)
		_, err = s.Complete(ctx, store.CompleteInput{RequestID: termReq.ID, State: contract.StateFailed, Outcome: contract.OutcomeRefused, Reason: "retry", Now: t0})
		wantErr(t, "Complete after WAL terminal", err, contract.ErrInvalidTransition)
		_, err = s.Override(ctx, termReq.ID, "retry", contract.OutcomeCanceled, t0)
		wantErr(t, "Override after WAL terminal", err, contract.ErrInvalidTransition)
		if got := len(w.Events()); got != eventsBefore {
			t.Fatalf("WAL grew after terminal rejections: got %d want %d", got, eventsBefore)
		}
		if g, err := s.Get(ctx, termReq.ID); err != nil || g.State != contract.StateRunning {
			t.Fatalf("termReq mutated: %+v err=%v", g, err)
		}
		assertLockHeld("termReq", "host:ahead-term", termReq.ID)

		ovReq := enqueueAndClaim("ahead-ov", "host:ahead-ov")
		if _, err := w.Append(ctx, wal.Event{
			Time: t0, Kind: wal.EventOverride, RequestID: ovReq.ID,
			State: contract.StateFailed, Outcome: contract.OutcomeCanceled, Reason: "already aborted",
		}); err != nil {
			t.Fatalf("append override: %v", err)
		}
		eventsBefore = len(w.Events())
		_, err = s.Complete(ctx, store.CompleteInput{RequestID: ovReq.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Reason: "retry", Now: t0})
		wantErr(t, "Complete after WAL override", err, contract.ErrInvalidTransition)
		_, err = s.Override(ctx, ovReq.ID, "retry", contract.OutcomeCanceled, t0)
		wantErr(t, "Override after WAL override", err, contract.ErrInvalidTransition)
		_, err = s.MarkUncertain(ctx, ovReq.ID, "retry", t0)
		wantErr(t, "MarkUncertain after WAL override", err, contract.ErrInvalidTransition)
		if got := len(w.Events()); got != eventsBefore {
			t.Fatalf("WAL grew after override rejections: got %d want %d", got, eventsBefore)
		}
		if g, err := s.Get(ctx, ovReq.ID); err != nil || g.State != contract.StateRunning {
			t.Fatalf("ovReq mutated: %+v err=%v", g, err)
		}
		assertLockHeld("ovReq", "host:ahead-ov", ovReq.ID)

		uncReq := enqueueAndClaim("ahead-unc", "host:ahead-unc")
		if _, err := w.Append(ctx, wal.Event{
			Time: t0, Kind: wal.EventUncertain, RequestID: uncReq.ID,
			State: contract.StateUncertain, Outcome: contract.OutcomeUncertain,
			Resources: []string{"host:ahead-unc"}, Reason: "already uncertain",
		}); err != nil {
			t.Fatalf("append uncertain: %v", err)
		}
		eventsBefore = len(w.Events())
		_, err = s.MarkUncertain(ctx, uncReq.ID, "retry", t0)
		wantErr(t, "MarkUncertain after WAL uncertain", err, contract.ErrInvalidTransition)
		if got := len(w.Events()); got != eventsBefore {
			t.Fatalf("WAL grew after uncertain rejection: got %d want %d", got, eventsBefore)
		}
		if g, err := s.Get(ctx, uncReq.ID); err != nil || g.State != contract.StateRunning {
			t.Fatalf("uncReq mutated: %+v err=%v", g, err)
		}
		assertLockHeld("uncReq", "host:ahead-unc", uncReq.ID)

		if _, err := s.Reconcile(ctx, nil, t0.Add(time.Second)); err != nil {
			t.Fatalf("Reconcile ahead: %v", err)
		}
		if g, err := s.Get(ctx, termReq.ID); err != nil || g.State != contract.StateSucceeded {
			t.Fatalf("reconciled termReq: %+v err=%v, want succeeded", g, err)
		}
		if g, err := s.Get(ctx, ovReq.ID); err != nil || g.State != contract.StateFailed {
			t.Fatalf("reconciled ovReq: %+v err=%v, want failed", g, err)
		}
		if g, err := s.Get(ctx, uncReq.ID); err != nil || g.State != contract.StateUncertain {
			t.Fatalf("reconciled uncReq: %+v err=%v, want uncertain", g, err)
		}
		if _, err := s.Override(ctx, uncReq.ID, "cleanup", contract.OutcomeCanceled, t0); err != nil {
			t.Fatalf("Override(uncReq): %v", err)
		}
		if locks, err := s.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("expected 0 locks after reconcile+cleanup, got %+v err=%v", locks, err)
		}
	})

	t.Run("concurrent_claim_next_race", func(t *testing.T) {
		w := openWALForTest(t, "race.wal")
		s := open(t, w)
		defer func() { _ = s.Close() }()
		for i := range 4 {
			mustEnqueueReq(t, s, fmt.Sprintf("ov-%d", i), contract.ClassDeploy, []string{"host:race-shared"}, time.Time{}, t0)
			mustEnqueueReq(t, s, fmt.Sprintf("dj-%d", i), contract.ClassDeploy, []string{fmt.Sprintf("host:race-dj-%d", i)}, time.Time{}, t0)
		}
		const workers = 10
		var wg sync.WaitGroup
		var mu sync.Mutex
		claimed := make(map[string]int)
		errs := make([]error, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				res, err := s.ClaimNext(ctx, t0)
				if err != nil {
					errs[idx] = err
					return
				}
				if res.Claimed {
					mu.Lock()
					claimed[res.Request.ID]++
					mu.Unlock()
				}
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("worker %d: %v", i, err)
			}
		}
		if len(claimed) != 5 {
			t.Fatalf("want 5 claimed, got %d: %v", len(claimed), claimed)
		}
		for id, n := range claimed {
			if n != 1 {
				t.Fatalf("request %s claimed %d times", id, n)
			}
		}
		if locks, err := s.ListReservations(ctx); err != nil || len(locks) != 5 {
			t.Fatalf("want 5 locks, got %+v err=%v", locks, err)
		}
	})
}

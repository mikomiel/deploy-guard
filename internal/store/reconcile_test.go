package store_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

type recH struct {
	claimH
	raw func(string, ...any)
}

func rebindDollar(q string) string {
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

func TestReconcileSQLite(t *testing.T) {
	runReconcileSuite(t, func(t *testing.T, with bool) recH {
		t.Helper()
		d := t.TempDir()
		w, p := openWAL(t, d, with), filepath.Join(d, "r.db")
		s, err := store.OpenSQLite(tcCtx, p, w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		ex := func(q string, a ...any) { execDB(t, "sqlite", p, q, a...) }
		return recH{claimH{t, s, w, ex}, ex}
	})
}

func TestReconcilePostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	reset := func(t *testing.T) {
		execDB(t, "pgx", dsn, "DROP TABLE IF EXISTS reservations,request_callers,failed_deploys,requests,schema_migrations")
	}
	t.Cleanup(func() { reset(t) })
	runReconcileSuite(t, func(t *testing.T, with bool) recH {
		t.Helper()
		reset(t)
		w := openWAL(t, t.TempDir(), with)
		s, err := store.OpenPostgres(tcCtx, dsn, w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		ex := func(q string, a ...any) { execDB(t, "pgx", dsn, rebindDollar(q), a...) }
		return recH{claimH{t, s, w, ex}, ex}
	})
}

func (h recH) append(ev wal.Event) {
	h.Helper()
	if ev.Time.IsZero() {
		ev.Time = tcT0
	}
	if _, err := h.w.Append(tcCtx, ev); err != nil {
		h.Fatal(err)
	}
}

func (h recH) insertRow(id string, seq int, st contract.RequestState, resJSON, reason, plansJSON string) {
	h.Helper()
	h.raw(`INSERT INTO requests (
		id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
		join_key, resources_json, state, outcome, not_before, reason, superseded_by,
		unresolved_plans_json, created_at, updated_at
	) VALUES (?, ?, 'seed', ?, 'deploy', 1, 'deploy', 't', '', ?, ?, '', '', ?, '', ?, ?, ?)`,
		id, seq, "k-"+id, resJSON, string(st), reason, plansJSON,
		"2026-02-03T04:05:06.000000000Z", "2026-02-03T04:05:06.000000000Z")
}

func (h recH) lockMap() map[string]string {
	h.Helper()
	got, err := h.s.ListReservations(tcCtx)
	if err != nil {
		h.Fatal(err)
	}
	m := make(map[string]string, len(got))
	for _, r := range got {
		m[r.Resource] = r.RequestID
	}
	return m
}

func (h recH) actMap(acts []wal.ReconcileAction) map[string]wal.ReconcileKind {
	m := make(map[string]wal.ReconcileKind, len(acts))
	for _, a := range acts {
		m[a.RequestID] = a.Kind
	}
	return m
}

func runReconcileSuite(t *testing.T, newH func(*testing.T, bool) recH) {
	t.Run("wal_required", func(t *testing.T) {
		h := newH(t, false)
		acts, err := h.s.Reconcile(tcCtx, nil, tcT0)
		if acts != nil || !errors.Is(err, store.ErrWALRequired) {
			h.Fatalf("got (%v, %v), want (nil, ErrWALRequired)", acts, err)
		}
	})

	t.Run("failover_reconcile_and_two_pass_handoff", func(t *testing.T) {
		h := newH(t, true)
		// Claim DB-aligned rows before injecting WAL-ahead events.
		idFail := h.q("fail", tcDep, "host:fail")
		h.claim()
		h.raw("UPDATE requests SET reason = ?, unresolved_plans_json = ? WHERE id = ?", "old-reason", `["keep-fl"]`, idFail)
		idFailPlans := h.q("fp", tcDep, "host:fp")
		h.claim()
		idClear := h.q("clr", tcDep, "host:clr")
		h.claim()
		h.raw("UPDATE requests SET reason = ?, unresolved_plans_json = ? WHERE id = ?", "stale-reason", `["stale"]`, idClear)
		idOv := h.q("ov", tcDep, "host:ov")
		h.claim()
		h.raw("UPDATE requests SET unresolved_plans_json = ? WHERE id = ?", `["keep-ov"]`, idOv)

		// 1. Stale queued + WAL claim/reserve/start with live scope -> reattach running.
		idLive := h.q("live", tcDep, "host:live")
		h.evC(idLive)
		h.ev(wal.EventReserve, idLive, "", "", "host:live")
		h.ev(wal.EventStart, idLive, "", "")

		// 2. Same without live scope -> mark uncertain (never back to queued).
		idDead := h.q("dead", tcDep, "host:dead")
		h.evC(idDead)
		h.ev(wal.EventReserve, idDead, "", "", "host:dead")
		h.ev(wal.EventStart, idDead, "", "")

		// 3. Stale running with plans + WAL terminal(failed, ok, reason="") clears reason and preserves plans.
		h.ev(wal.EventTerminal, idFail, tcSFl, tcOK)

		// 3b. Stale running + WAL terminal(failed, ok, unresolved=["p1"]) -> adopt terminal and write plans.
		h.append(wal.Event{Kind: wal.EventTerminal, RequestID: idFailPlans, State: tcSFl, Outcome: tcOK, Reason: "boom", UnresolvedPlans: []string{"p1"}})

		// 4. Stale running with stale reason + plans + WAL terminal(succeeded, ok, reason="") -> clears both.
		h.append(wal.Event{Kind: wal.EventTerminal, RequestID: idClear, State: tcSOK, Outcome: tcOK})

		// 5. Stale running with plans + WAL override(failed, canceled, "aborted") -> preserves plans, sets reason.
		h.append(wal.Event{Kind: wal.EventOverride, RequestID: idOv, State: tcSFl, Outcome: tcCa, Reason: "aborted"})

		// 6. Missing DB row + WAL claim/reserve/start -> synthesized uncertain row + lock.
		const idLostRun = "req-lost-run"
		h.evC(idLostRun)
		h.ev(wal.EventReserve, idLostRun, "", "", "host:lost")
		h.ev(wal.EventStart, idLostRun, "", "")

		// 7. Missing DB row + WAL claim/reserve/start/terminal -> tombstone row preserves canonical resources.
		const idLostTerm = "req-lost-term"
		h.evC(idLostTerm)
		h.ev(wal.EventReserve, idLostTerm, "", "", "host:lost-b")
		h.ev(wal.EventReserve, idLostTerm, "", "", "host:lost-a")
		h.ev(wal.EventStart, idLostTerm, "", "")
		h.append(wal.Event{Kind: wal.EventTerminal, RequestID: idLostTerm, State: tcSFl, Outcome: tcOK, Reason: "lost", UnresolvedPlans: []string{"p-lost"}})

		// 8. Two-pass handoff: req-a sorts before req-z in PlanReconciliation output.
		h.insertRow("req-z", 100, contract.StateRunning, `["host:handoff"]`, "", "[]")
		h.raw("INSERT INTO reservations (resource, request_id, acquired_at) VALUES (?, ?, ?)", "host:handoff", "req-z", "2026-02-03T04:05:06.000000000Z")
		h.evC("req-z")
		h.ev(wal.EventReserve, "req-z", "", "", "host:handoff")
		h.ev(wal.EventStart, "req-z", "", "")
		h.append(wal.Event{Kind: wal.EventTerminal, RequestID: "req-z", State: tcSOK, Outcome: tcOK})

		h.insertRow("req-a", 101, contract.StateQueued, `["host:handoff"]`, "", "[]")
		h.evC("req-a")
		h.ev(wal.EventReserve, "req-a", "", "", "host:handoff")
		h.ev(wal.EventStart, "req-a", "", "")

		// 9. Unstarted claim on running row without locks -> released back to queued.
		h.insertRow("req-rel", 102, contract.StateRunning, `["host:rel"]`, "", "[]")
		h.evC("req-rel")

		live := map[string]bool{idLive: true, idDead: false, "req-a": true}
		acts, err := h.s.Reconcile(tcCtx, live, tcT0)
		if err != nil {
			h.Fatalf("Reconcile: %v", err)
		}
		am := h.actMap(acts)
		wantKinds := map[string]wal.ReconcileKind{
			idLive:      wal.ActionReattachRunning,
			idDead:      wal.ActionMarkUncertain,
			idFail:      wal.ActionAdoptTerminal,
			idFailPlans: wal.ActionAdoptTerminal,
			idClear:     wal.ActionAdoptTerminal,
			idOv:        wal.ActionAdoptTerminal,
			idLostRun:   wal.ActionMarkUncertain,
			idLostTerm:  wal.ActionAdoptTerminal,
			"req-z":     wal.ActionAdoptTerminal,
			"req-a":     wal.ActionReattachRunning,
			"req-rel":   wal.ActionReleaseUnstartedClaim,
		}
		for id, want := range wantKinds {
			if am[id] != want {
				h.Fatalf("action[%s] = %q, want %q", id, am[id], want)
			}
		}

		// Verify states, reasons, unresolved plans, and tombstones.
		check := func(id string, st contract.RequestState, out contract.Outcome, reason string, plans []string) {
			h.Helper()
			r, err := h.s.Get(tcCtx, id)
			if err != nil {
				h.Fatalf("Get(%s): %v", id, err)
			}
			if r.State != st || r.Outcome != out || r.Reason != reason || !slices.Equal(r.UnresolvedPlans, plans) {
				h.Fatalf("row %s = (%s,%s,%q,%v), want (%s,%s,%q,%v)", id, r.State, r.Outcome, r.Reason, r.UnresolvedPlans, st, out, reason, plans)
			}
		}
		check(idLive, contract.StateRunning, "", "", []string{})
		check(idDead, tcSUn, tcUn, "", []string{})
		check(idFail, tcSFl, tcOK, "", []string{"keep-fl"})
		check(idFailPlans, tcSFl, tcOK, "boom", []string{"p1"})
		check(idClear, tcSOK, tcOK, "", []string{})
		check(idOv, tcSFl, tcCa, "aborted", []string{"keep-ov"})
		check(idLostRun, tcSUn, tcUn, "", []string{})
		check(idLostTerm, tcSFl, tcOK, "lost", []string{"p-lost"})
		if r, err := h.s.Get(tcCtx, idLostTerm); err != nil || !slices.Equal(r.Resources, []string{"host:lost-a", "host:lost-b"}) {
			h.Fatalf("idLostTerm resources = (%v, %v), want [host:lost-a host:lost-b]", r.Resources, err)
		}
		check("req-z", tcSOK, tcOK, "", []string{})
		check("req-a", contract.StateRunning, "", "", []string{})
		check("req-rel", contract.StateQueued, "", "", []string{})

		locks := h.lockMap()
		wantLocks := map[string]string{
			"host:live":    idLive,
			"host:dead":    idDead,
			"host:lost":    idLostRun,
			"host:handoff": "req-a",
		}
		if len(locks) != len(wantLocks) {
			h.Fatalf("locks = %v, want %v", locks, wantLocks)
		}
		for res, holder := range wantLocks {
			if locks[res] != holder {
				h.Fatalf("lock[%s] = %q, want %q", res, locks[res], holder)
			}
		}

		// Idempotent second call returns non-nil empty slice.
		again, err := h.s.Reconcile(tcCtx, live, tcT0)
		if err != nil || again == nil || len(again) != 0 {
			h.Fatalf("second Reconcile = (%#v, %v), want empty non-nil slice", again, err)
		}
	})

	t.Run("end_to_end_reconcile_unblocks_claim_next", func(t *testing.T) {
		h := newH(t, true)
		idOrph := h.q("orph", tcDep, "host:orph")
		idFree := h.q("free", tcChk, "host:free")
		h.evC(idOrph)
		h.ev(wal.EventReserve, idOrph, "", "", "host:orph")

		_, err := h.s.ClaimNext(tcCtx, tcT0)
		h.is(err, tcRec, tcInv)

		acts, err := h.s.Reconcile(tcCtx, nil, tcT0)
		if err != nil || len(acts) != 1 || acts[0].Kind != wal.ActionMarkUncertain || acts[0].RequestID != idOrph {
			h.Fatalf("Reconcile = (%+v, %v)", acts, err)
		}
		h.wc(idFree)

		idWait := h.q("wait", tcDep, "host:orph")
		b, err := h.s.ClaimNext(tcCtx, tcT0)
		if err != nil || b.Claimed || b.Contention == nil ||
			b.Contention.Code != contract.ContentionBusyRetryable ||
			b.Contention.RequestID != idWait ||
			!slices.Equal(b.Contention.HolderRequestIDs, []string{idOrph}) {
			h.Fatalf("busy = (%+v, %v)", b, err)
		}

		if _, err := h.s.Complete(tcCtx, store.CompleteInput{
			RequestID: idOrph, State: tcSFl, Outcome: tcOK, ViaReconcile: true, Now: tcT0,
		}); err != nil {
			h.Fatalf("Complete(ViaReconcile): %v", err)
		}
		h.wc(idWait)
	})

	t.Run("reservation_conflict_rolls_back_and_returns_nil_actions", func(t *testing.T) {
		h := newH(t, true)
		idHolder := h.q("hold", tcDep, "host:shared")
		h.claim()
		h.ev(wal.EventStart, idHolder, "", "")

		idTerm := h.q("term", tcDep, "host:c")
		h.claim()
		h.ev(wal.EventTerminal, idTerm, tcSOK, tcOK)

		idConflict := h.q("conf", tcDep, "host:shared")
		h.evC(idConflict)
		h.ev(wal.EventReserve, idConflict, "", "", "host:shared")
		h.ev(wal.EventStart, idConflict, "", "")

		acts, err := h.s.Reconcile(tcCtx, map[string]bool{idHolder: true, idConflict: true}, tcT0)
		if acts != nil || !errors.Is(err, store.ErrReservationConflict) {
			h.Fatalf("got (%v, %v), want (nil, ErrReservationConflict)", acts, err)
		}
		// Pass 1 mutation on idTerm and Pass 2 target idConflict must remain untouched.
		if r, err := h.s.Get(tcCtx, idTerm); err != nil || r.State != contract.StateRunning {
			h.Fatalf("idTerm = (%s, %v), want running", r.State, err)
		}
		if r, err := h.s.Get(tcCtx, idConflict); err != nil || r.State != contract.StateQueued {
			h.Fatalf("idConflict = (%s, %v), want queued", r.State, err)
		}
		locks := h.lockMap()
		if locks["host:shared"] != idHolder || locks["host:c"] != idTerm {
			h.Fatalf("locks mutated: %v", locks)
		}
	})

	t.Run("unknown_live_scope_and_lone_claim_missing_row", func(t *testing.T) {
		h := newH(t, true)
		// Missing DB row with lone EventClaim returns empty non-nil actions (no phantom release).
		h.evC("req-lone")
		acts, err := h.s.Reconcile(tcCtx, nil, tcT0)
		if err != nil || acts == nil || len(acts) != 0 {
			h.Fatalf("lone claim Reconcile = (%#v, %v), want empty non-nil", acts, err)
		}
		if _, err := h.s.Get(tcCtx, "req-lone"); !errors.Is(err, store.ErrNotFound) {
			h.Fatalf("req-lone Get err = %v, want ErrNotFound", err)
		}

		// Unknown live scope persists uncertain with no locks and blocks ClaimNext globally.
		idFree := h.q("free", tcChk, "host:free")
		live := map[string]bool{"req-unknown": true}
		acts, err = h.s.Reconcile(tcCtx, live, tcT0)
		if err != nil || len(acts) != 1 || acts[0].Kind != wal.ActionMarkUncertain || acts[0].RequestID != "req-unknown" {
			h.Fatalf("unknown live Reconcile = (%+v, %v)", acts, err)
		}
		if r, err := h.s.Get(tcCtx, "req-unknown"); err != nil || r.State != tcSUn || len(r.Resources) != 0 {
			h.Fatalf("req-unknown = (%+v, %v), want uncertain with empty resources", r, err)
		}
		_, err = h.s.ClaimNext(tcCtx, tcT0)
		h.is(err, tcRec, tcInv)
		if again, err := h.s.Reconcile(tcCtx, live, tcT0); err != nil || again == nil || len(again) != 0 {
			h.Fatalf("second unknown Reconcile = (%#v, %v), want empty non-nil", again, err)
		}
		if _, err := h.s.Override(tcCtx, "req-unknown", "cleared", tcCa, tcT0); err != nil {
			h.Fatalf("Override(req-unknown): %v", err)
		}
		h.wc(idFree)
	})

	t.Run("fail_closed_terminal_db_without_wal_terminal", func(t *testing.T) {
		h := newH(t, true)
		h.insertRow("req-term-only", 200, contract.StateSuperseded, `["host:t"]`, "dup", "[]")
		h.evC("req-term-only")
		acts, err := h.s.Reconcile(tcCtx, nil, tcT0)
		if acts != nil || !errors.Is(err, tcInv) {
			h.Fatalf("got (%v, %v), want (nil, ErrInvalidTransition)", acts, err)
		}
	})

	t.Run("deploy_ref_and_failed_deploy_latch", func(t *testing.T) {
		h := newH(t, true)
		// Claim DB-aligned rows before injecting WAL-ahead events.
		idLag := h.q("lag", tcDep, "host:lag")
		h.claim()
		idLatch := h.q("latch", tcDep, "host:latch")
		h.claim()

		// 1. Existing running row missing deploy_ref restored from EventStart.
		h.append(wal.Event{Kind: wal.EventStart, RequestID: idLag, TargetKey: "t-lag", DeployRef: "ref-lag"})

		// 2. Missing row with EventStart carrying TargetKey/DeployRef synthesized with deploy_ref.
		const idMissRun = "req-miss-ref"
		h.evC(idMissRun)
		h.ev(wal.EventReserve, idMissRun, "", "", "host:miss-ref")
		h.append(wal.Event{Kind: wal.EventStart, RequestID: idMissRun, TargetKey: "svc-miss", DeployRef: "ref-miss"})

		// 3. Existing row with WAL EventTerminal + LatchFailedDeploy creates failed_deploys atomically.
		h.append(wal.Event{Kind: wal.EventStart, RequestID: idLatch, TargetKey: "t-latch", DeployRef: "ref-latch"})
		h.append(wal.Event{
			Kind: wal.EventTerminal, RequestID: idLatch, State: tcSFl, Outcome: tcOK,
			TargetKey: "t-latch", DeployRef: "ref-latch", LatchFailedDeploy: true, Reason: "failed apply",
		})

		// 4. Synthesized missing row with WAL EventTerminal + LatchFailedDeploy latches too.
		const idSynthLatch = "req-synth-latch"
		h.evC(idSynthLatch)
		h.ev(wal.EventReserve, idSynthLatch, "", "", "host:synth-latch")
		h.append(wal.Event{Kind: wal.EventStart, RequestID: idSynthLatch, TargetKey: "svc-synth", DeployRef: "ref-synth"})
		h.append(wal.Event{
			Kind: wal.EventTerminal, RequestID: idSynthLatch, State: contract.StatePartial, Outcome: tcOK,
			TargetKey: "svc-synth", DeployRef: "ref-synth", LatchFailedDeploy: true, UnresolvedPlans: []string{"plan-1"},
		})

		live := map[string]bool{idLag: true, idMissRun: true}
		acts, err := h.s.Reconcile(tcCtx, live, tcT0)
		if err != nil {
			h.Fatalf("Reconcile: %v", err)
		}
		am := h.actMap(acts)
		if am[idLag] != wal.ActionReattachRunning || am[idMissRun] != wal.ActionReattachRunning ||
			am[idLatch] != wal.ActionAdoptTerminal || am[idSynthLatch] != wal.ActionAdoptTerminal {
			h.Fatalf("unexpected actions: %+v", am)
		}

		for id, want := range map[string]struct {
			target, ref string
			class       contract.RequestClass
			state       contract.RequestState
		}{
			idLag:        {"t-lag", "ref-lag", contract.ClassDeploy, contract.StateRunning},
			idMissRun:    {"svc-miss", "ref-miss", contract.ClassDeploy, contract.StateRunning},
			idLatch:      {"t-latch", "ref-latch", contract.ClassDeploy, tcSFl},
			idSynthLatch: {"svc-synth", "ref-synth", contract.ClassDeploy, contract.StatePartial},
		} {
			got, err := h.s.Get(tcCtx, id)
			if err != nil {
				h.Fatalf("Get(%s): %v", id, err)
			}
			if got.TargetKey != want.target || got.DeployRef != want.ref || got.Class != want.class || got.State != want.state {
				h.Fatalf("row %s = (%s,%s,%s,%s), want (%s,%s,%s,%s)",
					id, got.TargetKey, got.DeployRef, got.Class, got.State, want.target, want.ref, want.class, want.state)
			}
		}

		for _, pair := range [][2]string{{"t-latch", "ref-latch"}, {"svc-synth", "ref-synth"}} {
			if held, err := h.s.IsFailedDeployHeld(tcCtx, pair[0], pair[1]); err != nil || !held {
				h.Fatalf("expected hold for %v, got (%t, %v)", pair, held, err)
			}
		}

		again, err := h.s.Reconcile(tcCtx, live, tcT0)
		if err != nil || again == nil || len(again) != 0 {
			h.Fatalf("second Reconcile = (%#v, %v), want empty non-nil", again, err)
		}
	})
}

func TestFailoverSynthesisSQLite(t *testing.T) {
	dir := t.TempDir()
	w := openWAL(t, dir, true)
	db1, err := store.OpenSQLite(tcCtx, filepath.Join(dir, "db1.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })
	runFailoverSynthesisSuite(t, db1, func(t *testing.T) *store.Store {
		t.Helper()
		db2, err := store.OpenSQLite(tcCtx, filepath.Join(dir, "db2.sqlite"), w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		return db2
	})
}

func TestFailoverSynthesisPostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	reset := func(t *testing.T) {
		t.Helper()
		execDB(t, "pgx", dsn, "DROP TABLE IF EXISTS reservations,request_callers,failed_deploys,requests,schema_migrations")
	}
	reset(t)
	t.Cleanup(func() { reset(t) })
	w := openWAL(t, t.TempDir(), true)
	db1, err := store.OpenPostgres(tcCtx, dsn, w)
	if err != nil {
		t.Fatal(err)
	}
	runFailoverSynthesisSuite(t, db1, func(t *testing.T) *store.Store {
		t.Helper()
		if err := db1.Close(); err != nil {
			t.Fatal(err)
		}
		reset(t)
		db2, err := store.OpenPostgres(tcCtx, dsn, w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		return db2
	})
}

func runFailoverSynthesisSuite(t *testing.T, db1 *store.Store, openEmptyDB2 func(*testing.T) *store.Store) {
	// 1. Joined deploy completed failed with server-resolved DeployRef.
	enq1, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy-app", TargetKey: "svc-f",
		JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f.example.test"}, Now: tcT0,
	})
	if err != nil {
		t.Fatal(err)
	}
	enqJoin, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c2", IdempotencyKey: "k2", Operation: "deploy-app", TargetKey: "svc-f",
		JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f.example.test"}, Now: tcT0,
	})
	if err != nil || !enqJoin.Joined || enqJoin.Request.ID != enq1.Request.ID {
		t.Fatalf("join = (%+v, %v)", enqJoin, err)
	}
	if _, err := db1.CancelCaller(tcCtx, enq1.Request.ID, "c1", "k1", tcT0); err != nil {
		t.Fatal(err)
	}
	// 2. Active running deploy with caller-supplied DeployRef.
	enqAct, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c3", IdempotencyKey: "k3", Operation: "deploy-svc", TargetKey: "svc-active",
		DeployRef: "ref-active", Class: contract.ClassDeploy, Resources: []string{"host:act.example.test"}, Now: tcT0,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 3. Server-resolved DeployRef completed Succeeded with RecordFailedDeploy=false and no MarkStarted.
	enqOk, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c4", IdempotencyKey: "k4", Operation: "deploy-ok", TargetKey: "svc-ok",
		Class: contract.ClassDeploy, Resources: []string{"host:ok.example.test"}, Now: tcT0,
	})
	if err != nil {
		t.Fatal(err)
	}
	// 4. Server-resolved DeployRef interrupted right after SetDeployRef (before MarkStarted).
	enqPre, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c5", IdempotencyKey: "k5", Operation: "deploy-pre", TargetKey: "svc-pre",
		Class: contract.ClassDeploy, Resources: []string{"host:pre.example.test"}, Now: tcT0,
	})
	if err != nil {
		t.Fatal(err)
	}

	if c, err := db1.ClaimNext(tcCtx, tcT0); err != nil || !c.Claimed || c.Request.ID != enq1.Request.ID {
		t.Fatalf("ClaimNext(1) = (%+v, %v)", c, err)
	}
	if _, err := db1.SetDeployRef(tcCtx, enq1.Request.ID, "ref-srv", tcT0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.MarkStarted(tcCtx, enq1.Request.ID, tcT0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Complete(tcCtx, store.CompleteInput{
		RequestID: enq1.Request.ID, State: tcSFl, Outcome: tcOK,
		Reason: "apply boom", RecordFailedDeploy: true, Now: tcT0,
	}); err != nil {
		t.Fatal(err)
	}

	if c, err := db1.ClaimNext(tcCtx, tcT0); err != nil || !c.Claimed || c.Request.ID != enqAct.Request.ID {
		t.Fatalf("ClaimNext(active) = (%+v, %v)", c, err)
	}
	if _, err := db1.MarkStarted(tcCtx, enqAct.Request.ID, tcT0); err != nil {
		t.Fatal(err)
	}

	if c, err := db1.ClaimNext(tcCtx, tcT0); err != nil || !c.Claimed || c.Request.ID != enqOk.Request.ID {
		t.Fatalf("ClaimNext(ok) = (%+v, %v)", c, err)
	}
	if _, err := db1.SetDeployRef(tcCtx, enqOk.Request.ID, "ref-ok", tcT0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Complete(tcCtx, store.CompleteInput{
		RequestID: enqOk.Request.ID, State: tcSOK, Outcome: tcOK, Now: tcT0,
	}); err != nil {
		t.Fatal(err)
	}

	if c, err := db1.ClaimNext(tcCtx, tcT0); err != nil || !c.Claimed || c.Request.ID != enqPre.Request.ID {
		t.Fatalf("ClaimNext(pre) = (%+v, %v)", c, err)
	}
	if _, err := db1.SetDeployRef(tcCtx, enqPre.Request.ID, "ref-pre", tcT0); err != nil {
		t.Fatal(err)
	}

	db2 := openEmptyDB2(t)
	if _, err := db2.Reconcile(tcCtx, map[string]bool{enqAct.Request.ID: true}, tcT0); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}

	got1, err := db2.Get(tcCtx, enq1.Request.ID)
	if err != nil {
		t.Fatalf("db2.Get(1): %v", err)
	}
	if got1.CallerID != "c1" || got1.IdempotencyKey != "k1" || got1.Class != contract.ClassDeploy ||
		got1.Operation != "deploy-app" || got1.TargetKey != "svc-f" || got1.JoinKey != "join-f" ||
		got1.CallerDeployRef != "" || got1.DeployRef != "ref-srv" || got1.State != tcSFl {
		t.Fatalf("synthesized completed row = %+v", got1)
	}
	if held, err := db2.IsFailedDeployHeld(tcCtx, "svc-f", "ref-srv"); err != nil || !held {
		t.Fatalf("db2 hold = (%t, %v), want (true, nil)", held, err)
	}
	// Both original callers replay cleanly to the original request ID; payload mismatch conflicts.
	for _, pair := range [][2]string{{"c1", "k1"}, {"c2", "k2"}} {
		replay, err := db2.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: pair[0], IdempotencyKey: pair[1], Operation: "deploy-app", TargetKey: "svc-f",
			JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f.example.test"}, Now: tcT0,
		})
		if err != nil || !replay.Reused || replay.Request.ID != enq1.Request.ID {
			t.Fatalf("replay %v = (%+v, %v), want reused %s", pair, replay, err, enq1.Request.ID)
		}
	}
	if _, err := db2.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "c2", IdempotencyKey: "k2", Operation: "other-op", TargetKey: "svc-f",
		JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f.example.test"}, Now: tcT0,
	}); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("replay conflict err = %v, want ErrIdempotencyConflict", err)
	}

	gotAct, err := db2.Get(tcCtx, enqAct.Request.ID)
	if err != nil {
		t.Fatalf("db2.Get(active): %v", err)
	}
	if gotAct.Operation != "deploy-svc" || gotAct.TargetKey != "svc-active" ||
		gotAct.CallerDeployRef != "ref-active" || gotAct.DeployRef != "ref-active" || gotAct.State != contract.StateRunning {
		t.Fatalf("synthesized active row = %+v", gotAct)
	}

	gotOk, err := db2.Get(tcCtx, enqOk.Request.ID)
	if err != nil || gotOk.DeployRef != "ref-ok" || gotOk.CallerDeployRef != "" || gotOk.State != tcSOK {
		t.Fatalf("synthesized ok row = (%+v, %v), want succeeded with deploy_ref=ref-ok", gotOk, err)
	}
	gotPre, err := db2.Get(tcCtx, enqPre.Request.ID)
	if err != nil || gotPre.DeployRef != "ref-pre" || gotPre.CallerDeployRef != "" ||
		gotPre.TargetKey != "svc-pre" || gotPre.Operation != "deploy-pre" || gotPre.State != tcSUn {
		t.Fatalf("synthesized pre-start row = (%+v, %v), want uncertain with deploy_ref=ref-pre", gotPre, err)
	}
}

func TestLoneClaimSkipsJoinAndPreservesCallers(t *testing.T) {
	dir := t.TempDir()
	w := openWAL(t, dir, true)
	db1, err := store.OpenSQLite(tcCtx, filepath.Join(dir, "lc1.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })

	j1, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "lc-1", IdempotencyKey: "lk-1", Operation: "deploy-j", TargetKey: "svc-j",
		JoinKey: "join-crash", Class: contract.ClassDeploy, Resources: []string{"host:j.example.test"}, Now: tcT0,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate crash after EventClaim fsync before EventReserve / DB commit.
	if _, err := w.Append(tcCtx, wal.Event{
		Time: tcT0, Kind: wal.EventClaim, RequestID: j1.Request.ID,
		RequestMeta: &wal.RequestMetadata{
			CallerID: "lc-1", IdempotencyKey: "lk-1", Class: contract.ClassDeploy,
			Operation: "deploy-j", TargetKey: "svc-j", JoinKey: "join-crash",
			Callers: []wal.CallerRecord{{CallerID: "lc-1", IdempotencyKey: "lk-1"}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Second caller with matching JoinKey must NOT join onto j1 once EventClaim hit WAL.
	j2, err := db1.Enqueue(tcCtx, store.EnqueueInput{
		CallerID: "lc-2", IdempotencyKey: "lk-2", Operation: "deploy-j", TargetKey: "svc-j",
		JoinKey: "join-crash", Class: contract.ClassDeploy, Resources: []string{"host:j.example.test"}, Now: tcT0,
	})
	if err != nil || j2.Joined || j2.Request.ID == j1.Request.ID {
		t.Fatalf("j2 = (%+v, %v), want separate non-joined request", j2, err)
	}

	for _, id := range []string{j1.Request.ID, j2.Request.ID} {
		c, err := db1.ClaimNext(tcCtx, tcT0)
		if err != nil || !c.Claimed || c.Request.ID != id {
			t.Fatalf("ClaimNext(%s) = (%+v, %v)", id, c, err)
		}
		if _, err := db1.Complete(tcCtx, store.CompleteInput{
			RequestID: id, State: tcSOK, Outcome: tcOK, Now: tcT0,
		}); err != nil {
			t.Fatal(err)
		}
	}

	db2, err := store.OpenSQLite(tcCtx, filepath.Join(dir, "lc2.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if _, err := db2.Reconcile(tcCtx, nil, tcT0); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	for _, tc := range []struct{ caller, key, wantID string }{
		{"lc-1", "lk-1", j1.Request.ID},
		{"lc-2", "lk-2", j2.Request.ID},
	} {
		replay, err := db2.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: tc.caller, IdempotencyKey: tc.key, Operation: "deploy-j", TargetKey: "svc-j",
			JoinKey: "join-crash", Class: contract.ClassDeploy, Resources: []string{"host:j.example.test"}, Now: tcT0,
		})
		if err != nil || !replay.Reused || replay.Request.ID != tc.wantID {
			t.Fatalf("replay %s = (%+v, %v), want reused %s", tc.caller, replay, err, tc.wantID)
		}
	}
}

func TestPreClaimQueueFailoverSQLite(t *testing.T) {
	runPreClaimQueueFailoverSuite(t, func(t *testing.T) (func(t *testing.T) *store.Store, *wal.Log) {
		t.Helper()
		dir := t.TempDir()
		w := openWAL(t, dir, true)
		counter := 0
		openDB := func(t *testing.T) *store.Store {
			t.Helper()
			counter++
			p := filepath.Join(dir, "pc-"+strconv.Itoa(counter)+".sqlite")
			s, err := store.OpenSQLite(tcCtx, p, w)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		}
		return openDB, w
	})
}

func TestPreClaimQueueFailoverPostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	reset := func(t *testing.T) {
		t.Helper()
		execDB(t, "pgx", dsn, "DROP TABLE IF EXISTS reservations,request_callers,failed_deploys,requests,schema_migrations")
	}
	t.Cleanup(func() { reset(t) })
	runPreClaimQueueFailoverSuite(t, func(t *testing.T) (func(t *testing.T) *store.Store, *wal.Log) {
		t.Helper()
		reset(t)
		w := openWAL(t, t.TempDir(), true)
		var prev *store.Store
		openDB := func(t *testing.T) *store.Store {
			t.Helper()
			if prev != nil {
				if err := prev.Close(); err != nil {
					t.Fatal(err)
				}
				reset(t)
			}
			s, err := store.OpenPostgres(tcCtx, dsn, w)
			if err != nil {
				t.Fatal(err)
			}
			prev = s
			t.Cleanup(func() {
				if prev == s {
					_ = s.Close()
				}
			})
			return s
		}
		return openDB, w
	})
}

func runPreClaimQueueFailoverSuite(t *testing.T, newEnv func(*testing.T) (func(*testing.T) *store.Store, *wal.Log)) {
	t.Run("empty_standby_preserves_queue_fifo_not_before_callers_and_terminals", func(t *testing.T) {
		openDB, w := newEnv(t)
		db1 := openDB(t)
		nb := tcT0.Add(10 * time.Minute)

		// Enqueue FIFO pair (delayed first, ready second) to verify created_seq order and NotBefore.
		delayed, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-d1", IdempotencyKey: "k-d1", Operation: "deploy", TargetKey: "svc-d1",
			Class: contract.ClassDeploy, Resources: []string{"host:d1"}, NotBefore: nb, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		ready, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-r1", IdempotencyKey: "k-r1", Operation: "deploy", TargetKey: "svc-r1",
			Class: contract.ClassDeploy, Resources: []string{"host:r1"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}

		// waiting_approval stays waiting_approval; approved becomes queued.
		waitStay, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-w1", IdempotencyKey: "k-w1", Operation: "deploy", TargetKey: "svc-w1",
			Class: contract.ClassDeploy, Resources: []string{"host:w1"}, NeedsApproval: true, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		waitApproved, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-w2", IdempotencyKey: "k-w2", Operation: "deploy", TargetKey: "svc-w2",
			Class: contract.ClassDeploy, Resources: []string{"host:w2"}, NeedsApproval: true, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db1.Approve(tcCtx, waitApproved.Request.ID, tcT0); err != nil {
			t.Fatal(err)
		}

		// Join + partial cancel stays queued with c1 canceled and c2 active.
		partCan, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-p1", IdempotencyKey: "k-p1", Operation: "deploy", TargetKey: "svc-p",
			JoinKey: "join-p", Class: contract.ClassDeploy, Resources: []string{"host:p"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if j, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-p2", IdempotencyKey: "k-p2", Operation: "deploy", TargetKey: "svc-p",
			JoinKey: "join-p", Class: contract.ClassDeploy, Resources: []string{"host:p"}, Now: tcT0,
		}); err != nil || !j.Joined || j.Request.ID != partCan.Request.ID {
			t.Fatalf("join partCan = (%+v, %v)", j, err)
		}
		if cr, err := db1.CancelCaller(tcCtx, partCan.Request.ID, "c-p1", "k-p1", tcT0); err != nil || cr.RequestCanceled {
			t.Fatalf("partial cancel = (%+v, %v)", cr, err)
		}

		// Join + partial + final cancel -> canceled tombstone (never executed on db2).
		fullCan, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-f1", IdempotencyKey: "k-f1", Operation: "deploy", TargetKey: "svc-f",
			JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if j, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-f2", IdempotencyKey: "k-f2", Operation: "deploy", TargetKey: "svc-f",
			JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f"}, Now: tcT0,
		}); err != nil || !j.Joined || j.Request.ID != fullCan.Request.ID {
			t.Fatalf("join fullCan = (%+v, %v)", j, err)
		}
		if _, err := db1.CancelCaller(tcCtx, fullCan.Request.ID, "c-f1", "k-f1", tcT0); err != nil {
			t.Fatal(err)
		}
		if cr, err := db1.CancelCaller(tcCtx, fullCan.Request.ID, "c-f2", "k-f2", tcT0); err != nil || !cr.RequestCanceled {
			t.Fatalf("final cancel = (%+v, %v)", cr, err)
		}

		// Supersede, Refuse, Expire pre-claim terminals.
		supReq, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-sup", IdempotencyKey: "k-sup", Operation: "deploy", TargetKey: "svc-sup",
			Class: contract.ClassDeploy, Resources: []string{"host:sup"}, NotBefore: nb, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db1.Supersede(tcCtx, supReq.Request.ID, ready.Request.ID, "replaced", tcT0); err != nil {
			t.Fatal(err)
		}
		refReq, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-ref", IdempotencyKey: "k-ref", Operation: "deploy", TargetKey: "svc-ref",
			Class: contract.ClassDeploy, Resources: []string{"host:ref"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db1.Refuse(tcCtx, refReq.Request.ID, "denied", tcT0); err != nil {
			t.Fatal(err)
		}
		expReq, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-exp", IdempotencyKey: "k-exp", Operation: "deploy", TargetKey: "svc-exp",
			Class: contract.ClassDeploy, Resources: []string{"host:exp"}, NeedsApproval: true, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db1.Expire(tcCtx, expReq.Request.ID, "timed out", tcT0); err != nil {
			t.Fatal(err)
		}

		// Enqueue + lone EventClaim (no EventReserve) restores as queued on empty db2.
		loneReq, err := db1.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "c-lone", IdempotencyKey: "k-lone", Operation: "deploy", TargetKey: "svc-lone",
			Class: contract.ClassDeploy, Resources: []string{"host:lone"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Append(tcCtx, wal.Event{Time: tcT0, Kind: wal.EventClaim, RequestID: loneReq.Request.ID}); err != nil {
			t.Fatal(err)
		}

		// Legacy metadata-only lone EventClaim (no EventEnqueue/EventReserve) must be
		// skipped on empty db2 instead of inserting a queued row with empty resources.
		if _, err := w.Append(tcCtx, wal.Event{
			Time: tcT0, Kind: wal.EventClaim, RequestID: "req-legacy-meta-only",
			RequestMeta: &wal.RequestMetadata{
				CallerID: "c-leg", IdempotencyKey: "k-leg", Class: contract.ClassDeploy,
				Operation: "deploy", TargetKey: "svc-leg",
				Callers: []wal.CallerRecord{{CallerID: "c-leg", IdempotencyKey: "k-leg"}},
			},
		}); err != nil {
			t.Fatal(err)
		}

		// Fail over to empty db2 sharing the same WAL.
		db2 := openDB(t)
		if _, err := db2.Reconcile(tcCtx, nil, tcT0); err != nil {
			t.Fatalf("db2.Reconcile: %v", err)
		}
		if _, err := db2.Get(tcCtx, "req-legacy-meta-only"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected legacy metadata-only lone claim skipped, got err=%v", err)
		}
		if again, err := db2.Reconcile(tcCtx, nil, tcT0); err != nil || again == nil || len(again) != 0 {
			t.Fatalf("second db2.Reconcile = (%#v, %v), want empty non-nil", again, err)
		}

		// FIFO queue order matches db1 enqueue order.
		q, err := db2.ListQueue(tcCtx)
		if err != nil {
			t.Fatal(err)
		}
		gotQ := make([]string, len(q))
		for i, r := range q {
			gotQ[i] = r.ID
		}
		wantQ := []string{delayed.Request.ID, ready.Request.ID, waitStay.Request.ID, waitApproved.Request.ID, partCan.Request.ID, loneReq.Request.ID}
		if !slices.Equal(gotQ, wantQ) {
			t.Fatalf("db2 ListQueue = %v, want %v", gotQ, wantQ)
		}

		// Pre-claim terminals preserved with resources, reason, superseded_by, not_before.
		if r, err := db2.Get(tcCtx, supReq.Request.ID); err != nil || r.State != contract.StateSuperseded ||
			r.SupersededBy != ready.Request.ID || r.Reason != "replaced" || !r.NotBefore.Equal(nb) ||
			!slices.Equal(r.Resources, []string{"host:sup"}) {
			t.Fatalf("db2 supReq = (%+v, %v)", r, err)
		}
		if r, err := db2.Get(tcCtx, refReq.Request.ID); err != nil || r.State != contract.StateRefused || r.Outcome != tcRf || r.Reason != "denied" {
			t.Fatalf("db2 refReq = (%+v, %v)", r, err)
		}
		if r, err := db2.Get(tcCtx, expReq.Request.ID); err != nil || r.State != contract.StateExpired || r.Outcome != tcCa || r.Reason != "timed out" {
			t.Fatalf("db2 expReq = (%+v, %v)", r, err)
		}
		if r, err := db2.Get(tcCtx, fullCan.Request.ID); err != nil || r.State != contract.StateCanceled || r.Outcome != tcCa ||
			!slices.Equal(r.Resources, []string{"host:f"}) {
			t.Fatalf("db2 fullCan = (%+v, %v)", r, err)
		}
		for _, pair := range [][2]string{{"c-f1", "k-f1"}, {"c-f2", "k-f2"}} {
			replay, err := db2.Enqueue(tcCtx, store.EnqueueInput{
				CallerID: pair[0], IdempotencyKey: pair[1], Operation: "deploy", TargetKey: "svc-f",
				JoinKey: "join-f", Class: contract.ClassDeploy, Resources: []string{"host:f"}, Now: tcT0,
			})
			if err != nil || !replay.Reused || replay.Request.ID != fullCan.Request.ID || replay.Request.State != contract.StateCanceled {
				t.Fatalf("replay %v = (%+v, %v)", pair, replay, err)
			}
		}

		// Canceling the remaining active caller on partCan cancels it on db2.
		if cr, err := db2.CancelCaller(tcCtx, partCan.Request.ID, "c-p2", "k-p2", tcT0); err != nil || !cr.RequestCanceled {
			t.Fatalf("db2 cancel c-p2 = (%+v, %v)", cr, err)
		}

		// ClaimNext skips delayed (NotBefore), waiting_approval, and canceled requests.
		var claimed []string
		for range 3 {
			c, err := db2.ClaimNext(tcCtx, tcT0)
			if err != nil || !c.Claimed {
				t.Fatalf("db2 ClaimNext = (%+v, %v)", c, err)
			}
			claimed = append(claimed, c.Request.ID)
		}
		wantClaimed := []string{ready.Request.ID, waitApproved.Request.ID, loneReq.Request.ID}
		if !slices.Equal(claimed, wantClaimed) {
			t.Fatalf("db2 claimed = %v, want %v", claimed, wantClaimed)
		}
		if c, err := db2.ClaimNext(tcCtx, tcT0); err != nil || c.Claimed {
			t.Fatalf("expected no more claimable requests at t0, got (%+v, %v)", c, err)
		}
		if c, err := db2.ClaimNext(tcCtx, nb); err != nil || !c.Claimed || c.Request.ID != delayed.Request.ID {
			t.Fatalf("expected delayed claimable at nb, got (%+v, %v)", c, err)
		}
	})

	t.Run("lagging_standby_syncs_final_cancel_approve_join_and_partial_cancel", func(t *testing.T) {
		openDB, w := newEnv(t)
		db := openDB(t)

		// Case 1: DB has queued(c1); WAL adds join(c2) + cancel(c1) + final cancel(c2).
		rCan, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "l-c1", IdempotencyKey: "l-k1", Operation: "deploy", TargetKey: "svc-lc",
			JoinKey: "join-lc", Class: contract.ClassDeploy, Resources: []string{"host:lc"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Case 2: DB has waiting_approval; WAL adds approve.
		rApp, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "l-a1", IdempotencyKey: "l-ak1", Operation: "deploy", TargetKey: "svc-la",
			Class: contract.ClassDeploy, Resources: []string{"host:la"}, NeedsApproval: true, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Case 3: DB has queued(c1); WAL adds join(c2) so canceling c1 must NOT cancel the request.
		rJoin, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "l-j1", IdempotencyKey: "l-jk1", Operation: "deploy", TargetKey: "svc-lj",
			JoinKey: "join-lj", Class: contract.ClassDeploy, Resources: []string{"host:lj"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Case 4: DB has queued(c1, c2); WAL adds partial cancel(c1) so canceling c2 cancels the request.
		rPart, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "l-p1", IdempotencyKey: "l-pk1", Operation: "deploy", TargetKey: "svc-lp",
			JoinKey: "join-lp", Class: contract.ClassDeploy, Resources: []string{"host:lp"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "l-p2", IdempotencyKey: "l-pk2", Operation: "deploy", TargetKey: "svc-lp",
			JoinKey: "join-lp", Class: contract.ClassDeploy, Resources: []string{"host:lp"}, Now: tcT0,
		}); err != nil {
			t.Fatal(err)
		}

		// Inject WAL-ahead events simulating a lagging standby DB snapshot.
		for _, ev := range []wal.Event{
			{Time: tcT0, Kind: wal.EventJoin, RequestID: rCan.Request.ID, Caller: &wal.CallerRecord{CallerID: "l-c2", IdempotencyKey: "l-k2"}},
			{Time: tcT0, Kind: wal.EventCancelCaller, RequestID: rCan.Request.ID, Caller: &wal.CallerRecord{CallerID: "l-c1", IdempotencyKey: "l-k1"}},
			{Time: tcT0, Kind: wal.EventCancelCaller, RequestID: rCan.Request.ID, Caller: &wal.CallerRecord{CallerID: "l-c2", IdempotencyKey: "l-k2"}, State: contract.StateCanceled, Outcome: contract.OutcomeCanceled},
			{Time: tcT0, Kind: wal.EventApprove, RequestID: rApp.Request.ID},
			{Time: tcT0, Kind: wal.EventJoin, RequestID: rJoin.Request.ID, Caller: &wal.CallerRecord{CallerID: "l-j2", IdempotencyKey: "l-jk2"}},
			{Time: tcT0, Kind: wal.EventCancelCaller, RequestID: rPart.Request.ID, Caller: &wal.CallerRecord{CallerID: "l-p1", IdempotencyKey: "l-pk1"}},
		} {
			if _, err := w.Append(tcCtx, ev); err != nil {
				t.Fatal(err)
			}
		}

		// Unreconciled WAL-ahead mutations fail closed.
		if _, err := db.ClaimNext(tcCtx, tcT0); !errors.Is(err, tcRec) {
			t.Fatalf("ClaimNext before reconcile err = %v, want ErrReconcileRequired", err)
		}
		if _, err := db.CancelCaller(tcCtx, rJoin.Request.ID, "l-j1", "l-jk1", tcT0); !errors.Is(err, tcRec) {
			t.Fatalf("CancelCaller(rJoin) before reconcile err = %v, want ErrReconcileRequired", err)
		}
		if _, err := db.Approve(tcCtx, rApp.Request.ID, tcT0); !errors.Is(err, tcRec) {
			t.Fatalf("Approve(rApp) before reconcile err = %v, want ErrReconcileRequired", err)
		}

		if _, err := db.Reconcile(tcCtx, nil, tcT0); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if again, err := db.Reconcile(tcCtx, nil, tcT0); err != nil || again == nil || len(again) != 0 {
			t.Fatalf("second Reconcile = (%#v, %v), want empty non-nil", again, err)
		}

		if r, err := db.Get(tcCtx, rCan.Request.ID); err != nil || r.State != contract.StateCanceled {
			t.Fatalf("rCan = (%+v, %v), want canceled", r, err)
		}
		if r, err := db.Get(tcCtx, rApp.Request.ID); err != nil || r.State != contract.StateQueued {
			t.Fatalf("rApp = (%+v, %v), want queued", r, err)
		}
		// Canceling l-j1 must leave rJoin queued because l-j2 was restored from WAL.
		if cr, err := db.CancelCaller(tcCtx, rJoin.Request.ID, "l-j1", "l-jk1", tcT0); err != nil || cr.RequestCanceled {
			t.Fatalf("CancelCaller(l-j1) = (%+v, %v), want partial cancel", cr, err)
		}
		// Canceling l-p2 must cancel rPart because l-p1 was marked canceled from WAL.
		if cr, err := db.CancelCaller(tcCtx, rPart.Request.ID, "l-p2", "l-pk2", tcT0); err != nil || !cr.RequestCanceled {
			t.Fatalf("CancelCaller(l-p2) = (%+v, %v), want full cancel", cr, err)
		}
		// ClaimNext claims rApp and rJoin, never rCan or rPart.
		var got []string
		for range 2 {
			c, err := db.ClaimNext(tcCtx, tcT0)
			if err != nil || !c.Claimed {
				t.Fatalf("ClaimNext = (%+v, %v)", c, err)
			}
			got = append(got, c.Request.ID)
		}
		if !slices.Equal(got, []string{rApp.Request.ID, rJoin.Request.ID}) {
			t.Fatalf("claimed = %v, want [%s %s]", got, rApp.Request.ID, rJoin.Request.ID)
		}
	})

	t.Run("closed_wal_rejects_pre_claim_mutations", func(t *testing.T) {
		openDB, w := newEnv(t)
		db := openDB(t)
		rJoin, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "cw-1", IdempotencyKey: "ck-1", Operation: "deploy", TargetKey: "svc-cw",
			JoinKey: "join-cw", Class: contract.ClassDeploy, Resources: []string{"host:cw"}, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		rWait, err := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "cw-w", IdempotencyKey: "ck-w", Operation: "deploy", TargetKey: "svc-cw-w",
			Class: contract.ClassDeploy, Resources: []string{"host:cw-w"}, NeedsApproval: true, Now: tcT0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		_, eEnq := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "cw-new", IdempotencyKey: "ck-new", Operation: "deploy", TargetKey: "svc-new",
			Class: contract.ClassDeploy, Resources: []string{"host:new"}, Now: tcT0,
		})
		_, eJoin := db.Enqueue(tcCtx, store.EnqueueInput{
			CallerID: "cw-2", IdempotencyKey: "ck-2", Operation: "deploy", TargetKey: "svc-cw",
			JoinKey: "join-cw", Class: contract.ClassDeploy, Resources: []string{"host:cw"}, Now: tcT0,
		})
		_, eApp := db.Approve(tcCtx, rWait.Request.ID, tcT0)
		_, eCan := db.CancelCaller(tcCtx, rJoin.Request.ID, "cw-1", "ck-1", tcT0)
		_, eSup := db.Supersede(tcCtx, rJoin.Request.ID, rWait.Request.ID, "dup", tcT0)
		_, eRef := db.Refuse(tcCtx, rJoin.Request.ID, "no", tcT0)
		_, eExp := db.Expire(tcCtx, rWait.Request.ID, "old", tcT0)
		for _, err := range []error{eEnq, eJoin, eApp, eCan, eSup, eRef, eExp} {
			if !errors.Is(err, wal.ErrClosed) {
				t.Fatalf("expected wal.ErrClosed, got %v", err)
			}
		}
		if g, err := db.Get(tcCtx, rJoin.Request.ID); err != nil || g.State != contract.StateQueued {
			t.Fatalf("rJoin mutated: (%+v, %v)", g, err)
		}
		if g, err := db.Get(tcCtx, rWait.Request.ID); err != nil || g.State != contract.StateWaitingApproval {
			t.Fatalf("rWait mutated: (%+v, %v)", g, err)
		}
	})

	t.Run("replay_allowed_after_uncertain_resolved_terminal", func(t *testing.T) {
		openDB, _ := newEnv(t)
		db := openDB(t)

		in1 := store.EnqueueInput{
			CallerID: "ur-1", IdempotencyKey: "uk-1", Operation: "deploy", TargetKey: "svc-ur1",
			Class: contract.ClassDeploy, Resources: []string{"host:ur1"}, Now: tcT0,
		}
		in2 := store.EnqueueInput{
			CallerID: "ur-2", IdempotencyKey: "uk-2", Operation: "deploy", TargetKey: "svc-ur2",
			Class: contract.ClassDeploy, Resources: []string{"host:ur2"}, Now: tcT0,
		}
		r1, err := db.Enqueue(tcCtx, in1)
		if err != nil {
			t.Fatal(err)
		}
		r2, err := db.Enqueue(tcCtx, in2)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if c, err := db.ClaimNext(tcCtx, tcT0); err != nil || !c.Claimed {
				t.Fatalf("ClaimNext = (%+v, %v)", c, err)
			}
		}
		for _, id := range []string{r1.Request.ID, r2.Request.ID} {
			if _, err := db.MarkUncertain(tcCtx, id, "lost scope", tcT0); err != nil {
				t.Fatal(err)
			}
		}
		for _, tc := range []struct {
			in     store.EnqueueInput
			wantID string
		}{
			{in1, r1.Request.ID},
			{in2, r2.Request.ID},
		} {
			replay, err := db.Enqueue(tcCtx, tc.in)
			if err != nil || !replay.Reused || replay.Request.ID != tc.wantID || replay.Request.State != contract.StateUncertain {
				t.Fatalf("uncertain replay %s = (%+v, %v), want reused uncertain", tc.wantID, replay, err)
			}
		}

		if _, err := db.Complete(tcCtx, store.CompleteInput{
			RequestID: r1.Request.ID, State: tcSFl, Outcome: tcOK, ViaReconcile: true, Reason: "observed failed", Now: tcT0,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Override(tcCtx, r2.Request.ID, "cleared", tcCa, tcT0); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			in     store.EnqueueInput
			wantID string
		}{
			{in1, r1.Request.ID},
			{in2, r2.Request.ID},
		} {
			replay, err := db.Enqueue(tcCtx, tc.in)
			if err != nil || !replay.Reused || replay.Request.ID != tc.wantID || replay.Request.State != tcSFl {
				t.Fatalf("terminal replay %s = (%+v, %v), want reused failed", tc.wantID, replay, err)
			}
		}
	})
}

package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

var (
	tcCtx  = context.Background()
	tcT0   = time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	tcRec  = store.ErrReconcileRequired
	tcInv  = contract.ErrInvalidTransition
	tcReq  = store.ErrInvalidRequest
	tcOK   = contract.OutcomeOK
	tcCa   = contract.OutcomeCanceled
	tcRf   = contract.OutcomeRefused
	tcUn   = contract.OutcomeUncertain
	tcSOK  = contract.StateSucceeded
	tcSPt  = contract.StatePartial
	tcSFl  = contract.StateFailed
	tcSUn  = contract.StateUncertain
	tcDep  = contract.ClassDeploy
	tcChk  = contract.ClassCheck
	tcConv = contract.ClassConverge
	tcOp   = contract.ClassOperator
)

type claimH struct {
	*testing.T
	s    *store.Store
	w    *wal.Log
	exec func(string, ...any)
}

func execDB(t *testing.T, drv, dsn, q string, a ...any) {
	t.Helper()
	db, err := sql.Open(drv, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(tcCtx, q, a...); err != nil {
		t.Fatal(err)
	}
}

func openWAL(t *testing.T, dir string, on bool) *wal.Log {
	t.Helper()
	if !on {
		return nil
	}
	w, err := wal.Open(filepath.Join(dir, "g.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func ci(id string, st contract.RequestState, o contract.Outcome, p ...string) store.CompleteInput {
	return store.CompleteInput{RequestID: id, State: st, Outcome: o, UnresolvedPlans: p, Now: tcT0}
}

func (h claimH) enq(k string, c contract.RequestClass, nb time.Time, ap bool, r ...string) string {
	h.Helper()
	x, err := h.s.Enqueue(tcCtx, store.EnqueueInput{CallerID: "c-" + k, IdempotencyKey: "k-" + k, Operation: string(c), TargetKey: "t-" + k, Class: c, Resources: r, NotBefore: nb, NeedsApproval: ap, Now: tcT0})
	if err != nil {
		h.Fatal(err)
	}
	return x.Request.ID
}
func (h claimH) q(k string, c contract.RequestClass, r ...string) string {
	h.Helper()
	return h.enq(k, c, time.Time{}, false, r...)
}
func (h claimH) claim() string {
	h.Helper()
	r, err := h.s.ClaimNext(tcCtx, tcT0)
	if err != nil || !r.Claimed {
		h.Fatalf("claim: %+v %v", r, err)
	}
	return r.Request.ID
}
func (h claimH) wc(want string) {
	h.Helper()
	if g := h.claim(); g != want {
		h.Fatalf("claimed %s want %s", g, want)
	}
}
func (h claimH) done(id string) {
	h.Helper()
	if _, err := h.s.Complete(tcCtx, ci(id, tcSOK, tcOK)); err != nil {
		h.Fatal(err)
	}
}
func (h claimH) ev(k wal.EventKind, id string, st contract.RequestState, o contract.Outcome, r ...string) {
	h.Helper()
	rsn := ""
	if k == wal.EventOverride {
		rsn = "op"
	}
	if _, err := h.w.Append(tcCtx, wal.Event{Time: tcT0, Kind: k, RequestID: id, State: st, Outcome: o, Reason: rsn, Resources: r}); err != nil {
		h.Fatal(err)
	}
}
func (h claimH) evC(id string) { h.Helper(); h.ev(wal.EventClaim, id, "", "") }
func (h claimH) is(err error, ws ...error) {
	h.Helper()
	for _, w := range ws {
		if !errors.Is(err, w) {
			h.Fatalf("got %v want %v", err, w)
		}
	}
}
func (h claimH) all(ws []error, es ...error) {
	h.Helper()
	for _, e := range es {
		h.is(e, ws...)
	}
}
func (h claimH) stIs(r store.Request, err error, st contract.RequestState) store.Request {
	h.Helper()
	if err != nil || r.State != st {
		h.Fatalf("got %+v %v want %s", r, err, st)
	}
	return r
}
func (h claimH) ops(id string, w error) {
	h.Helper()
	_, e1 := h.s.ClaimNext(tcCtx, tcT0)
	_, e2 := h.s.MarkStarted(tcCtx, id, tcT0)
	_, e3 := h.s.MarkUncertain(tcCtx, id, "x", tcT0)
	_, e4 := h.s.Complete(tcCtx, ci(id, tcSFl, tcCa))
	_, e5 := h.s.Override(tcCtx, id, "x", tcCa, tcT0)
	h.all([]error{w}, e1, e2, e3, e4, e5)
}
func (h claimH) resIs(want ...string) {
	h.Helper()
	got, err := h.s.ListReservations(tcCtx)
	if err != nil || got == nil {
		h.Fatalf("res: %#v %v", got, err)
	}
	ns := make([]string, len(got))
	for i, x := range got {
		ns[i] = x.Resource
	}
	if len(want) != len(ns) || !slices.Equal(ns, want) {
		h.Fatalf("res: %v != %v", ns, want)
	}
}

func TestClaimSQLite(t *testing.T) {
	runClaimSuite(t, func(t *testing.T, with bool) claimH {
		t.Helper()
		d := t.TempDir()
		w, p := openWAL(t, d, with), filepath.Join(d, "q.db")
		s, err := store.OpenSQLite(tcCtx, p, w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return claimH{t, s, w, func(q string, a ...any) { execDB(t, "sqlite", p, q, a...) }}
	})
}

func TestClaimPostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	reset := func(t *testing.T) {
		execDB(t, "pgx", dsn, "DROP TABLE IF EXISTS reservations,request_callers,failed_deploys,requests,schema_migrations")
	}
	t.Cleanup(func() { reset(t) })
	runClaimSuite(t, func(t *testing.T, with bool) claimH {
		t.Helper()
		reset(t)
		w := openWAL(t, t.TempDir(), with)
		s, err := store.OpenPostgres(tcCtx, dsn, w)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return claimH{t, s, w, func(q string, a ...any) { execDB(t, "pgx", dsn, q, a...) }}
	})
}

func runClaimSuite(t *testing.T, newH func(*testing.T, bool) claimH) {
	t.Run("wal_required", func(t *testing.T) {
		h := newH(t, false)
		h.ops(h.q("nw", tcChk, "r:a"), store.ErrWALRequired)
	})
	t.Run("claim_order_not_before_deploy_block_and_atomicity", func(t *testing.T) {
		h := newH(t, true)
		h.resIs()
		if x, err := h.s.ClaimNext(tcCtx, tcT0); err != nil || x.Claimed || x.Contention != nil || h.w.LastSeq() != 0 {
			h.Fatalf("idle: %+v %v", x, err)
		}
		venv, _ := contract.ControllerVenvResource("node-01.example.test")
		fut := h.enq("f", tcDep, tcT0.Add(time.Minute), false, "r:s")
		cs := h.q("cs", tcChk, "r:s")
		h.wc(cs)
		h.done(cs)
		_, _ = h.s.Supersede(tcCtx, fut, "r2", "d", tcT0)
		cv, dp, op := h.q("cv", tcConv, "r:a", venv), h.q("dp", tcDep, "r:a", "r:b"), h.q("op", tcOp, "r:o")
		cvk, cb, cc := h.q("ckv", tcChk, venv), h.q("cb", tcChk, "r:b"), h.q("cc", tcChk, "r:c")
		h.wc(op)
		h.done(op)
		h.wc(dp)
		h.done(dp)
		h.wc(cv)
		wd := h.q("wd", tcDep, "r:a", "r:b")
		h.wc(cc)
		h.resIs(venv, "r:a", "r:c")
		seq := h.w.LastSeq()
		b, err := h.s.ClaimNext(tcCtx, tcT0)
		if err != nil || b.Claimed || b.Contention == nil || b.Contention.Code != contract.ContentionBusyRetryable ||
			b.Contention.RequestID != wd || !slices.Equal(b.Contention.ConflictingResources, []string{"r:a"}) ||
			!slices.Equal(b.Contention.HolderRequestIDs, []string{cv}) || h.w.LastSeq() != seq {
			h.Fatalf("busy: %+v %v", b, err)
		}
		h.done(cv)
		h.wc(wd)
		h.wc(cvk)
		if b2, err := h.s.ClaimNext(tcCtx, tcT0); err != nil || b2.Claimed || b2.Contention == nil || b2.Contention.RequestID != cb {
			h.Fatalf("cb: %+v %v", b2, err)
		}
	})
	t.Run("claim_next_wal_ahead_guards_and_lone_claim_heal", func(t *testing.T) {
		t.Run("lone_claim_heal", func(t *testing.T) {
			h := newH(t, true)
			id := h.q("h", tcDep, "r:h")
			h.evC(id)
			h.wc(id)
			c, r := 0, 0
			for _, x := range h.w.Events() {
				if x.Kind == wal.EventClaim {
					c++
				} else if x.Kind == wal.EventReserve {
					r++
				}
			}
			if c != 1 || r != 1 {
				h.Fatalf("c=%d r=%d", c, r)
			}
		})
		for _, tc := range []struct {
			n  string
			fn func(claimH) string
		}{
			{"queued_reserve", func(h claimH) string {
				id := h.q("1", tcDep, "r:1")
				h.q("2", tcChk, "r:2")
				h.evC(id)
				h.ev(wal.EventReserve, id, "", "", "r:1")
				return id
			}},
			{"queued_start", func(h claimH) string {
				id := h.q("1", tcDep, "r:1")
				h.evC(id)
				h.ev(wal.EventStart, id, "", "")
				return id
			}},
			{"running_terminal", func(h claimH) string {
				id := h.q("1", tcDep, "r:1")
				h.claim()
				h.ev(wal.EventTerminal, id, tcSOK, tcOK)
				return id
			}},
			{"running_uncertain", func(h claimH) string {
				id := h.q("1", tcDep, "r:1")
				h.claim()
				h.ev(wal.EventUncertain, id, tcSUn, tcUn, "r:1")
				return id
			}},
		} {
			t.Run(tc.n, func(t *testing.T) {
				h := newH(t, true)
				id := tc.fn(h)
				b, _ := h.s.Get(tcCtx, id)
				rb, _ := h.s.ListReservations(tcCtx)
				seq := h.w.LastSeq()
				_, err := h.s.ClaimNext(tcCtx, tcT0)
				h.is(err, tcRec, tcInv)
				a, _ := h.s.Get(tcCtx, id)
				ra, _ := h.s.ListReservations(tcCtx)
				if h.w.LastSeq() != seq || a.State != b.State || len(ra) != len(rb) {
					h.Fatal("mutated")
				}
			})
		}
	})
	t.Run("wal_closed_leaves_db_untouched", func(t *testing.T) {
		h := newH(t, true)
		idR := h.q("r", tcDep, "r:r")
		h.claim()
		idQ := h.q("q", tcChk, "r:q")
		if err := h.w.Close(); err != nil {
			h.Fatal(err)
		}
		h.ops(idR, wal.ErrClosed)
		r1, _ := h.s.Get(tcCtx, idR)
		r2, _ := h.s.Get(tcCtx, idQ)
		if r1.State != contract.StateRunning || r2.State != contract.StateQueued {
			h.Fatal("mutated")
		}
		h.resIs("r:r")
	})
	t.Run("lifecycle_transitions_and_overrides", func(t *testing.T) {
		h := newH(t, true)
		id := h.q("1", tcDep, "r:1")
		_, err := h.s.MarkStarted(tcCtx, id, tcT0)
		h.is(err, tcInv)
		h.claim()
		if _, err := h.s.MarkStarted(tcCtx, id, tcT0); err != nil {
			h.Fatal(err)
		}
		if seq := h.w.LastSeq(); func() bool { _, er := h.s.MarkStarted(tcCtx, id, tcT0); return er != nil || h.w.LastSeq() != seq }() {
			h.Fatal("idempotent")
		}
		u, err := h.s.MarkUncertain(tcCtx, id, "to", tcT0)
		h.stIs(u, err, tcSUn)
		h.resIs("r:1")
		_, err = h.s.Complete(tcCtx, ci(id, tcSPt, tcOK, "p1"))
		h.is(err, tcInv)
		pIn := ci(id, tcSPt, tcOK, "p2", "p1", "p1")
		pIn.ViaReconcile = true
		p, err := h.s.Complete(tcCtx, pIn)
		if !slices.Equal(h.stIs(p, err, tcSPt).UnresolvedPlans, []string{"p1", "p2"}) {
			h.Fatal(p.UnresolvedPlans)
		}
		h.resIs()
		idB := h.q("b", tcDep, "r:b")
		h.claim()
		for _, in := range []store.CompleteInput{
			ci(idB, tcSOK, tcCa), ci(idB, tcSOK, tcOK, "p"), ci(idB, tcSPt, tcOK),
			ci(idB, tcSPt, tcRf, "p"), ci(idB, tcSFl, tcUn), ci(idB, tcSFl, tcOK, " "),
		} {
			_, err := h.s.Complete(tcCtx, in)
			h.is(err, tcReq)
		}
		_, e1 := h.s.Override(tcCtx, idB, "x", tcOK, tcT0)
		_, e2 := h.s.Override(tcCtx, idB, " ", tcCa, tcT0)
		h.all([]error{tcReq}, e1, e2)
		h.exec(fmt.Sprintf("UPDATE requests SET unresolved_plans_json='[\"p-a\",\"p-b\"]' WHERE id='%s'", idB))
		ov, err := h.s.Override(tcCtx, idB, "op", tcCa, tcT0)
		last, want := h.w.Events()[len(h.w.Events())-1], []string{"p-a", "p-b"}
		if h.stIs(ov, err, tcSFl).Outcome != tcCa || !slices.Equal(ov.UnresolvedPlans, want) || last.Kind != wal.EventOverride || !slices.Equal(last.UnresolvedPlans, want) {
			h.Fatalf("ov: %+v %+v", ov, last)
		}
		idU := h.q("u", tcDep, "r:u")
		h.claim()
		_, _ = h.s.MarkUncertain(tcCtx, idU, "x", tcT0)
		u, err = h.s.Override(tcCtx, idU, "op", tcRf, tcT0)
		if h.stIs(u, err, tcSFl).Outcome != tcRf {
			h.Fatal(u.Outcome)
		}
		s1, r1, x1 := h.q("s", tcChk, "r:s"), h.q("r", tcChk, "r:r"), h.enq("e", tcChk, time.Time{}, true, "r:e")
		_, selfErr := h.s.Supersede(tcCtx, s1, s1, "self", tcT0)
		h.is(selfErr, tcReq)
		a, er := h.s.Supersede(tcCtx, s1, "rn", "d", tcT0)
		h.stIs(a, er, contract.StateSuperseded)
		a, er = h.s.Refuse(tcCtx, r1, "p", tcT0)
		h.stIs(a, er, contract.StateRefused)
		a, er = h.s.Expire(tcCtx, x1, "t", tcT0)
		h.stIs(a, er, contract.StateExpired)
		pId := h.q("p", tcDep, "r:p")
		h.claim()
		_, e1 = h.s.Supersede(tcCtx, pId, "x", "n", tcT0)
		_, e2 = h.s.Refuse(tcCtx, pId, "n", tcT0)
		_, e3 := h.s.Expire(tcCtx, pId, "n", tcT0)
		h.all([]error{tcInv}, e1, e2, e3)
		if _, err := h.s.Complete(tcCtx, ci(pId, tcSFl, tcRf, "pf")); err != nil {
			h.Fatal(err)
		}
	})
	t.Run("wal_ahead_blocks_pre_claim_and_duplicate_lifecycle", func(t *testing.T) {
		h := newH(t, true)
		var qid string
		for _, k := range []string{"1", "2"} {
			r, err := h.s.Enqueue(tcCtx, store.EnqueueInput{CallerID: "c" + k, IdempotencyKey: "k" + k, Operation: "deploy", TargetKey: "tq", JoinKey: "jq", Class: tcDep, Resources: []string{"r:q"}, Now: tcT0})
			if err != nil {
				h.Fatal(err)
			}
			qid = r.Request.ID
		}
		h.evC(qid)
		h.ev(wal.EventReserve, qid, "", "", "r:q")
		idW := h.enq("w", tcChk, time.Time{}, true, "r:w")
		h.evC(idW)
		_, p1 := h.s.Supersede(tcCtx, qid, "r2", "d", tcT0)
		_, p2 := h.s.Refuse(tcCtx, qid, "n", tcT0)
		_, p3 := h.s.CancelCaller(tcCtx, qid, "c1", "k1", tcT0)
		_, p4 := h.s.Expire(tcCtx, idW, "t", tcT0)
		_, p5 := h.s.CancelCaller(tcCtx, idW, "c-w", "k-w", tcT0)
		h.all([]error{tcRec, tcInv}, p1, p2, p3, p4, p5)

		h2 := newH(t, true)
		idT, idO, idU := h2.q("t", tcDep, "r:t"), h2.q("o", tcDep, "r:o"), h2.q("u", tcDep, "r:u")
		h2.claim()
		h2.claim()
		h2.claim()
		h2.ev(wal.EventTerminal, idT, tcSOK, tcOK)
		h2.ev(wal.EventOverride, idO, tcSFl, tcCa)
		h2.ev(wal.EventUncertain, idU, tcSUn, tcUn, "r:u")
		seq := h2.w.LastSeq()
		for _, id := range []string{idT, idO} {
			_, a := h2.s.MarkStarted(tcCtx, id, tcT0)
			_, b := h2.s.MarkUncertain(tcCtx, id, "x", tcT0)
			_, c := h2.s.Complete(tcCtx, ci(id, tcSFl, tcCa))
			_, d := h2.s.Override(tcCtx, id, "x", tcCa, tcT0)
			h2.all([]error{tcRec, tcInv}, a, b, c, d)
		}
		_, a := h2.s.MarkStarted(tcCtx, idU, tcT0)
		_, b := h2.s.MarkUncertain(tcCtx, idU, "d", tcT0)
		_, c := h2.s.Complete(tcCtx, ci(idU, tcSFl, tcCa))
		h2.all([]error{tcRec, tcInv}, a, b, c)
		uRow, uErr := h2.s.Get(tcCtx, idU)
		h2.stIs(uRow, uErr, contract.StateRunning)
		h2.resIs("r:o", "r:t", "r:u")
		if h2.w.LastSeq() != seq {
			h2.Fatal("WAL grew")
		}
	})
	t.Run("concurrent_claim_race", func(t *testing.T) {
		h := newH(t, true)
		for i := range 5 {
			h.q(fmt.Sprintf("ov%d", i), tcDep, "r:0")
			h.q(fmt.Sprintf("dj%d", i), tcChk, fmt.Sprintf("r:%d", i))
		}
		var wg sync.WaitGroup
		res, errs := make([]store.ClaimResult, 10), make([]error, 10)
		for i := range 10 {
			wg.Add(1)
			go func(i int) { defer wg.Done(); res[i], errs[i] = h.s.ClaimNext(tcCtx, tcT0) }(i)
		}
		wg.Wait()
		n, seen := 0, map[string]string{}
		for i := range 10 {
			if errs[i] != nil {
				h.Fatal(errs[i])
			}
			if !res[i].Claimed {
				continue
			}
			n++
			for _, r := range res[i].Request.Resources {
				if p, dup := seen[r]; dup {
					h.Fatalf("dup %s: %s %s", r, p, res[i].Request.ID)
				}
				seen[r] = res[i].Request.ID
			}
		}
		if n != 5 || len(seen) != 5 {
			h.Fatalf("n=%d locks=%d", n, len(seen))
		}
	})
}

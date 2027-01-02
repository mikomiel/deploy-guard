package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestStoreSQLite(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "queue.sqlite")
	w, err := wal.Open(filepath.Join(dir, "store.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	open := func(t *testing.T) *store.Store {
		t.Helper()
		s, err := store.OpenSQLite(context.Background(), dbPath, w)
		if err != nil {
			t.Fatalf("OpenSQLite: %v", err)
		}
		return s
	}
	runStoreSuite(t, open, true)
}

func TestStorePostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	reset := func(t *testing.T) {
		t.Helper()
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatalf("sql.Open(pgx): %v", err)
		}
		defer func() {
			if closeErr := db.Close(); closeErr != nil {
				t.Errorf("close reset db: %v", closeErr)
			}
		}()
		if _, err := db.ExecContext(context.Background(),
			"DROP TABLE IF EXISTS reservations, request_callers, failed_deploys, requests, schema_migrations"); err != nil {
			t.Fatalf("reset postgres tables: %v", err)
		}
	}
	reset(t)
	t.Cleanup(func() { reset(t) })

	w, err := wal.Open(filepath.Join(t.TempDir(), "store-pg.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	open := func(t *testing.T) *store.Store {
		t.Helper()
		s, err := store.OpenPostgres(context.Background(), dsn, w)
		if err != nil {
			t.Fatalf("OpenPostgres: %v", err)
		}
		return s
	}
	runStoreSuite(t, open, false)
}

func runStoreSuite(t *testing.T, open func(*testing.T) *store.Store, testReopen bool) {
	ctx := context.Background()
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	venvRes, err := contract.ControllerVenvResource("node-01.example.test")
	if err != nil {
		t.Fatalf("ControllerVenvResource: %v", err)
	}

	s := open(t)
	closed := false
	t.Cleanup(func() {
		if !closed {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}
	})

	// Empty list returns non-nil slice.
	emptyQ, err := s.ListQueue(ctx)
	if err != nil {
		t.Fatalf("ListQueue(empty): %v", err)
	}
	if emptyQ == nil || len(emptyQ) != 0 {
		t.Fatalf("expected non-nil empty queue, got %#v", emptyQ)
	}

	// 1. Durable Enqueue + Get + canonical resources + optional reopen.
	enq1, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID:       "caller-a",
		IdempotencyKey: "key-1",
		Operation:      "deploy",
		TargetKey:      "service-alpha",
		JoinKey:        "join-alpha",
		Class:          contract.ClassDeploy,
		Resources:      []string{"host:node-01.example.test", venvRes, venvRes},
		NotBefore:      t0.Add(time.Minute),
		Now:            t0,
	})
	if err != nil {
		t.Fatalf("Enqueue(1): %v", err)
	}
	if enq1.Reused || enq1.Joined {
		t.Fatalf("unexpected flags on fresh enqueue: %+v", enq1)
	}
	wantRes := []string{venvRes, "host:node-01.example.test"}
	if !slices.Equal(enq1.Request.Resources, wantRes) {
		t.Fatalf("got resources %v, want %v", enq1.Request.Resources, wantRes)
	}
	if enq1.Request.UnresolvedPlans == nil || len(enq1.Request.UnresolvedPlans) != 0 {
		t.Fatalf("expected non-nil empty UnresolvedPlans, got %#v", enq1.Request.UnresolvedPlans)
	}

	if testReopen {
		if err := s.Close(); err != nil {
			t.Fatalf("Close before reopen: %v", err)
		}
		closed = true
		s = open(t)
		closed = false
	}

	got1, err := s.Get(ctx, enq1.Request.ID)
	if err != nil {
		t.Fatalf("Get(1): %v", err)
	}
	if got1.ID != enq1.Request.ID || got1.CreatedSeq != 1 || !got1.NotBefore.Equal(t0.Add(time.Minute)) || !slices.Equal(got1.Resources, wantRes) {
		t.Fatalf("unexpected Get(1) result: %+v", got1)
	}

	// 2. Idempotent replay and payload conflict.
	replay, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID:       "caller-a",
		IdempotencyKey: "key-1",
		Operation:      "deploy",
		TargetKey:      "service-alpha",
		JoinKey:        "join-alpha",
		Class:          contract.ClassDeploy,
		Resources:      []string{venvRes, "host:node-01.example.test"},
		Now:            t0.Add(2 * time.Second),
	})
	if err != nil {
		t.Fatalf("Enqueue(replay): %v", err)
	}
	if !replay.Reused || replay.Joined || replay.Request.ID != enq1.Request.ID {
		t.Fatalf("unexpected replay result: %+v", replay)
	}

	_, err = s.Enqueue(ctx, store.EnqueueInput{
		CallerID:       "caller-a",
		IdempotencyKey: "key-1",
		Operation:      "rollback",
		TargetKey:      "service-alpha",
		JoinKey:        "join-alpha",
		Class:          contract.ClassDeploy,
		Resources:      wantRes,
		Now:            t0,
	})
	if !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 3. Join + partial cancel + repeat cancel + final cancel + error paths.
	joined, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID:       "caller-b",
		IdempotencyKey: "key-2",
		Operation:      "deploy",
		TargetKey:      "service-alpha",
		JoinKey:        "join-alpha",
		Class:          contract.ClassDeploy,
		Resources:      wantRes,
		Now:            t0.Add(3 * time.Second),
	})
	if err != nil {
		t.Fatalf("Enqueue(join): %v", err)
	}
	if !joined.Joined || joined.Reused || joined.Request.ID != enq1.Request.ID {
		t.Fatalf("unexpected join result: %+v", joined)
	}

	if _, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-missing", "k", t0); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing caller, got %v", err)
	}

	c1, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-a", "key-1", t0.Add(4*time.Second))
	if err != nil {
		t.Fatalf("CancelCaller(a): %v", err)
	}
	if c1.RequestCanceled || c1.CallerOutcome != contract.OutcomeCanceled || c1.Request.State != contract.StateQueued {
		t.Fatalf("unexpected partial cancel result: %+v", c1)
	}
	c1Repeat, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-a", "key-1", t0.Add(5*time.Second))
	if err != nil || c1Repeat.RequestCanceled {
		t.Fatalf("repeat partial cancel failed: res=%+v err=%v", c1Repeat, err)
	}

	c2, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-b", "key-2", t0.Add(6*time.Second))
	if err != nil {
		t.Fatalf("CancelCaller(b): %v", err)
	}
	if !c2.RequestCanceled || c2.Request.State != contract.StateCanceled || c2.Request.Outcome != contract.OutcomeCanceled {
		t.Fatalf("unexpected final cancel result: %+v", c2)
	}
	if _, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-b", "key-2", t0.Add(7*time.Second)); !errors.Is(err, store.ErrCannotCancel) {
		t.Fatalf("expected ErrCannotCancel on canceled request, got %v", err)
	}

	// 4. NeedsApproval does not join queued request; Approve transitions once.
	enqQueued, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c-q", IdempotencyKey: "k-q", Operation: "deploy", TargetKey: "svc-b",
		JoinKey: "join-b", Class: contract.ClassDeploy, Resources: []string{"svc-b"}, Now: t0,
	})
	if err != nil {
		t.Fatalf("Enqueue(svc-b queued): %v", err)
	}
	enqApproval, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c-a", IdempotencyKey: "k-a", Operation: "deploy", TargetKey: "svc-b",
		JoinKey: "join-b", Class: contract.ClassDeploy, Resources: []string{"svc-b"}, NeedsApproval: true, Now: t0,
	})
	if err != nil {
		t.Fatalf("Enqueue(svc-b approval): %v", err)
	}
	if enqApproval.Joined || enqApproval.Request.ID == enqQueued.Request.ID || enqApproval.Request.State != contract.StateWaitingApproval {
		t.Fatalf("approval request should not join queued request: %+v", enqApproval)
	}
	approved, err := s.Approve(ctx, enqApproval.Request.ID, t0.Add(time.Second))
	if err != nil || approved.State != contract.StateQueued {
		t.Fatalf("Approve: req=%+v err=%v", approved, err)
	}
	if _, err := s.Approve(ctx, enqApproval.Request.ID, t0.Add(2*time.Second)); !errors.Is(err, contract.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on second Approve, got %v", err)
	}

	// 5. ListQueue ordering by priority then created_seq FIFO.
	mustEnqueue := func(key string, class contract.RequestClass) string {
		r, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "prio", IdempotencyKey: key, Operation: "op", TargetKey: key,
			Class: class, Resources: []string{"res:" + key}, Now: t0,
		})
		if err != nil {
			t.Fatalf("Enqueue(%s): %v", key, err)
		}
		return r.Request.ID
	}
	idCheck := mustEnqueue("chk-1", contract.ClassCheck)
	idOp := mustEnqueue("op-1", contract.ClassOperator)
	idConv := mustEnqueue("conv-1", contract.ClassConverge)
	idDep := mustEnqueue("dep-1", contract.ClassDeploy)

	queue, err := s.ListQueue(ctx)
	if err != nil {
		t.Fatalf("ListQueue: %v", err)
	}
	gotIDs := make([]string, len(queue))
	for i, r := range queue {
		gotIDs[i] = r.ID
	}
	wantIDs := []string{idOp, enqQueued.Request.ID, enqApproval.Request.ID, idDep, idConv, idCheck}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("ListQueue order mismatch: got %v, want %v", gotIDs, wantIDs)
	}

	// 6. Rollback refusal latch preserves distinct refs and original reason.
	if err := s.RecordFailedDeploy(ctx, "svc-hold", "ref-a", "healthcheck failed", enqQueued.Request.ID, t0); err != nil {
		t.Fatalf("RecordFailedDeploy(ref-a): %v", err)
	}
	if err := s.RecordFailedDeploy(ctx, "svc-hold", "ref-b", "migration failed", "", t0.Add(time.Second)); err != nil {
		t.Fatalf("RecordFailedDeploy(ref-b): %v", err)
	}
	if err := s.RecordFailedDeploy(ctx, "svc-hold", "ref-a", "new reason", "other", t0.Add(2*time.Second)); err != nil {
		t.Fatalf("RecordFailedDeploy(ref-a duplicate): %v", err)
	}
	heldA, err := s.IsFailedDeployHeld(ctx, "svc-hold", "ref-a")
	if err != nil || !heldA {
		t.Fatalf("expected ref-a held, got held=%t err=%v", heldA, err)
	}
	heldC, err := s.IsFailedDeployHeld(ctx, "svc-hold", "ref-c")
	if err != nil || heldC {
		t.Fatalf("expected ref-c not held, got held=%t err=%v", heldC, err)
	}
	fds, err := s.ListFailedDeploys(ctx, "svc-hold")
	if err != nil || len(fds) != 2 {
		t.Fatalf("ListFailedDeploys: got %+v err=%v", fds, err)
	}
	if fds[0].Ref != "ref-a" || fds[0].Reason != "healthcheck failed" || !fds[0].RecordedAt.Equal(t0) || fds[1].Ref != "ref-b" {
		t.Fatalf("unexpected failed deploy entries: %+v", fds)
	}
	cleared, err := s.ClearFailedDeploy(ctx, "svc-hold", "ref-a")
	if err != nil || !cleared {
		t.Fatalf("ClearFailedDeploy(ref-a): cleared=%t err=%v", cleared, err)
	}
	clearedAgain, err := s.ClearFailedDeploy(ctx, "svc-hold", "ref-a")
	if err != nil || clearedAgain {
		t.Fatalf("ClearFailedDeploy(ref-a again): cleared=%t err=%v", clearedAgain, err)
	}
	if heldB, err := s.IsFailedDeployHeld(ctx, "svc-hold", "ref-b"); err != nil || !heldB {
		t.Fatalf("expected ref-b still held, got held=%t err=%v", heldB, err)
	}
	if _, err := s.ClearFailedDeploy(ctx, "svc-hold", "ref-b"); err != nil {
		t.Fatalf("ClearFailedDeploy(ref-b): %v", err)
	}
	afterClear, err := s.ListFailedDeploys(ctx, "svc-hold")
	if err != nil || afterClear == nil || len(afterClear) != 0 {
		t.Fatalf("expected non-nil empty failed deploys, got %#v err=%v", afterClear, err)
	}

	// Same-second sub-second ordering under byte-wise collation.
	for _, item := range []struct {
		ref string
		at  time.Time
	}{
		{"ref-550ms", t0.Add(550 * time.Millisecond)},
		{"ref-whole", t0},
		{"ref-500ms", t0.Add(500 * time.Millisecond)},
	} {
		if err := s.RecordFailedDeploy(ctx, "svc-subsec", item.ref, "failed", "", item.at); err != nil {
			t.Fatalf("RecordFailedDeploy(%s): %v", item.ref, err)
		}
	}
	subFDs, err := s.ListFailedDeploys(ctx, "svc-subsec")
	if err != nil || len(subFDs) != 3 {
		t.Fatalf("ListFailedDeploys(svc-subsec): got %+v err=%v", subFDs, err)
	}
	if subFDs[0].Ref != "ref-whole" || subFDs[1].Ref != "ref-500ms" || subFDs[2].Ref != "ref-550ms" {
		t.Fatalf("same-second order mismatch: got %+v", subFDs)
	}

	// 7. Validation errors.
	if _, err := s.Enqueue(ctx, store.EnqueueInput{}); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest, got %v", err)
	}
	if _, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "v", IdempotencyKey: "k", Operation: "op", TargetKey: "t",
		Class: contract.RequestClass("bogus"), Resources: []string{"r"},
	}); !errors.Is(err, contract.ErrInvalidClass) {
		t.Fatalf("expected ErrInvalidClass, got %v", err)
	}
	if _, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "v", IdempotencyKey: "k", Operation: "op", TargetKey: "t",
		Class: contract.ClassCheck,
	}); !errors.Is(err, contract.ErrEmptyResources) {
		t.Fatalf("expected ErrEmptyResources, got %v", err)
	}
	if _, err := s.Get(ctx, "req-does-not-exist"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// 8. Concurrent Enqueue under -race.
	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers)
	ids := make([]string, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := s.Enqueue(ctx, store.EnqueueInput{
				CallerID:       fmt.Sprintf("worker-%d", idx),
				IdempotencyKey: fmt.Sprintf("race-key-%d", idx),
				Operation:      "check",
				TargetKey:      fmt.Sprintf("race-target-%d", idx),
				Class:          contract.ClassCheck,
				Resources:      []string{fmt.Sprintf("race-res-%d", idx)},
				Now:            t0,
			})
			errs[idx] = err
			ids[idx] = res.Request.ID
		}(i)
	}
	wg.Wait()
	seen := make(map[string]bool, workers)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent Enqueue[%d]: %v", i, err)
		}
		if seen[ids[i]] {
			t.Fatalf("duplicate request ID %s", ids[i])
		}
		seen[ids[i]] = true
	}
}

func TestListActive(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	dir := t.TempDir()

	w, err := wal.Open(filepath.Join(dir, "active.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("wal.Close: %v", err)
		}
	})
	s, err := store.OpenSQLite(ctx, filepath.Join(dir, "active.sqlite"), w)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})

	empty, err := s.ListActive(ctx)
	if err != nil {
		t.Fatalf("ListActive(empty): %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty active slice, got %#v", empty)
	}

	enqueue := func(key string, class contract.RequestClass, needsApproval bool, notBefore time.Time) store.Request {
		t.Helper()
		res, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID:       "active-test",
			IdempotencyKey: key,
			Operation:      "op",
			TargetKey:      key,
			Class:          class,
			Resources:      []string{"res:" + key},
			NeedsApproval:  needsApproval,
			NotBefore:      notBefore,
			Now:            t0,
		})
		if err != nil {
			t.Fatalf("Enqueue(%s): %v", key, err)
		}
		return res.Request
	}

	// Non-active rows: waiting_approval, expired, refused, queued, canceled, superseded.
	waitReq := enqueue("wait", contract.ClassOperator, true, time.Time{})
	expReq := enqueue("exp", contract.ClassCheck, true, time.Time{})
	refReq := enqueue("ref", contract.ClassCheck, true, time.Time{})
	_ = enqueue("queued", contract.ClassOperator, false, t0.Add(time.Hour))
	canReq := enqueue("can", contract.ClassCheck, false, t0.Add(time.Hour))
	supReq := enqueue("sup", contract.ClassCheck, false, t0.Add(time.Hour))

	// Lower priority earlier created_seq must still sort before higher priority later created_seq.
	checkReq := enqueue("check-active", contract.ClassCheck, false, time.Time{})
	opReq := enqueue("op-active", contract.ClassOperator, false, time.Time{})
	doneReq := enqueue("done", contract.ClassDeploy, false, time.Time{})
	failReq := enqueue("fail", contract.ClassConverge, false, time.Time{})

	if _, err := s.Expire(ctx, expReq.ID, "window elapsed", t0); err != nil {
		t.Fatalf("Expire: %v", err)
	}
	if _, err := s.Refuse(ctx, refReq.ID, "policy", t0); err != nil {
		t.Fatalf("Refuse: %v", err)
	}
	if _, err := s.CancelCaller(ctx, canReq.ID, "active-test", "can", t0); err != nil {
		t.Fatalf("CancelCaller: %v", err)
	}
	if _, err := s.Supersede(ctx, supReq.ID, opReq.ID, "newer", t0); err != nil {
		t.Fatalf("Supersede: %v", err)
	}

	for range 4 {
		c, err := s.ClaimNext(ctx, t0)
		if err != nil || !c.Claimed {
			t.Fatalf("ClaimNext: claimed=%t err=%v", c.Claimed, err)
		}
	}
	if _, err := s.MarkUncertain(ctx, opReq.ID, "lost handle", t0); err != nil {
		t.Fatalf("MarkUncertain: %v", err)
	}
	if _, err := s.Complete(ctx, store.CompleteInput{
		RequestID: doneReq.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0,
	}); err != nil {
		t.Fatalf("Complete(done): %v", err)
	}
	if _, err := s.Complete(ctx, store.CompleteInput{
		RequestID: failReq.ID, State: contract.StateFailed, Outcome: contract.OutcomeOK, Reason: "boom", Now: t0,
	}); err != nil {
		t.Fatalf("Complete(fail): %v", err)
	}
	// Keep waitReq explicitly referenced as waiting_approval.
	if gotWait, err := s.Get(ctx, waitReq.ID); err != nil || gotWait.State != contract.StateWaitingApproval {
		t.Fatalf("waitReq = (%+v, %v)", gotWait, err)
	}

	active, err := s.ListActive(ctx)
	if err != nil {
		t.Fatalf("ListActive: %v", err)
	}
	gotIDs := make([]string, len(active))
	for i, r := range active {
		gotIDs[i] = r.ID
	}
	wantIDs := []string{checkReq.ID, opReq.ID}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("ListActive ids = %v, want %v", gotIDs, wantIDs)
	}
	if active[0].State != contract.StateRunning || active[1].State != contract.StateUncertain {
		t.Fatalf("ListActive states = (%s, %s), want (running, uncertain)", active[0].State, active[1].State)
	}
}

func TestDeployRefMigrationAndAtomicLatch(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)

	t.Run("enqueue_set_deploy_ref_replay_and_atomic_complete", func(t *testing.T) {
		dir := t.TempDir()
		w, err := wal.Open(filepath.Join(dir, "ref.wal"))
		if err != nil {
			t.Fatalf("wal.Open: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })
		s, err := store.OpenSQLite(ctx, filepath.Join(dir, "ref.sqlite"), w)
		if err != nil {
			t.Fatalf("OpenSQLite: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		// Distinct deploy_refs do not join; caller_deploy_ref mismatch triggers conflict.
		enqA, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c1", IdempotencyKey: "k-a", Operation: "deploy", TargetKey: "svc-ref",
			JoinKey: "join-ref", DeployRef: "ref-a", Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: t0,
		})
		if err != nil || enqA.Request.CallerDeployRef != "ref-a" || enqA.Request.DeployRef != "ref-a" {
			t.Fatalf("Enqueue(A) = (%+v, %v)", enqA, err)
		}
		enqB, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c2", IdempotencyKey: "k-b", Operation: "deploy", TargetKey: "svc-ref",
			JoinKey: "join-ref", DeployRef: "ref-b", Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: t0,
		})
		if err != nil || enqB.Joined || enqB.Request.ID == enqA.Request.ID {
			t.Fatalf("Enqueue(B) should not join A: (%+v, %v)", enqB, err)
		}
		if _, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c1", IdempotencyKey: "k-a", Operation: "deploy", TargetKey: "svc-ref",
			JoinKey: "join-ref", DeployRef: "ref-other", Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: t0,
		}); !errors.Is(err, store.ErrIdempotencyConflict) {
			t.Fatalf("expected ErrIdempotencyConflict on deploy_ref mismatch, got %v", err)
		}
		// Dropping a caller-supplied ref on replay must still conflict.
		if _, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c1", IdempotencyKey: "k-a", Operation: "deploy", TargetKey: "svc-ref",
			JoinKey: "join-ref", DeployRef: "", Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: t0,
		}); !errors.Is(err, store.ErrIdempotencyConflict) {
			t.Fatalf("expected ErrIdempotencyConflict when dropping caller deploy_ref, got %v", err)
		}

		// SetDeployRef rejects non-running requests.
		enqUnset, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c3", IdempotencyKey: "k-unset", Operation: "deploy", TargetKey: "svc-ref",
			Class: contract.ClassDeploy, Resources: []string{"host:c.example.test"}, Now: t0,
		})
		if err != nil || enqUnset.Request.CallerDeployRef != "" || enqUnset.Request.DeployRef != "" {
			t.Fatalf("Enqueue(unset) = (%+v, %v)", enqUnset, err)
		}
		if _, err := s.SetDeployRef(ctx, enqUnset.Request.ID, "ref-c", t0); !errors.Is(err, contract.ErrInvalidTransition) {
			t.Fatalf("SetDeployRef(queued) err = %v, want ErrInvalidTransition", err)
		}

		// Claim enqA (ref-a) and complete with RecordFailedDeploy=false -> no latch.
		cA, err := s.ClaimNext(ctx, t0)
		if err != nil || !cA.Claimed || cA.Request.ID != enqA.Request.ID {
			t.Fatalf("ClaimNext(A) = (%+v, %v)", cA, err)
		}
		if _, err := s.Complete(ctx, store.CompleteInput{
			RequestID: enqA.Request.ID, State: contract.StateFailed, Outcome: contract.OutcomeInvalidRequest,
			Reason: "pre-launch", RecordFailedDeploy: false, Now: t0,
		}); err != nil {
			t.Fatalf("Complete(A): %v", err)
		}
		if held, err := s.IsFailedDeployHeld(ctx, "svc-ref", "ref-a"); err != nil || held {
			t.Fatalf("ref-a held = (%t, %v), want (false, nil)", held, err)
		}

		// Claim enqB (ref-b) and complete with RecordFailedDeploy=true -> atomic latch + WAL flag.
		cB, err := s.ClaimNext(ctx, t0)
		if err != nil || !cB.Claimed || cB.Request.ID != enqB.Request.ID {
			t.Fatalf("ClaimNext(B) = (%+v, %v)", cB, err)
		}
		if _, err := s.Complete(ctx, store.CompleteInput{
			RequestID: enqB.Request.ID, State: contract.StateFailed, Outcome: contract.OutcomeOK,
			Reason: "apply failed", RecordFailedDeploy: true, Now: t0,
		}); err != nil {
			t.Fatalf("Complete(B): %v", err)
		}
		if held, err := s.IsFailedDeployHeld(ctx, "svc-ref", "ref-b"); err != nil || !held {
			t.Fatalf("ref-b held = (%t, %v), want (true, nil)", held, err)
		}
		var sawLatch bool
		for _, ev := range w.Events() {
			if ev.RequestID == enqB.Request.ID && ev.Kind == wal.EventTerminal {
				sawLatch = ev.LatchFailedDeploy && ev.TargetKey == "svc-ref" && ev.DeployRef == "ref-b"
			}
		}
		if !sawLatch {
			t.Fatalf("expected WAL terminal event with latch_failed_deploy for %s", enqB.Request.ID)
		}

		// Claim enqUnset: SetDeployRef is idempotent, rejects mismatch, and does NOT break replay.
		cU, err := s.ClaimNext(ctx, t0)
		if err != nil || !cU.Claimed || cU.Request.ID != enqUnset.Request.ID {
			t.Fatalf("ClaimNext(unset) = (%+v, %v)", cU, err)
		}
		u1, err := s.SetDeployRef(ctx, enqUnset.Request.ID, "ref-c", t0)
		if err != nil || u1.DeployRef != "ref-c" || u1.CallerDeployRef != "" {
			t.Fatalf("SetDeployRef(ref-c) = (%+v, %v)", u1, err)
		}
		if u2, err := s.SetDeployRef(ctx, enqUnset.Request.ID, "ref-c", t0); err != nil || u2.DeployRef != "ref-c" {
			t.Fatalf("SetDeployRef(idempotent) = (%+v, %v)", u2, err)
		}
		if _, err := s.SetDeployRef(ctx, enqUnset.Request.ID, "ref-other", t0); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("SetDeployRef(mismatch) err = %v, want ErrInvalidRequest", err)
		}
		// Replay after SetDeployRef with original DeployRef == "" succeeds and preserves server DeployRef.
		replayRun, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c3", IdempotencyKey: "k-unset", Operation: "deploy", TargetKey: "svc-ref",
			Class: contract.ClassDeploy, Resources: []string{"host:c.example.test"}, Now: t0,
		})
		if err != nil || !replayRun.Reused || replayRun.Request.ID != enqUnset.Request.ID || replayRun.Request.DeployRef != "ref-c" || replayRun.Request.CallerDeployRef != "" {
			t.Fatalf("replay after SetDeployRef = (%+v, %v)", replayRun, err)
		}
		if _, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c3", IdempotencyKey: "k-unset", Operation: "deploy", TargetKey: "svc-ref",
			DeployRef: "ref-other", Class: contract.ClassDeploy, Resources: []string{"host:c.example.test"}, Now: t0,
		}); !errors.Is(err, store.ErrIdempotencyConflict) {
			t.Fatalf("replay with non-empty ref after unset enqueue err = %v, want ErrIdempotencyConflict", err)
		}
		if _, err := s.Complete(ctx, store.CompleteInput{
			RequestID: enqUnset.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0,
		}); err != nil {
			t.Fatalf("Complete(unset): %v", err)
		}
		replayDone, err := s.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c3", IdempotencyKey: "k-unset", Operation: "deploy", TargetKey: "svc-ref",
			Class: contract.ClassDeploy, Resources: []string{"host:c.example.test"}, Now: t0,
		})
		if err != nil || !replayDone.Reused || replayDone.Request.ID != enqUnset.Request.ID || replayDone.Request.DeployRef != "ref-c" {
			t.Fatalf("replay after Complete = (%+v, %v)", replayDone, err)
		}
	})

	t.Run("validation_parity_control_chars_and_length", func(t *testing.T) {
		dir := t.TempDir()
		s, err := store.OpenSQLite(ctx, filepath.Join(dir, "val.sqlite"), nil)
		if err != nil {
			t.Fatalf("OpenSQLite: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		tooLong := strings.Repeat("a", 4097)
		for _, tc := range []struct {
			name string
			in   store.EnqueueInput
		}{
			{"target_control_char", store.EnqueueInput{CallerID: "v", IdempotencyKey: "k1", Operation: "op", TargetKey: "svc\n1", Class: contract.ClassDeploy, Resources: []string{"host:v"}}},
			{"target_too_long", store.EnqueueInput{CallerID: "v", IdempotencyKey: "k2", Operation: "op", TargetKey: tooLong, Class: contract.ClassDeploy, Resources: []string{"host:v"}}},
			{"deploy_ref_too_long", store.EnqueueInput{CallerID: "v", IdempotencyKey: "k3", Operation: "op", TargetKey: "svc", DeployRef: tooLong, Class: contract.ClassDeploy, Resources: []string{"host:v"}}},
			{"deploy_ref_control_char", store.EnqueueInput{CallerID: "v", IdempotencyKey: "k4", Operation: "op", TargetKey: "svc", DeployRef: "ref\t1", Class: contract.ClassDeploy, Resources: []string{"host:v"}}},
		} {
			if _, err := s.Enqueue(ctx, tc.in); !errors.Is(err, store.ErrInvalidRequest) {
				t.Fatalf("%s: Enqueue err = %v, want ErrInvalidRequest", tc.name, err)
			}
		}
		if _, err := s.SetDeployRef(ctx, "req-any", tooLong, t0); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("SetDeployRef(tooLong) err = %v, want ErrInvalidRequest", err)
		}
		if err := s.RecordFailedDeploy(ctx, "svc\n1", "ref-1", "boom", "", t0); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("RecordFailedDeploy(target ctrl) err = %v, want ErrInvalidRequest", err)
		}
		if err := s.RecordFailedDeploy(ctx, "svc", tooLong, "boom", "", t0); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("RecordFailedDeploy(ref tooLong) err = %v, want ErrInvalidRequest", err)
		}
	})

	t.Run("sqlite_schema_v1_to_v2_migration", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "v1.sqlite")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		for _, stmt := range []string{
			`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)`,
			`CREATE TABLE requests (
				id TEXT PRIMARY KEY,
				created_seq BIGINT NOT NULL UNIQUE,
				caller_id TEXT NOT NULL,
				idempotency_key TEXT NOT NULL,
				class TEXT NOT NULL,
				priority INTEGER NOT NULL,
				operation TEXT NOT NULL,
				target_key TEXT NOT NULL,
				join_key TEXT NOT NULL DEFAULT '',
				resources_json TEXT NOT NULL,
				state TEXT NOT NULL,
				outcome TEXT NOT NULL DEFAULT '',
				not_before TEXT NOT NULL DEFAULT '',
				reason TEXT NOT NULL DEFAULT '',
				superseded_by TEXT NOT NULL DEFAULT '',
				unresolved_plans_json TEXT NOT NULL DEFAULT '[]',
				created_at TEXT NOT NULL,
				updated_at TEXT NOT NULL
			)`,
			`INSERT INTO schema_migrations (version, applied_at) VALUES (1, '2026-01-01T00:00:00.000000000Z')`,
			`INSERT INTO requests (
				id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
				join_key, resources_json, state, outcome, not_before, reason, superseded_by,
				unresolved_plans_json, created_at, updated_at
			) VALUES ('req-v1', 1, 'seed', 'k-v1', 'deploy', 1, 'deploy', 'svc-v1', '', '["host:v1.example.test"]',
				'running', '', '', '', '', '[]', '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z')`,
		} {
			if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
				_ = rawDB.Close()
				t.Fatalf("seed v1 stmt: %v", err)
			}
		}
		if err := rawDB.Close(); err != nil {
			t.Fatalf("close raw v1 db: %v", err)
		}

		s, err := store.OpenSQLite(ctx, dbPath, nil)
		if err != nil {
			t.Fatalf("OpenSQLite(migrate v1->v2): %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		got, err := s.SetDeployRef(ctx, "req-v1", "ref-migrated", t0)
		if err != nil || got.DeployRef != "ref-migrated" || got.CallerDeployRef != "" {
			t.Fatalf("SetDeployRef after migration = (%+v, %v)", got, err)
		}
		reloaded, err := s.Get(ctx, "req-v1")
		if err != nil || reloaded.DeployRef != "ref-migrated" || reloaded.CallerDeployRef != "" {
			t.Fatalf("Get after migration = (%+v, %v)", reloaded, err)
		}
	})
}

func TestCompleteRecordFailedDeployPreconditions(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 4, 6, 7, 8, 9, 0, time.UTC)
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "pre.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	s, err := store.OpenSQLite(ctx, filepath.Join(dir, "pre.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	cases := []struct {
		name  string
		class contract.RequestClass
		ref   string
		state contract.RequestState
	}{
		{"check_class", contract.ClassCheck, "ref-1", contract.StateFailed},
		{"deploy_empty_ref", contract.ClassDeploy, "", contract.StateFailed},
		{"deploy_succeeded", contract.ClassDeploy, "ref-1", contract.StateSucceeded},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enq, err := s.Enqueue(ctx, store.EnqueueInput{
				CallerID: "p", IdempotencyKey: fmt.Sprintf("k-%d", i), Operation: "op", TargetKey: "svc-p",
				DeployRef: tc.ref, Class: tc.class, Resources: []string{fmt.Sprintf("host:p-%d.example.test", i)}, Now: t0,
			})
			if err != nil {
				t.Fatal(err)
			}
			c, err := s.ClaimNext(ctx, t0)
			if err != nil || !c.Claimed || c.Request.ID != enq.Request.ID {
				t.Fatalf("ClaimNext = (%+v, %v)", c, err)
			}
			if _, err := s.Complete(ctx, store.CompleteInput{
				RequestID: enq.Request.ID, State: tc.state, Outcome: contract.OutcomeOK,
				RecordFailedDeploy: true, Now: t0,
			}); !errors.Is(err, store.ErrInvalidRequest) {
				t.Fatalf("Complete err = %v, want ErrInvalidRequest", err)
			}
			if _, err := s.Complete(ctx, store.CompleteInput{
				RequestID: enq.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0,
			}); err != nil {
				t.Fatalf("cleanup Complete: %v", err)
			}
		})
	}
}

func TestSchemaMigrationPostgres(t *testing.T) {
	dsn := os.Getenv("DEPLOY_GUARD_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DEPLOY_GUARD_TEST_PG_DSN is not set")
	}
	ctx := context.Background()
	t0 := time.Date(2026, 4, 7, 8, 9, 10, 0, time.UTC)
	rawDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open(pgx): %v", err)
	}
	reset := func() {
		_, _ = rawDB.ExecContext(ctx, "DROP TABLE IF EXISTS reservations, request_callers, failed_deploys, requests, schema_migrations")
	}
	reset()
	t.Cleanup(func() {
		reset()
		_ = rawDB.Close()
	})
	for _, stmt := range []string{
		`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)`,
		`CREATE TABLE requests (
			id TEXT PRIMARY KEY,
			created_seq BIGINT NOT NULL UNIQUE,
			caller_id TEXT NOT NULL,
			idempotency_key TEXT NOT NULL,
			class TEXT NOT NULL,
			priority INTEGER NOT NULL,
			operation TEXT NOT NULL,
			target_key TEXT NOT NULL,
			join_key TEXT NOT NULL DEFAULT '',
			resources_json TEXT NOT NULL,
			state TEXT NOT NULL,
			outcome TEXT NOT NULL DEFAULT '',
			not_before TEXT NOT NULL DEFAULT '',
			reason TEXT NOT NULL DEFAULT '',
			superseded_by TEXT NOT NULL DEFAULT '',
			unresolved_plans_json TEXT NOT NULL DEFAULT '[]',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`INSERT INTO schema_migrations (version, applied_at) VALUES (1, '2026-01-01T00:00:00.000000000Z')`,
		`INSERT INTO requests (
			id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
			join_key, resources_json, state, outcome, not_before, reason, superseded_by,
			unresolved_plans_json, created_at, updated_at
		) VALUES ('req-pg-v1', 1, 'seed', 'k-pg-v1', 'deploy', 1, 'deploy', 'svc-pg-v1', '', '["host:pgv1.example.test"]',
			'running', '', '', '', '', '[]', '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z')`,
	} {
		if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed pg v1 stmt: %v", err)
		}
	}

	s, err := store.OpenPostgres(ctx, dsn, nil)
	if err != nil {
		t.Fatalf("OpenPostgres(migrate v1->v2): %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	got, err := s.SetDeployRef(ctx, "req-pg-v1", "ref-pg-migrated", t0)
	if err != nil || got.DeployRef != "ref-pg-migrated" || got.CallerDeployRef != "" {
		t.Fatalf("SetDeployRef after pg migration = (%+v, %v)", got, err)
	}
	reloaded, err := s.Get(ctx, "req-pg-v1")
	if err != nil || reloaded.DeployRef != "ref-pg-migrated" || reloaded.CallerDeployRef != "" {
		t.Fatalf("Get after pg migration = (%+v, %v)", reloaded, err)
	}
}

func TestListQueueAndActiveForCallerHonorsJoinAndPartialCancel(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "wal.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	s, err := store.OpenSQLite(ctx, filepath.Join(dir, "state.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	enq1, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "caller-orig", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-j",
		JoinKey: "join-1", Class: contract.ClassDeploy, Resources: []string{"host:j.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if enq2, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "caller-joined", IdempotencyKey: "k2", Operation: "deploy", TargetKey: "svc-j",
		JoinKey: "join-1", Class: contract.ClassDeploy, Resources: []string{"host:j.example.test"}, Now: t0,
	}); err != nil || !enq2.Joined || enq2.Request.ID != enq1.Request.ID {
		t.Fatalf("join failed: (%+v, %v)", enq2, err)
	}
	// Original caller partially cancels; joined caller stays active.
	if _, err := s.CancelCaller(ctx, enq1.Request.ID, "caller-orig", "k1", t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if origQ, err := s.ListQueueForCaller(ctx, "caller-orig"); err != nil || len(origQ) != 0 {
		t.Fatalf("canceled original caller still sees queue: (%+v, %v)", origQ, err)
	}
	if joinQ, err := s.ListQueueForCaller(ctx, "caller-joined"); err != nil || len(joinQ) != 1 || joinQ[0].ID != enq1.Request.ID {
		t.Fatalf("joined caller missing queue entry: (%+v, %v)", joinQ, err)
	}
	if _, err := s.ClaimNext(ctx, t0.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkStarted(ctx, enq1.Request.ID, t0.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	if origA, err := s.ListActiveForCaller(ctx, "caller-orig"); err != nil || len(origA) != 0 {
		t.Fatalf("canceled original caller still sees active: (%+v, %v)", origA, err)
	}
	if joinA, err := s.ListActiveForCaller(ctx, "caller-joined"); err != nil || len(joinA) != 1 || joinA[0].ID != enq1.Request.ID {
		t.Fatalf("joined caller missing active entry: (%+v, %v)", joinA, err)
	}
}

func TestListUnresolvedPartialsSinceLastSuccess(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "wal.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	s, err := store.OpenSQLite(ctx, filepath.Join(dir, "state.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// Partial request with unresolved plans followed by a canceled retry must keep returning the partial.
	p1, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "p1", Operation: "deploy", TargetKey: "svc-p",
		DeployRef: "1111111111111111111111111111111111111111", Class: contract.ClassDeploy,
		Resources: []string{"host:p1.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimNext(ctx, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkStarted(ctx, p1.Request.ID, t0.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Complete(ctx, store.CompleteInput{
		RequestID: p1.Request.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK,
		UnresolvedPlans: []string{"plan-owed-1"}, Now: t0.Add(3 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	r2, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "p2", Operation: "deploy", TargetKey: "svc-p",
		DeployRef: "2222222222222222222222222222222222222222", Class: contract.ClassDeploy,
		Resources: []string{"host:p1.example.test"}, Now: t0.Add(4 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelCaller(ctx, r2.Request.ID, "c1", "p2", t0.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	partials, err := s.ListUnresolvedPartialsSinceLastSuccess(ctx, "svc-p")
	if err != nil || len(partials) != 1 || partials[0].ID != p1.Request.ID {
		t.Fatalf("partials after canceled retry = (%+v, %v), want [%s]", partials, err, p1.Request.ID)
	}
	// A non-deploy success (ClassCheck) must not clear prior deploy partial evidence.
	chk, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "chk-after-partial", Operation: "check", TargetKey: "svc-p",
		Class: contract.ClassCheck, Resources: []string{"host:p1.example.test"}, Now: t0.Add(5500 * time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimNext(ctx, t0.Add(5600*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkStarted(ctx, chk.Request.ID, t0.Add(5700*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Complete(ctx, store.CompleteInput{
		RequestID: chk.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0.Add(5800 * time.Millisecond),
	}); err != nil {
		t.Fatal(err)
	}
	if kept, err := s.ListUnresolvedPartialsSinceLastSuccess(ctx, "svc-p"); err != nil || len(kept) != 1 || kept[0].ID != p1.Request.ID {
		t.Fatalf("partials after non-deploy success = (%+v, %v), want [%s]", kept, err, p1.Request.ID)
	}
	// A subsequent succeeded request clears prior partial evidence.
	ok3, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "p3", Operation: "deploy", TargetKey: "svc-p",
		DeployRef: "3333333333333333333333333333333333333333", Class: contract.ClassDeploy,
		Resources: []string{"host:p1.example.test"}, Now: t0.Add(6 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimNext(ctx, t0.Add(7*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkStarted(ctx, ok3.Request.ID, t0.Add(8*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Complete(ctx, store.CompleteInput{
		RequestID: ok3.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: t0.Add(9 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if after, err := s.ListUnresolvedPartialsSinceLastSuccess(ctx, "svc-p"); err != nil || len(after) != 0 {
		t.Fatalf("partials after success = (%+v, %v), want empty", after, err)
	}
}

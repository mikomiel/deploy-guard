package store_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestHoldReconciliationFailover(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()

	w, err := wal.Open(filepath.Join(dir, "holds.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	db1, err := store.OpenSQLite(ctx, filepath.Join(dir, "db1.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })

	// 1. Enqueue, claim, fail with LatchFailedDeploy for ref-cleared, then clear it.
	enq, err := db1.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-a",
		DeployRef: "ref-cleared", Class: contract.ClassDeploy,
		Resources: []string{"host:a.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ClaimNext(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.MarkStarted(ctx, enq.Request.ID, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Complete(ctx, store.CompleteInput{
		RequestID: enq.Request.ID, State: contract.StateFailed, Outcome: contract.OutcomeOK,
		Reason: "apply failed", RecordFailedDeploy: true, Now: t0,
	}); err != nil {
		t.Fatal(err)
	}
	if cleared, err := db1.ClearFailedDeploy(ctx, "svc-a", "ref-cleared"); err != nil || !cleared {
		t.Fatalf("ClearFailedDeploy = (%t, %v), want (true, nil)", cleared, err)
	}

	// 2. Manual hold on svc-b/ref-kept.
	if err := db1.RecordFailedDeploy(ctx, "svc-b", "ref-kept", "operator rollback", "", t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	// 3. Lagging empty standby DB2 reconciles: ref-cleared must NOT resurrect; ref-kept MUST appear.
	db2, err := store.OpenSQLite(ctx, filepath.Join(dir, "db2.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })

	// Direct mutation before reconcile fails closed with ErrReconcileRequired.
	if err := db2.RecordFailedDeploy(ctx, "svc-b", "ref-kept", "dup", "", t0.Add(2*time.Second)); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("RecordFailedDeploy on lagging standby err = %v, want ErrReconcileRequired", err)
	}

	if _, err := db2.Reconcile(ctx, nil, t0.Add(3*time.Second)); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	if held, err := db2.IsFailedDeployHeld(ctx, "svc-a", "ref-cleared"); err != nil || held {
		t.Fatalf("ref-cleared resurrected on db2: (%t, %v)", held, err)
	}
	fds, err := db2.ListFailedDeploys(ctx, "svc-b")
	if err != nil || len(fds) != 1 || fds[0].Ref != "ref-kept" || fds[0].Reason != "operator rollback" || !fds[0].RecordedAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("db2 holds = (%+v, %v)", fds, err)
	}
}

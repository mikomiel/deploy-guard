package store_test

import (
	"context"
	"database/sql"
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
	// Re-record svc-a/ref-cleared as hold B so metadata repair is verified on lagging DB2.
	tB := t0.Add(5 * time.Second)
	if err := db1.RecordFailedDeploy(ctx, "svc-a", "ref-cleared", "re-latched reason", "", tB); err != nil {
		t.Fatal(err)
	}

	// 2. Terminal latch on svc-c/ref-term must keep originating event timestamp t0.
	enqC, err := db1.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c2", IdempotencyKey: "k2", Operation: "deploy", TargetKey: "svc-c",
		DeployRef: "ref-term", Class: contract.ClassDeploy,
		Resources: []string{"host:c.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ClaimNext(ctx, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.MarkStarted(ctx, enqC.Request.ID, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Complete(ctx, store.CompleteInput{
		RequestID: enqC.Request.ID, State: contract.StateFailed, Outcome: contract.OutcomeOK,
		Reason: "term boom", RecordFailedDeploy: true, Now: t0,
	}); err != nil {
		t.Fatal(err)
	}

	// 3. Manual hold on svc-b/ref-kept.
	if err := db1.RecordFailedDeploy(ctx, "svc-b", "ref-kept", "operator rollback", "", t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	// 4. Seed lagging standby DB2 with stale hold A on svc-a/ref-cleared.
	db2Path := filepath.Join(dir, "db2.sqlite")
	db2, err := store.OpenSQLite(ctx, db2Path, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	rawDB2, err := sql.Open("sqlite", db2Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawDB2.Close() }()
	if _, err := rawDB2.ExecContext(ctx,
		`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at) VALUES (?, ?, ?, ?, ?)`,
		"svc-a", "ref-cleared", "stale hold A", enq.Request.ID, t0.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatal(err)
	}

	// Direct mutations before reconcile fail closed (both missing and metadata-divergent).
	if err := db2.RecordFailedDeploy(ctx, "svc-b", "ref-kept", "dup", "", t0.Add(2*time.Second)); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("RecordFailedDeploy on missing hold err = %v, want ErrReconcileRequired", err)
	}
	if err := db2.RecordFailedDeploy(ctx, "svc-a", "ref-cleared", "dup", "", t0.Add(2*time.Second)); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("RecordFailedDeploy on metadata-divergent hold err = %v, want ErrReconcileRequired", err)
	}
	if _, err := db2.ClearFailedDeploy(ctx, "svc-a", "ref-cleared"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("ClearFailedDeploy on metadata-divergent hold err = %v, want ErrReconcileRequired", err)
	}

	// Reconcile at t0+60s: svc-a must repair to hold B, svc-c must keep originating t0, svc-b must appear.
	if _, err := db2.Reconcile(ctx, nil, t0.Add(60*time.Second)); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	fdsA, err := db2.ListFailedDeploys(ctx, "svc-a")
	if err != nil || len(fdsA) != 1 || fdsA[0].Reason != "re-latched reason" || fdsA[0].RequestID != "" || !fdsA[0].RecordedAt.Equal(tB) {
		t.Fatalf("db2 svc-a holds = (%+v, %v), want repaired hold B", fdsA, err)
	}
	fdsC, err := db2.ListFailedDeploys(ctx, "svc-c")
	if err != nil || len(fdsC) != 1 || fdsC[0].Reason != "term boom" || fdsC[0].RequestID != enqC.Request.ID || !fdsC[0].RecordedAt.Equal(t0) {
		t.Fatalf("db2 svc-c holds = (%+v, %v), want terminal hold with original t0", fdsC, err)
	}
	fdsB, err := db2.ListFailedDeploys(ctx, "svc-b")
	if err != nil || len(fdsB) != 1 || fdsB[0].Ref != "ref-kept" || fdsB[0].Reason != "operator rollback" || !fdsB[0].RecordedAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("db2 svc-b holds = (%+v, %v)", fdsB, err)
	}
}

func TestClearHoldFailClosedAndLaggingStandby(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	db1Path := filepath.Join(dir, "db1.sqlite")

	w, err := wal.Open(filepath.Join(dir, "clear.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	db1, err := store.OpenSQLite(ctx, db1Path, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })

	enq, err := db1.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-clear",
		DeployRef: "ref-clear", Class: contract.ClassDeploy,
		Resources: []string{"host:clear.example.test"}, Now: t0,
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

	// Clearing without a WAL must fail closed and leave the hold intact.
	dbNoWAL, err := store.OpenSQLite(ctx, db1Path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbNoWAL.Close() })
	if _, err := dbNoWAL.ClearFailedDeploy(ctx, "svc-clear", "ref-clear"); !errors.Is(err, store.ErrWALRequired) {
		t.Fatalf("nil-WAL ClearFailedDeploy err = %v, want ErrWALRequired", err)
	}
	if held, err := db1.IsFailedDeployHeld(ctx, "svc-clear", "ref-clear"); err != nil || !held {
		t.Fatalf("hold after refused nil-WAL clear = (%t, %v), want (true, nil)", held, err)
	}

	// Clear with WAL attached, then fail over to a lagging standby where the
	// request is missing and a stale hold row still exists.
	if cleared, err := db1.ClearFailedDeploy(ctx, "svc-clear", "ref-clear"); err != nil || !cleared {
		t.Fatalf("ClearFailedDeploy = (%t, %v), want (true, nil)", cleared, err)
	}
	db2Path := filepath.Join(dir, "db2.sqlite")
	db2, err := store.OpenSQLite(ctx, db2Path, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	rawDB2, err := sql.Open("sqlite", db2Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawDB2.Close() }()
	if _, err := rawDB2.ExecContext(ctx,
		`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at) VALUES (?, ?, ?, ?, ?)`,
		"svc-clear", "ref-clear", "stale hold", enq.Request.ID, t0.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatal(err)
	}

	if _, err := db2.Reconcile(ctx, nil, t0.Add(time.Minute)); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	if held, err := db2.IsFailedDeployHeld(ctx, "svc-clear", "ref-clear"); err != nil || held {
		t.Fatalf("db2 hold after latch->clear->failover = (%t, %v), want (false, nil)", held, err)
	}
}

func TestRecordHoldSupersedesTerminalLatchEndToEnd(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()

	w, err := wal.Open(filepath.Join(dir, "supersede.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	db1, err := store.OpenSQLite(ctx, filepath.Join(dir, "db1.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })

	enq, err := db1.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-sup",
		DeployRef: "ref-sup", Class: contract.ClassDeploy,
		Resources: []string{"host:sup.example.test"}, Now: t0,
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
		Reason: "terminal latch reason", RecordFailedDeploy: true, Now: t0,
	}); err != nil {
		t.Fatal(err)
	}

	// Explicit RecordFailedDeploy supersedes the earlier terminal latch.
	tSup := t0.Add(15 * time.Second)
	if err := db1.RecordFailedDeploy(ctx, "svc-sup", "ref-sup", "operator hold reason", "req-manual", tSup); err != nil {
		t.Fatalf("RecordFailedDeploy(supersede): %v", err)
	}
	// A subsequent RecordFailedDeploy preserves the first explicit record hold.
	if err := db1.RecordFailedDeploy(ctx, "svc-sup", "ref-sup", "ignored second reason", "req-ignored", tSup.Add(time.Minute)); err != nil {
		t.Fatalf("RecordFailedDeploy(duplicate): %v", err)
	}

	got1, err := db1.ListFailedDeploys(ctx, "svc-sup")
	if err != nil || len(got1) != 1 || got1[0].Reason != "operator hold reason" || got1[0].RequestID != "req-manual" || !got1[0].RecordedAt.Equal(tSup) {
		t.Fatalf("db1 holds = (%+v, %v), want operator hold reason at %s", got1, err, tSup)
	}

	db2, err := store.OpenSQLite(ctx, filepath.Join(dir, "db2.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if _, err := db2.Reconcile(ctx, nil, tSup.Add(2*time.Minute)); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	got2, err := db2.ListFailedDeploys(ctx, "svc-sup")
	if err != nil || len(got2) != 1 || got2[0].Reason != "operator hold reason" || got2[0].RequestID != "req-manual" || !got2[0].RecordedAt.Equal(tSup) {
		t.Fatalf("db2 holds = (%+v, %v), want operator hold reason at %s", got2, err, tSup)
	}
}

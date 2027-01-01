package wal_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestHoldEventsValidationAndReconciliation(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	l, err := wal.Open(filepath.Join(t.TempDir(), "holds.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()

	// Validation guards.
	for _, bad := range []wal.Event{
		{Time: t0, Kind: wal.EventRecordHold, TargetKey: "svc", DeployRef: "ref-1"},
		{Time: t0, Kind: wal.EventRecordHold, TargetKey: "svc", Reason: "rb"},
		{Time: t0, Kind: wal.EventRecordHold, TargetKey: "svc", DeployRef: "ref-1", Reason: "rb", State: contract.StateFailed},
		{Time: t0, Kind: wal.EventClearHold, RequestID: "req-1", TargetKey: "svc", DeployRef: "ref-1"},
		{Time: t0, Kind: wal.EventClearHold, TargetKey: "svc", DeployRef: "ref-1", Reason: "nope"},
	} {
		if _, err := l.Append(ctx, bad); !errors.Is(err, wal.ErrInvalidEvent) {
			t.Fatalf("Append(%+v) err = %v, want ErrInvalidEvent", bad, err)
		}
	}

	// Terminal latch -> clear -> re-record -> manual hold without request_id.
	if _, err := l.Append(ctx, wal.Event{
		Time: t0, Kind: wal.EventTerminal, RequestID: "req-1",
		State: contract.StateFailed, Outcome: contract.OutcomeOK,
		TargetKey: "svc-a", DeployRef: "ref-1", LatchFailedDeploy: true, Reason: "boom",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, wal.Event{
		Time: t0.Add(time.Second), Kind: wal.EventClearHold,
		TargetKey: "svc-a", DeployRef: "ref-1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, wal.Event{
		Time: t0.Add(2 * time.Second), Kind: wal.EventRecordHold,
		TargetKey: "svc-b", DeployRef: "ref-2", Reason: "manual rollback",
	}); err != nil {
		t.Fatal(err)
	}
	// Duplicate record keeps original reason and timestamp.
	if _, err := l.Append(ctx, wal.Event{
		Time: t0.Add(3 * time.Second), Kind: wal.EventRecordHold,
		TargetKey: "svc-b", DeployRef: "ref-2", Reason: "ignored reason",
	}); err != nil {
		t.Fatal(err)
	}

	events := l.Events()
	if _, err := wal.PlanReconciliation(events, nil, nil); err != nil {
		t.Fatalf("PlanReconciliation should accept hold events: %v", err)
	}

	if hs, seen := wal.FoldHoldState(events, "svc-a", "ref-1", map[string]bool{"req-1": true}); !seen || hs.Held {
		t.Fatalf("FoldHoldState(svc-a, ref-1) = (%+v, %t), want (held=false, seen=true)", hs, seen)
	}
	if hs, seen := wal.FoldHoldState(events, "svc-b", "ref-2", nil); !seen || !hs.Held {
		t.Fatalf("FoldHoldState(svc-b, ref-2) = (%+v, %t), want (held=true, seen=true)", hs, seen)
	}

	// Metadata mismatch on an existing hold emits a repair HoldAction.
	actions, err := wal.PlanHoldReconciliation(events, []wal.DBHold{
		{TargetKey: "svc-a", Ref: "ref-1", Reason: "old", RecordedAt: t0},
		{TargetKey: "svc-b", Ref: "ref-2", Reason: "stale reason", RequestID: "old-req", RecordedAt: t0},
		{TargetKey: "legacy", Ref: "ref-old", Reason: "legacy", RecordedAt: t0},
	}, map[string]bool{"req-1": true})
	if err != nil {
		t.Fatalf("PlanHoldReconciliation: %v", err)
	}
	if len(actions) != 2 {
		t.Fatalf("actions = %+v, want 2 (clear svc-a/ref-1, repair svc-b/ref-2)", actions)
	}
	if actions[0].TargetKey != "svc-a" || actions[0].DeployRef != "ref-1" || actions[0].Hold {
		t.Fatalf("actions[0] = %+v, want clear svc-a/ref-1", actions[0])
	}
	if actions[1].TargetKey != "svc-b" || actions[1].DeployRef != "ref-2" || !actions[1].Hold || actions[1].Reason != "manual rollback" || actions[1].RequestID != "" || !actions[1].RecordedAt.Equal(t0.Add(2*time.Second)) {
		t.Fatalf("actions[1] = %+v, want repair svc-b/ref-2 manual rollback at %s", actions[1], t0.Add(2*time.Second))
	}

	// Historical terminal latch without EventClearHold or pending status must not resurrect a cleared hold.
	histLog, err := wal.Open(filepath.Join(t.TempDir(), "hist.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = histLog.Close() }()
	if _, err := histLog.Append(ctx, wal.Event{
		Time: t0, Kind: wal.EventTerminal, RequestID: "req-hist",
		State: contract.StateFailed, Outcome: contract.OutcomeOK,
		TargetKey: "svc-h", DeployRef: "ref-h", LatchFailedDeploy: true, Reason: "historical boom",
	}); err != nil {
		t.Fatal(err)
	}
	if hs, seen := wal.FoldHoldState(histLog.Events(), "svc-h", "ref-h", nil); seen || hs.Held {
		t.Fatalf("FoldHoldState(historical) = (%+v, %t), want (false, false)", hs, seen)
	}
	if got, err := wal.PlanHoldReconciliation(histLog.Events(), nil, nil); err != nil || len(got) != 0 {
		t.Fatalf("PlanHoldReconciliation(historical, nil db) = (%+v, %v), want empty", got, err)
	}
	if got, err := wal.PlanHoldReconciliation(histLog.Events(), nil, map[string]bool{"req-hist": true}); err != nil || len(got) != 1 || !got[0].Hold || !got[0].RecordedAt.Equal(t0) {
		t.Fatalf("PlanHoldReconciliation(pending) = (%+v, %v), want 1 hold at %s", got, err, t0)
	}
}

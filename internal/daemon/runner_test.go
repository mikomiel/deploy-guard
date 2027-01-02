package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/delivery"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestDeliveryStatusPartialHostsAndShadowManual(t *testing.T) {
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

	// Enqueue a deploy partial with both host: and non-host resources.
	p1, err := s.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "partial-hosts-1", Operation: "deploy", TargetKey: "svc-partial",
		DeployRef: "1111111111111111111111111111111111111111", Class: contract.ClassDeploy,
		Resources: []string{"service:web", "host:alpha.example.test", "host:beta.example.test"}, Now: t0,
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
		UnresolvedPlans: []string{"plan-1"}, Now: t0.Add(3 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	reader := &daemonAPIReader{
		coord: &Coordinator{store: s, healthy: true, nowFn: time.Now},
		targets: []config.TargetConfig{
			{
				Name:    "svc-shadow",
				Mode:    config.TargetModeShadow,
				Trigger: &config.TriggerConfig{Kind: config.TriggerKindPeriodicPlan, Interval: "5m"},
			},
			{
				Name: "svc-partial",
				Mode: config.TargetModeExecute,
			},
		},
	}
	doc, err := reader.DeliveryStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := delivery.ValidateDocument(doc, time.Now().UTC()); err != nil {
		t.Fatalf("ValidateDocument failed: %v", err)
	}
	sh := doc.Targets["svc-shadow"]
	if sh.Automation.Mode != delivery.AutomationManual || sh.Automation.TimerEnabled == nil || *sh.Automation.TimerEnabled ||
		sh.Automation.TimerActive == nil || *sh.Automation.TimerActive {
		t.Fatalf("shadow target automation = %+v, want manual with timer false/false", sh.Automation)
	}
	pt := doc.Targets["svc-partial"]
	if !slices.Equal(pt.IncompleteHosts, []string{"alpha.example.test", "beta.example.test"}) {
		t.Fatalf("incomplete_hosts = %+v, want [alpha.example.test beta.example.test]", pt.IncompleteHosts)
	}
	if doc.OK {
		t.Fatalf("expected doc.OK=false with unresolved partial target, got true")
	}
}

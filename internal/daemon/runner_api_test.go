package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestDeliveryStatusIncompleteHostsOnlyHostResources(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "events.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "state.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	target := config.TargetConfig{
		Name:          "svc-partial",
		Mode:          config.TargetModeExecute,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/p",
		Resources:     []string{"host:app-01.example.test", "service:api"},
	}
	res, err := NewConfigResolver([]config.TargetConfig{target})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := New(Config{
		Store: st, WAL: w, Backend: &noOpBackend{}, Resolver: res,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	enq, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy",
		TargetKey: target.Name, DeployRef: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Class: contract.ClassDeploy, Resources: target.Resources, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkStarted(ctx, enq.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Complete(ctx, store.CompleteInput{
		RequestID: enq.Request.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK,
		UnresolvedPlans: []string{"plan-1"}, Now: now,
	}); err != nil {
		t.Fatal(err)
	}
	reader := &daemonAPIReader{coord: coord, targets: []config.TargetConfig{target}}
	doc, err := reader.DeliveryStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := doc.Targets[target.Name].IncompleteHosts
	want := []string{"app-01.example.test"}
	if !slices.Equal(got, want) {
		t.Fatalf("IncompleteHosts = %v, want %v", got, want)
	}
}

type noOpBackend struct{}

func (noOpBackend) Start(context.Context, string, scope.ExecSpec, driver.Request) (ScopeHandle, error) {
	return nil, nil
}
func (noOpBackend) ListLive(context.Context) (map[string]bool, error) { return nil, nil }
func (noOpBackend) Reattach(context.Context, string) (ScopeHandle, bool, error) {
	return nil, false, nil
}
func (noOpBackend) Stop(context.Context, string) error { return nil }

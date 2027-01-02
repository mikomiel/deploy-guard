package daemon_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/forge"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

type fakeForge struct {
	head       forge.BranchHead
	headErr    error
	summary    forge.CheckSummary
	summaryErr error
	commits    []forge.CommitInfo
	commitsErr error
}

func (f *fakeForge) BranchHead(context.Context, string) (forge.BranchHead, error) {
	return f.head, f.headErr
}
func (f *fakeForge) Commits(context.Context, string, int) ([]forge.CommitInfo, error) {
	return f.commits, f.commitsErr
}
func (f *fakeForge) CheckVerdict(context.Context, string) (forge.CheckSummary, error) {
	return f.summary, f.summaryErr
}

type fakePlanDriver struct {
	resp driver.Response
	err  error
}

func (d *fakePlanDriver) Plan(context.Context, driver.Request) (driver.Response, error) {
	return d.resp, d.err
}
func (d *fakePlanDriver) Run(context.Context, driver.Request) (driver.Response, error) {
	return driver.Response{}, errors.New("unexpected run")
}
func (d *fakePlanDriver) Observe(context.Context, driver.Request) (driver.Response, error) {
	return driver.Response{}, errors.New("unexpected observe")
}
func (d *fakePlanDriver) Stop(context.Context, driver.Request) (driver.Response, error) {
	return driver.Response{}, errors.New("unexpected stop")
}

func openTestStoreAndWAL(t *testing.T, dir string) (*store.Store, *wal.Log) {
	t.Helper()
	w, err := wal.Open(filepath.Join(dir, "t.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(context.Background(), filepath.Join(dir, "t.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, w
}

func TestTriggerRunnerForgePollRequiredChecksSettleAndRetry(t *testing.T) {
	const sha = "1111111111111111111111111111111111111111"
	const oldSHA = "2222222222222222222222222222222222222222"
	dir := t.TempDir()
	st, _ := openTestStoreAndWAL(t, dir)
	ctx := context.Background()
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

	target := config.TargetConfig{
		Name:          "svc-forge",
		DriverCommand: "/usr/libexec/deploy-guard/drivers/svc",
		Resources:     []string{"host:a.example.test"},
		Trigger: &config.TriggerConfig{
			Kind:     config.TriggerKindForgePoll,
			Interval: "1m",
			Forge: &config.ForgeConfig{
				Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main",
				SettleSeconds: 300, MaxDelaySeconds: 600,
			},
		},
	}

	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: sha, RequiredChecks: []string{"build"}},
		summary: forge.CheckSummary{Ref: sha, Verdict: contract.VerdictPass, Checks: []forge.CheckContext{{Name: "lint", Verdict: contract.VerdictPass}}},
		commits: []forge.CommitInfo{
			{SHA: sha, CommittedAt: now.Add(-10 * time.Second)},
			{SHA: oldSHA, CommittedAt: now.Add(-700 * time.Second)},
		},
	}
	mkRunner := func(enq *store.Store) *daemon.TriggerRunner {
		t.Helper()
		tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets:      []config.TargetConfig{target},
			Enqueuer:     enq,
			StateStore:   enq,
			PlanStore:    enq,
			ForgeFactory: func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
			Now:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}

	// Missing required check defers even when optional lint passes.
	rec, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("missing required check = (%+v, %v), want defer", rec, err)
	}

	// Required check passing, but missing settle commits defers (fail closed).
	ff.summary.Checks = append(ff.summary.Checks, forge.CheckContext{Name: "build", Verdict: contract.VerdictPass})
	savedCommits := ff.commits
	ff.commits = nil
	rec, err = mkRunner(st).PollOnce(ctx, target)
	if err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("missing settle commits = (%+v, %v), want defer+err", rec, err)
	}

	// Oldest undeployed commit older than max_delay triggers cap and enqueues even though head is fresh.
	ff.commits = savedCommits
	rec1, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("capped settle poll = (%+v, %v), want enqueue", rec1, err)
	}
	// Repeating same head skips.
	rec2, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec2.Decision != daemon.DecisionSkip {
		t.Fatalf("repeat poll = (%+v, %v), want skip", rec2, err)
	}
	// Changing resources under same SHA surfaces conflict error instead of skipping.
	changed := target
	changed.Resources = []string{"host:b.example.test"}
	recConflict, err := mkRunner(st).PollOnce(ctx, changed)
	if !errors.Is(err, store.ErrIdempotencyConflict) || recConflict.Decision != daemon.DecisionDefer {
		t.Fatalf("idempotency conflict = (%+v, %v), want defer+ErrIdempotencyConflict", recConflict, err)
	}

	// Partial terminal outcome allows same-SHA retry on the next poll.
	claimed, err := st.ClaimNext(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkStarted(ctx, claimed.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Complete(ctx, store.CompleteInput{
		RequestID: claimed.Request.ID, State: contract.StatePartial, Outcome: contract.OutcomeOK,
		UnresolvedPlans: []string{"host:opt.example.test"}, Reason: "optional host down", Now: now,
	}); err != nil {
		t.Fatal(err)
	}
	recRetry, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || recRetry.Decision != daemon.DecisionEnqueue {
		t.Fatalf("retry after partial = (%+v, %v), want enqueue", recRetry, err)
	}
}

func TestTriggerRunnerPeriodicPlanResourcesPersistAndResolve(t *testing.T) {
	dir := t.TempDir()
	st, _ := openTestStoreAndWAL(t, dir)
	ctx := context.Background()
	now := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

	target := config.TargetConfig{
		Name:          "svc-plan",
		DriverCommand: "/usr/libexec/deploy-guard/drivers/plan",
		Resources:     []string{"host:p.example.test"},
		Trigger: &config.TriggerConfig{
			Kind:     config.TriggerKindPeriodicPlan,
			Interval: "5m",
		},
	}

	drv := &fakePlanDriver{}
	mkRunner := func() *daemon.TriggerRunner {
		t.Helper()
		tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets:       []config.TargetConfig{target},
			Enqueuer:      st,
			StateStore:    st,
			PlanStore:     st,
			PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
			Now:           func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}

	// Explicit empty stages skips without enqueuing.
	drv.resp = driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-plan",
		Outcome: contract.OutcomeOK, Stages: []driver.StageSpec{},
	}
	if rec, err := mkRunner().PollOnce(ctx, target); err != nil || rec.Decision != daemon.DecisionSkip {
		t.Fatalf("empty stages = (%+v, %v), want skip", rec, err)
	}
	// Absent/nil stages or driver error defers with error.
	drv.resp.Stages = nil
	if rec, err := mkRunner().PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("nil stages = (%+v, %v), want defer+err", rec, err)
	}
	drv.err = errors.New("boom")
	if rec, err := mkRunner().PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("driver err = (%+v, %v), want defer+err", rec, err)
	}

	// Non-empty plan includes top-level and stage resources, persists plan, and resolves them for Run.
	drv.err = nil
	drv.resp = driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-plan",
		Outcome:   contract.OutcomeOK,
		Resources: []string{"host:top.example.test"},
		Pins:      map[string]string{"src-a": "aaa"},
		Stages:    []driver.StageSpec{{ID: "publish", Name: "publish", Resources: []string{"host:stage.example.test"}}},
	}
	rec1, err := mkRunner().PollOnce(ctx, target)
	if err != nil || rec1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("first plan = (%+v, %v), want enqueue", rec1, err)
	}
	q, err := st.ListQueue(ctx)
	if err != nil || len(q) != 1 {
		t.Fatalf("queue = (%+v, %v), want 1", q, err)
	}
	wantRes := []string{"host:p.example.test", "host:stage.example.test", "host:top.example.test"}
	if !slices.Equal(q[0].Resources, wantRes) {
		t.Fatalf("enqueued Resources = %v, want %v", q[0].Resources, wantRes)
	}

	resolver, err := daemon.NewConfigResolver([]config.TargetConfig{target})
	if err != nil {
		t.Fatal(err)
	}
	resolver.SetPlanStore(st)
	spec, err := resolver.Resolve(ctx, q[0])
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if spec.DriverReq.Pins["src-a"] != "aaa" || !slices.Equal(spec.DriverReq.Resources, wantRes) {
		t.Fatalf("resolved spec pins=%v resources=%v", spec.DriverReq.Pins, spec.DriverReq.Resources)
	}

	// Unchanged plan skips; changed top-level resource enqueues a new request.
	if rec, err := mkRunner().PollOnce(ctx, target); err != nil || rec.Decision != daemon.DecisionSkip {
		t.Fatalf("unchanged plan = (%+v, %v), want skip", rec, err)
	}
	drv.resp.Resources = []string{"host:top2.example.test"}
	if rec, err := mkRunner().PollOnce(ctx, target); err != nil || rec.Decision != daemon.DecisionEnqueue {
		t.Fatalf("changed resource plan = (%+v, %v), want enqueue", rec, err)
	}
}

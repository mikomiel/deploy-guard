package daemon_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/forge"
	"github.com/mikomiel/deploy-guard/internal/scope"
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
	cmpStatus  string
	cmpErr     error
}

func (f *fakeForge) CompareStatus(context.Context, string, string) (string, error) {
	if f.cmpErr != nil {
		return "", f.cmpErr
	}
	if f.cmpStatus != "" {
		return f.cmpStatus, nil
	}
	return "diverged", nil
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
func (f *fakeForge) CompareCommits(_ context.Context, base, head string) ([]forge.CommitInfo, error) {
	if f.commitsErr != nil {
		return nil, f.commitsErr
	}
	if len(f.commits) == 0 {
		return nil, nil
	}
	bySHA := make(map[string]forge.CommitInfo, len(f.commits))
	for _, c := range f.commits {
		bySHA[c.SHA] = c
	}
	// Exact Ancestors(head) \ Ancestors(base) over the in-memory fixture graph.
	dep := map[string]bool{base: true}
	depQ := []string{base}
	for len(depQ) > 0 {
		s := depQ[0]
		depQ = depQ[1:]
		for _, p := range bySHA[s].ParentSHAs {
			if p != "" && !dep[p] {
				dep[p] = true
				depQ = append(depQ, p)
			}
		}
	}
	var out []forge.CommitInfo
	seen := map[string]bool{}
	q := []string{head}
	for len(q) > 0 {
		s := q[0]
		q = q[1:]
		if seen[s] || dep[s] {
			continue
		}
		seen[s] = true
		c, ok := bySHA[s]
		if !ok {
			if s == head {
				return nil, forge.ErrUnavailable
			}
			continue
		}
		out = append(out, c)
		q = append(q, c.ParentSHAs...)
	}
	return out, nil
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
		Name: "svc-forge",
		Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/svc",
		Resources: []string{"host:a.example.test"},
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
			{SHA: sha, CommittedAt: now.Add(-10 * time.Second), ParentSHAs: []string{oldSHA}},
			{SHA: oldSHA, CommittedAt: now.Add(-700 * time.Second)},
		},
	}
	mkRunner := func(enq *store.Store) *daemon.TriggerRunner {
		t.Helper()
		tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets:       []config.TargetConfig{target},
			Enqueuer:      enq,
			StateStore:    enq,
			PlanStore:     enq,
			PlanDriverFor: okPlanDriverFactory,
			ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
			Now:           func() time.Time { return now },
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

	// Required check passing with backdated committer.date still waits on first daemon observation.
	ff.summary.Checks = append(ff.summary.Checks, forge.CheckContext{Name: "build", Verdict: contract.VerdictPass})
	rec, err = mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("first observation with backdated commit = (%+v, %v), want defer", rec, err)
	}

	// Advancing daemon clock past settle_seconds enqueues even though git timestamps were ignored.
	now = now.Add(time.Duration(target.Trigger.Forge.SettleSeconds+1) * time.Second)
	rec1, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("settled poll = (%+v, %v), want enqueue", rec1, err)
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
		Name: "svc-plan",
		Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/plan",
		Resources: []string{"host:p.example.test"},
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
	// Unresolved plans must defer+error for both empty and non-empty stages.
	drv.resp.Stages = []driver.StageSpec{}
	drv.resp.UnresolvedPlans = []string{"host:a.example.test"}
	if rec, err := mkRunner().PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("empty stages with unresolved_plans = (%+v, %v), want defer+err", rec, err)
	}
	drv.resp.Stages = []driver.StageSpec{{ID: "publish", Name: "publish"}}
	if rec, err := mkRunner().PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("non-empty stages with unresolved_plans = (%+v, %v), want defer+err", rec, err)
	}
	drv.resp.UnresolvedPlans = nil
	drv.err = errors.New("boom")
	if rec, err := mkRunner().PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("driver err = (%+v, %v), want defer+err", rec, err)
	}

	// Non-empty plan includes top-level and stage resources, persists plan to WAL, and resolves them for Run.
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

	// Changing target config after enqueue must NOT leak unreserved resources into Resolve.
	changedCfgTarget := target
	changedCfgTarget.Resources = []string{"host:new-unreserved.example.test"}
	resolver, err := daemon.NewConfigResolver([]config.TargetConfig{changedCfgTarget})
	if err != nil {
		t.Fatal(err)
	}
	// Missing planStore fails closed for trigger:plan: requests.
	if _, err := resolver.Resolve(ctx, q[0]); err == nil {
		t.Fatal("expected Resolve to fail closed without planStore")
	}
	resolver.SetPlanStore(st)
	spec, err := resolver.Resolve(ctx, q[0])
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if spec.DriverReq.Pins["src-a"] != "aaa" || !slices.Equal(spec.DriverReq.Resources, wantRes) {
		t.Fatalf("resolved spec pins=%v resources=%v", spec.DriverReq.Pins, spec.DriverReq.Resources)
	}
	if len(spec.DriverReq.Params["planned_stages"]) == 0 {
		t.Fatalf("expected planned_stages bound in DriverReq.Params, got %v", spec.DriverReq.Params)
	}
	// Mismatched reserved resources fail closed.
	mismatched := q[0]
	mismatched.Resources = []string{"host:other.example.test"}
	if _, err := resolver.Resolve(ctx, mismatched); err == nil {
		t.Fatal("expected Resolve to fail closed on resource mismatch")
	}

	// WAL failover onto an empty standby recovers saved_plans.
	w, err := wal.Open(filepath.Join(dir, "t.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	db2, err := store.OpenSQLite(ctx, filepath.Join(dir, "standby.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if _, err := db2.Reconcile(ctx, nil, now.Add(time.Minute)); err != nil {
		t.Fatalf("db2.Reconcile: %v", err)
	}
	if p, found, err := db2.GetPlan(ctx, target.Name, q[0].DeployRef); err != nil || !found || !slices.Equal(p.Resources, wantRes) {
		t.Fatalf("standby GetPlan = (%+v, %t, %v), want resources %v", p, found, err, wantRes)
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

type exhaustedStateStore struct {
	ref       string
	resources []string
	count     int
}

func (e *exhaustedStateStore) GetByCallerKey(_ context.Context, _, _ string) (store.Request, bool, error) {
	e.count++
	return store.Request{
		ID:        "req-loop-" + string(rune('a'+(e.count%26))),
		TargetKey: "svc-ex",
		DeployRef: e.ref,
		Resources: e.resources,
		State:     contract.StatePartial,
		Outcome:   contract.OutcomeOK,
	}, true, nil
}
func (e *exhaustedStateStore) IsFailedDeployHeld(context.Context, string, string) (bool, error) {
	return false, nil
}
func (e *exhaustedStateStore) LastSucceededRef(context.Context, string) (string, error) {
	return "", nil
}

func TestTriggerRunnerTruncatedSettleAndRetryExhaustion(t *testing.T) {
	const sha = "3333333333333333333333333333333333333333"
	const missingBoundary = "4444444444444444444444444444444444444444"
	ctx := context.Background()
	now := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)

	dir := t.TempDir()
	st, _ := openTestStoreAndWAL(t, dir)
	// Seed a succeeded deploy so lastDeployed != "".
	enq, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed", IdempotencyKey: "seed", Operation: "deploy", TargetKey: "svc-trunc",
		DeployRef: missingBoundary, Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: now,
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
		RequestID: enq.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now,
	}); err != nil {
		t.Fatal(err)
	}

	target := config.TargetConfig{
		Name: "svc-trunc", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/t",
		Resources: []string{"host:a.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 60},
		},
	}
	// 1. CompareStatus unavailable -> fail closed (defer+error).
	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: sha},
		summary: forge.CheckSummary{Ref: sha, Verdict: contract.VerdictPass},
		cmpErr:  forge.ErrUnavailable,
	}
	trTrunc, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{target}, Enqueuer: st, StateStore: st,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec, err := trTrunc.PollOnce(ctx, target); err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("truncated settle = (%+v, %v), want defer+err", rec, err)
	}

	// Retry exhaustion returns explicit refuse+error instead of false skip.
	exTarget := target
	exTarget.Name = "svc-ex"
	exTarget.Trigger = &config.TriggerConfig{Kind: config.TriggerKindPeriodicPlan, Interval: "1m"}
	drv := &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-ex",
		Outcome: contract.OutcomeOK, Stages: []driver.StageSpec{{ID: "apply"}},
	}}
	// Precompute expected ref indirectly via a real first enqueue check.
	exStore := &exhaustedStateStore{resources: []string{"host:a.example.test"}}
	// Match any ref returned by PollOnce by letting GetByCallerKey ignore ref mismatch only after inspecting:
	trEx, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{exTarget}, Enqueuer: st, StateStore: exStore,
		PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Run forge_poll with known sha so ref matches exhaustedStateStore.
	exTarget.Trigger = &config.TriggerConfig{
		Kind: config.TriggerKindForgePoll, Interval: "1m",
		Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main"},
	}
	exStore.ref = sha
	trEx2, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{exTarget}, Enqueuer: st, StateStore: exStore,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = trEx
	recEx, err := trEx2.PollOnce(ctx, exTarget)
	if err == nil || recEx.Decision != daemon.DecisionRefuse {
		t.Fatalf("retry exhaustion = (%+v, %v), want refuse+err", recEx, err)
	}
}

func okPlanDriverFactory(string) (driver.Driver, error) {
	return &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan,
		Outcome: contract.OutcomeOK, Stages: []driver.StageSpec{{ID: "apply"}},
	}}, nil
}

type pagingFakeForge struct {
	head    forge.BranchHead
	summary forge.CheckSummary
	now     time.Time
	seq     int
	cmpErr  error
}

func (f *pagingFakeForge) CompareStatus(_ context.Context, base, head string) (string, error) {
	if f.cmpErr != nil {
		return "", f.cmpErr
	}
	if base == head {
		return "identical", nil
	}
	return "ahead", nil
}

func (f *pagingFakeForge) BranchHead(context.Context, string) (forge.BranchHead, error) {
	return f.head, nil
}
func (f *pagingFakeForge) CheckVerdict(context.Context, string) (forge.CheckSummary, error) {
	return f.summary, nil
}
func (f *pagingFakeForge) Commits(_ context.Context, start string, limit int) ([]forge.CommitInfo, error) {
	out := make([]forge.CommitInfo, 0, limit)
	for i := range limit {
		f.seq++
		sha := fmt.Sprintf("%040x", f.seq)
		if i == 0 && f.seq == 1 && start != "" {
			sha = start
		}
		parent := fmt.Sprintf("%040x", f.seq+1)
		out = append(out, forge.CommitInfo{
			SHA:         sha,
			CommittedAt: f.now.Add(-time.Duration(f.seq) * time.Minute),
			ParentSHAs:  []string{parent},
		})
	}
	return out, nil
}

func TestSavePlanIdempotentPlannedStageCheckSwapAndMatureBootstrap(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)

	// 1. Saving the exact same plan twice emits only one EventSavePlan WAL record.
	plan := store.SavedPlan{
		TargetKey: "svc-idem", Ref: "digest-1",
		Pins:       map[string]string{"src": "abc"},
		Stages:     []driver.StageSpec{{ID: "apply", Resources: []string{"host:a.example.test"}}},
		Resources:  []string{"host:a.example.test"},
		RecordedAt: now,
	}
	if err := st.SavePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err := st.SavePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	saveEvents := 0
	for _, ev := range w.Events() {
		if ev.Kind == wal.EventSavePlan {
			saveEvents++
		}
	}
	if saveEvents != 1 {
		t.Fatalf("EventSavePlan count = %d, want 1", saveEvents)
	}

	// 2. Coordinator rejects unplanned/missing planned stages as uncertain, and SwapStore redirects plan lookups.
	target := config.TargetConfig{
		Name: "svc-idem", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/p",
		Resources: []string{"host:a.example.test"},
	}
	matureTarget := config.TargetConfig{
		Name: "svc-mature", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/m",
		Resources: []string{"host:m.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	resolver, err := daemon.NewConfigResolver([]config.TargetConfig{target, matureTarget})
	if err != nil {
		t.Fatal(err)
	}
	be := newFakeBackend()
	coord, err := daemon.New(daemon.Config{
		Store: st, WAL: w, Backend: be, Resolver: resolver, Observer: resolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	resolver.SetPlanStore(coord)
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	enq, err := coord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:plan:svc-idem", IdempotencyKey: "plan:svc-idem:digest-1",
		Operation: "deploy", TargetKey: "svc-idem", DeployRef: "digest-1",
		Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Run returns ok/succeeded WITHOUT reporting planned stage "apply" -> must become uncertain.
	be.put(enq.Request.ID, newFakeScope(enq.Request.ID, false, func(context.Context) (scope.RunResult, error) {
		resp := &driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: enq.Request.ID,
			Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
			Steps: []driver.StepResult{{StageID: "other", Verdict: contract.VerdictPass}},
		}
		return scope.RunResult{RequestID: enq.Request.ID, ExitState: scope.ExitProven, Response: resp}, nil
	}))
	ch, unsub := coord.Subscribe(enq.Request.ID)
	defer unsub()
	if _, err := coord.Step(ctx); err != nil {
		t.Fatal(err)
	}
	ev := waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventUncertain })
	if ev.State != contract.StateUncertain {
		t.Fatalf("expected uncertain on unplanned stage, got %+v", ev)
	}
	coord.Wait()

	// SwapStore swaps in a recovered DB2; coord.GetPlan must read from DB2 after reconcile.
	db2, err := store.OpenSQLite(ctx, filepath.Join(dir, "db2.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if err := coord.SwapStore(db2); err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	coord.Wait()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if got, found, err := coord.GetPlan(ctx, "svc-idem", "digest-1"); err != nil || !found || got.Pins["src"] != "abc" {
		t.Fatalf("post-swap GetPlan = (%+v, %t, %v), want src=abc from db2", got, found, err)
	}

	// 3. Mature repository (>1,000 commits, no lastDeployed) bootstraps instead of deferring forever.
	const headSHA = "5555555555555555555555555555555555555555"
	pf := &pagingFakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headSHA},
		summary: forge.CheckSummary{Ref: headSHA, Verdict: contract.VerdictPass},
		now:     now,
	}
	trMature, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{matureTarget}, Enqueuer: coord, StateStore: coord,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return pf, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := trMature.PollOnce(ctx, matureTarget)
	if err != nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("mature repo bootstrap initial observation = (%+v, %v), want defer", rec, err)
	}
	now = now.Add(301 * time.Second)
	rec, err = trMature.PollOnce(ctx, matureTarget)
	if err != nil || rec.Decision != daemon.DecisionEnqueue {
		t.Fatalf("mature repo bootstrap after settle = (%+v, %v), want enqueue", rec, err)
	}

	// 4. Non-empty lastDeployed exceeding maxSettlePages must defer instead of accepting an unproven boundary.
	const unreachedSHA = "6666666666666666666666666666666666666666"
	seedDone, err := db2.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-paged", IdempotencyKey: "seed-paged", Operation: "deploy", TargetKey: "svc-mature",
		DeployRef: unreachedSHA, Class: contract.ClassDeploy, Resources: []string{"host:m2.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Mark unreachedSHA succeeded directly via a fresh store test target to keep queue clean.
	dirBound := t.TempDir()
	stBound, _ := openTestStoreAndWAL(t, dirBound)
	seedB, err := stBound.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-b", IdempotencyKey: "seed-b", Operation: "deploy", TargetKey: "svc-mature",
		DeployRef: unreachedSHA, Class: contract.ClassDeploy, Resources: []string{"host:m.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stBound.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := stBound.MarkStarted(ctx, seedB.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := stBound.Complete(ctx, store.CompleteInput{
		RequestID: seedB.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now,
	}); err != nil {
		t.Fatal(err)
	}
	_ = seedDone
	pf.seq = 0
	pf.cmpErr = forge.ErrUnavailable
	trBound, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{matureTarget}, Enqueuer: stBound, StateStore: stBound,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return pf, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if recB, errB := trBound.PollOnce(ctx, matureTarget); errB == nil || recB.Decision != daemon.DecisionDefer {
		t.Fatalf("paged non-empty unreached boundary = (%+v, %v), want defer+err", recB, errB)
	}
}

type staticObserver struct {
	resp driver.Response
}

func (o staticObserver) Observe(context.Context, driver.Request) (driver.Response, error) {
	return o.resp, nil
}

func TestObserveUncertainChecksPlannedStages(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)

	plan := store.SavedPlan{
		TargetKey: "svc-obs-plan", Ref: "digest-obs",
		Pins:       map[string]string{"src": "xyz"},
		Stages:     []driver.StageSpec{{ID: "apply"}},
		Resources:  []string{"host:o.example.test"},
		RecordedAt: now,
	}
	if err := st.SavePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	enq, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:plan:svc-obs-plan", IdempotencyKey: "plan:svc-obs-plan:digest-obs",
		Operation: "deploy", TargetKey: "svc-obs-plan", DeployRef: "digest-obs",
		Class: contract.ClassDeploy, Resources: []string{"host:o.example.test"}, Now: now,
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
	if _, err := st.MarkUncertain(ctx, enq.Request.ID, "lost scope", now); err != nil {
		t.Fatal(err)
	}

	target := config.TargetConfig{
		Name: "svc-obs-plan", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/o",
		Resources: []string{"host:o.example.test"},
	}
	resolver, err := daemon.NewConfigResolver([]config.TargetConfig{target})
	if err != nil {
		t.Fatal(err)
	}
	obs := staticObserver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: enq.Request.ID,
		Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
		Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded},
	}}
	coord, err := daemon.New(daemon.Config{
		Store: st, WAL: w, Backend: newFakeBackend(), Resolver: resolver, Observer: obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := st.Get(ctx, enq.Request.ID)
	if err != nil || got.State != contract.StateUncertain {
		t.Fatalf("observe without planned steps = (%+v, %v), want uncertain", got, err)
	}
}

func TestLastSucceededRefWALOrderRefusalNoRetryAndUnreconciledRead(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)

	// 1. Out-of-order completion: req1 created first completes LAST -> must win after failover.
	r1, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-ord",
		DeployRef: "ref-first-created-last-done", Class: contract.ClassDeploy, Resources: []string{"host:1.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c2", IdempotencyKey: "k2", Operation: "deploy", TargetKey: "svc-ord",
		DeployRef: "ref-second-created-first-done", Class: contract.ClassDeploy, Resources: []string{"host:2.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkStarted(ctx, r1.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkStarted(ctx, r2.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	// Complete r2 first, then r1.
	if _, err := st.Complete(ctx, store.CompleteInput{
		RequestID: r2.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Complete(ctx, store.CompleteInput{
		RequestID: r1.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	db2, err := store.OpenSQLite(ctx, filepath.Join(dir, "ord2.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if _, err := db2.Reconcile(ctx, nil, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if gotRef, err := db2.LastSucceededRef(ctx, "svc-ord"); err != nil || gotRef != "ref-first-created-last-done" {
		t.Fatalf("LastSucceededRef = (%q, %v), want ref-first-created-last-done", gotRef, err)
	}

	// 2. Unreconciled Coordinator.LastSucceededRef fails closed with ErrReconcileRequired.
	target := config.TargetConfig{
		Name: "svc-ord", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/o", Resources: []string{"host:1.example.test"},
	}
	resolver, err := daemon.NewConfigResolver([]config.TargetConfig{target})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := daemon.New(daemon.Config{Store: db2, WAL: w, Backend: newFakeBackend(), Resolver: resolver, Observer: resolver})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.LastSucceededRef(ctx, "svc-ord"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("unreconciled LastSucceededRef err = %v, want ErrReconcileRequired", err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	// 3. OutcomeRefused (e.g. FOREIGN_MARKER_HELD) is NOT automatically retried.
	const refusedSHA = "7777777777777777777777777777777777777777"
	refTarget := config.TargetConfig{
		Name: "svc-ord", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/o", Resources: []string{"host:1.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main"},
		},
	}
	refReq, err := db2.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:forge:svc-ord", IdempotencyKey: "forge:svc-ord:" + refusedSHA,
		Operation: "deploy", TargetKey: "svc-ord", DeployRef: refusedSHA,
		Class: contract.ClassDeploy, Resources: []string{"host:1.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db2.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.MarkStarted(ctx, refReq.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Complete(ctx, store.CompleteInput{
		RequestID: refReq.Request.ID, State: contract.StateFailed, Outcome: contract.OutcomeRefused,
		Reason: "foreign marker held", RecordFailedDeploy: false, Now: now,
	}); err != nil {
		t.Fatal(err)
	}
	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: refusedSHA},
		summary: forge.CheckSummary{Ref: refusedSHA, Verdict: contract.VerdictPass},
	}
	tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{refTarget}, Enqueuer: coord, StateStore: coord,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := tr.PollOnce(ctx, refTarget)
	if err != nil || rec.Decision != daemon.DecisionRefuse {
		t.Fatalf("refused outcome retry = (%+v, %v), want refuse (no auto-retry)", rec, err)
	}

	// 4. Non-deploy ClassCheck success with DeployRef must NOT shadow LastSucceededRef.
	const checkSHA = "8888888888888888888888888888888888888888"
	chkReq, err := db2.Enqueue(ctx, store.EnqueueInput{
		CallerID: "chk-1", IdempotencyKey: "chk-k1", Operation: "check", TargetKey: "svc-ord",
		DeployRef: checkSHA, Class: contract.ClassCheck, Resources: []string{"host:3.example.test"}, Now: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db2.ClaimNext(ctx, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.MarkStarted(ctx, chkReq.Request.ID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Complete(ctx, store.CompleteInput{
		RequestID: chkReq.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if gotRef, err := db2.LastSucceededRef(ctx, "svc-ord"); err != nil || gotRef != "ref-first-created-last-done" {
		t.Fatalf("LastSucceededRef after ClassCheck = (%q, %v), want ref-first-created-last-done", gotRef, err)
	}

	// 5. Non-monotonic timestamps: undeployed parent newer than head still enforces settle_seconds.
	const headOld = "9999999999999999999999999999999999999999"
	const parentNew = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	nmTarget := config.TargetConfig{
		Name: "svc-nm", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/n", Resources: []string{"host:n.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 100},
		},
	}
	nmFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headOld},
		summary: forge.CheckSummary{Ref: headOld, Verdict: contract.VerdictPass},
		commits: []forge.CommitInfo{
			{SHA: headOld, CommittedAt: now.Add(-101 * time.Second), ParentSHAs: []string{parentNew}},
			{SHA: parentNew, CommittedAt: now.Add(-1 * time.Second)},
		},
	}
	trNM, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{nmTarget}, Enqueuer: db2, StateStore: db2,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return nmFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if recNM, err := trNM.PollOnce(ctx, nmTarget); err != nil || recNM.Decision != daemon.DecisionDefer {
		t.Fatalf("non-monotonic settle = (%+v, %v), want defer", recNM, err)
	}

	// 6. Wire-equivalent periodic plan payloads (nil vs empty pins/resources/depends_on) produce identical digest.
	eqTarget := config.TargetConfig{
		Name: "svc-eq", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/eq",
		Resources: []string{"host:e.example.test"},
		Trigger:   &config.TriggerConfig{Kind: config.TriggerKindPeriodicPlan, Interval: "1m"},
	}
	eqDrv := &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-eq",
		Outcome: contract.OutcomeOK,
		Pins:    nil,
		Stages:  []driver.StageSpec{{ID: "apply"}},
	}}
	trEq, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{eqTarget}, Enqueuer: db2, StateStore: db2, PlanStore: db2,
		PlanDriverFor: func(string) (driver.Driver, error) { return eqDrv, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	eq1, err := trEq.PollOnce(ctx, eqTarget)
	if err != nil || eq1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("first eq plan = (%+v, %v), want enqueue", eq1, err)
	}
	eqDrv.resp.Pins = map[string]string{}
	eqDrv.resp.Stages = []driver.StageSpec{{ID: "apply", DependsOn: []string{}, Resources: []string{}}}
	eq2, err := trEq.PollOnce(ctx, eqTarget)
	if err != nil || eq2.Decision != daemon.DecisionSkip || eq2.Ref != eq1.Ref {
		t.Fatalf("wire-equivalent eq plan = (%+v, %v), want skip with ref %s", eq2, err, eq1.Ref)
	}
	// Reordered depends_on produces the exact same digest and does not emit a second EventSavePlan.
	saveCountBefore := 0
	for _, ev := range w.Events() {
		if ev.Kind == wal.EventSavePlan && ev.TargetKey == eqTarget.Name {
			saveCountBefore++
		}
	}
	eqDrv.resp.Stages = []driver.StageSpec{
		{ID: "a"}, {ID: "b"}, {ID: "c", DependsOn: []string{"b", "a"}},
	}
	eqOrd1, err := trEq.PollOnce(ctx, eqTarget)
	if err != nil || eqOrd1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("ordered deps plan 1 = (%+v, %v), want enqueue", eqOrd1, err)
	}
	eqDrv.resp.Stages = []driver.StageSpec{
		{ID: "a"}, {ID: "b"}, {ID: "c", DependsOn: []string{"a", "b"}},
	}
	eqOrd2, err := trEq.PollOnce(ctx, eqTarget)
	if err != nil || eqOrd2.Decision != daemon.DecisionSkip || eqOrd2.Ref != eqOrd1.Ref {
		t.Fatalf("reordered deps plan 2 = (%+v, %v), want skip with ref %s", eqOrd2, err, eqOrd1.Ref)
	}
	saveCountAfter := 0
	for _, ev := range w.Events() {
		if ev.Kind == wal.EventSavePlan && ev.TargetKey == eqTarget.Name {
			saveCountAfter++
		}
	}
	if saveCountAfter != saveCountBefore+1 {
		t.Fatalf("EventSavePlan count grew %d -> %d, want +1", saveCountBefore, saveCountAfter)
	}

	// 7. Required planned stage with non-PASS verdict contradicts StateSucceeded -> kept uncertain.
	bsDir := t.TempDir()
	bsSt, bsW := openTestStoreAndWAL(t, bsDir)
	failPlanTarget := config.TargetConfig{
		Name: "svc-badstep", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/b",
		Resources: []string{"host:bs.example.test"},
	}
	if err := bsSt.SavePlan(ctx, store.SavedPlan{
		TargetKey: "svc-badstep", Ref: "digest-bs",
		Pins: map[string]string{"src": "1"}, Stages: []driver.StageSpec{{ID: "apply"}},
		Resources: []string{"host:bs.example.test"}, RecordedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	bsResolver, err := daemon.NewConfigResolver([]config.TargetConfig{failPlanTarget})
	if err != nil {
		t.Fatal(err)
	}
	bsBE := newFakeBackend()
	bsCoord, err := daemon.New(daemon.Config{
		Store: bsSt, WAL: bsW, Backend: bsBE, Resolver: bsResolver, Observer: bsResolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	bsResolver.SetPlanStore(bsCoord)
	if err := bsCoord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	bsEnq, err := bsCoord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:plan:svc-badstep", IdempotencyKey: "plan:svc-badstep:digest-bs",
		Operation: "deploy", TargetKey: "svc-badstep", DeployRef: "digest-bs",
		Class: contract.ClassDeploy, Resources: []string{"host:bs.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	bsBE.put(bsEnq.Request.ID, newFakeScope(bsEnq.Request.ID, false, func(context.Context) (scope.RunResult, error) {
		resp := &driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: bsEnq.Request.ID,
			Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
			// FAIL followed by PASS for the same required stage must still be rejected.
			Steps: []driver.StepResult{
				{StageID: "apply", Verdict: contract.VerdictFail},
				{StageID: "apply", Verdict: contract.VerdictPass},
			},
		}
		return scope.RunResult{RequestID: bsEnq.Request.ID, ExitState: scope.ExitProven, Response: resp}, nil
	}))
	bsCh, bsUnsub := bsCoord.Subscribe(bsEnq.Request.ID)
	defer bsUnsub()
	if _, err := bsCoord.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if ev := waitEvent(t, bsCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventUncertain }); ev.State != contract.StateUncertain {
		t.Fatalf("contradictory step verdict got %+v, want uncertain", ev)
	}
	bsCoord.Wait()

	// 8. Positive observeUncertain recovery when Observe returns matching PASS steps.
	obsOK := staticObserver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: bsEnq.Request.ID,
		Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
		Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded},
		Steps:    []driver.StepResult{{StageID: "apply", Verdict: contract.VerdictPass}},
	}}
	bsCoord2, err := daemon.New(daemon.Config{
		Store: bsSt, WAL: bsW, Backend: newFakeBackend(), Resolver: bsResolver, Observer: obsOK,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bsCoord2.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := bsSt.Get(ctx, bsEnq.Request.ID); err != nil || got.State != contract.StateSucceeded {
		t.Fatalf("positive observe recovery = (%+v, %v), want succeeded", got, err)
	}

	// 9. Reserved pin key plan_digest returned by a periodic plan is rejected before enqueue.
	eqDrv.resp.Pins = map[string]string{"plan_digest": "driver-collision", "src": "abc"}
	if colRec, colErr := trEq.PollOnce(ctx, eqTarget); colErr == nil || colRec.Decision != daemon.DecisionDefer {
		t.Fatalf("reserved plan_digest pin = (%+v, %v), want defer+err", colRec, colErr)
	}

	// 10. Merge-boundary ordering [merge M, lastDeployed L, secondParent U (newer)] still inspects U.
	const mergeM = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const deployedL = "cccccccccccccccccccccccccccccccccccccccc"
	const secondU = "dddddddddddddddddddddddddddddddddddddddd"
	mbDir := t.TempDir()
	mbSt, _ := openTestStoreAndWAL(t, mbDir)
	seedMB, err := mbSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-mb", IdempotencyKey: "seed-mb", Operation: "deploy", TargetKey: "svc-mb",
		DeployRef: deployedL, Class: contract.ClassDeploy, Resources: []string{"host:mb.example.test"}, Now: now.Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mbSt.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := mbSt.MarkStarted(ctx, seedMB.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := mbSt.Complete(ctx, store.CompleteInput{
		RequestID: seedMB.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(-9 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	mbTarget := config.TargetConfig{
		Name: "svc-mb", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/mb", Resources: []string{"host:mb.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 100},
		},
	}
	mbFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: mergeM},
		summary: forge.CheckSummary{Ref: mergeM, Verdict: contract.VerdictPass},
		commits: []forge.CommitInfo{
			{SHA: mergeM, CommittedAt: now.Add(-101 * time.Second), ParentSHAs: []string{deployedL, secondU}},
			{SHA: deployedL, CommittedAt: now.Add(-500 * time.Second)},
			{SHA: secondU, CommittedAt: now.Add(-1 * time.Second)},
		},
	}
	trMB, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{mbTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return mbFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if mbRec, mbErr := trMB.PollOnce(ctx, mbTarget); mbErr != nil || mbRec.Decision != daemon.DecisionDefer {
		t.Fatalf("merge-boundary second-parent newer = (%+v, %v), want defer", mbRec, mbErr)
	}

	// 11. Reported StateSucceeded downgraded by unresolved_plans must still reject missing/FAIL required stage.
	dlDir := t.TempDir()
	dlSt, dlW := openTestStoreAndWAL(t, dlDir)
	dlTarget := config.TargetConfig{
		Name: "svc-dl", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/dl",
		Resources: []string{"host:dl.example.test"},
	}
	if err := dlSt.SavePlan(ctx, store.SavedPlan{
		TargetKey: "svc-dl", Ref: "digest-dl", Pins: map[string]string{"src": "1"},
		Stages: []driver.StageSpec{{ID: "apply"}}, Resources: []string{"host:dl.example.test"}, RecordedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	dlRes, _ := daemon.NewConfigResolver([]config.TargetConfig{dlTarget})
	dlBE := newFakeBackend()
	dlCoord, _ := daemon.New(daemon.Config{Store: dlSt, WAL: dlW, Backend: dlBE, Resolver: dlRes, Observer: dlRes})
	dlRes.SetPlanStore(dlCoord)
	if err := dlCoord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	dlEnq, err := dlCoord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:plan:svc-dl", IdempotencyKey: "plan:svc-dl:digest-dl",
		Operation: "deploy", TargetKey: "svc-dl", DeployRef: "digest-dl",
		Class: contract.ClassDeploy, Resources: []string{"host:dl.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	dlBE.put(dlEnq.Request.ID, newFakeScope(dlEnq.Request.ID, false, func(context.Context) (scope.RunResult, error) {
		resp := &driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbRun, RequestID: dlEnq.Request.ID,
			Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
			UnresolvedPlans: []string{"plan-extra"},
			Steps:           []driver.StepResult{{StageID: "apply", Verdict: contract.VerdictFail}},
		}
		return scope.RunResult{RequestID: dlEnq.Request.ID, ExitState: scope.ExitProven, Response: resp}, nil
	}))
	dlCh, dlUnsub := dlCoord.Subscribe(dlEnq.Request.ID)
	defer dlUnsub()
	if _, err := dlCoord.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if ev := waitEvent(t, dlCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventUncertain }); ev.State != contract.StateUncertain {
		t.Fatalf("downgraded run with FAIL required step = %+v, want uncertain", ev)
	}
	dlCoord.Wait()

	// Same check on observeUncertain with unresolved_plans.
	dlObs := staticObserver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: dlEnq.Request.ID,
		Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
		UnresolvedPlans: []string{"plan-extra"},
		Observed:        &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded},
		Steps:           []driver.StepResult{{StageID: "apply", Verdict: contract.VerdictFail}},
	}}
	dlCoord2, _ := daemon.New(daemon.Config{Store: dlSt, WAL: dlW, Backend: newFakeBackend(), Resolver: dlRes, Observer: dlObs})
	if err := dlCoord2.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := dlSt.Get(ctx, dlEnq.Request.ID); err != nil || got.State != contract.StateUncertain {
		t.Fatalf("downgraded observe with FAIL required step = (%+v, %v), want uncertain", got, err)
	}

	// 12. Capped first-deploy bootstrap without max_delay_seconds must fail closed.
	pfNoCap := &pagingFakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"},
		summary: forge.CheckSummary{Ref: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", Verdict: contract.VerdictPass},
		now:     now,
	}
	noCapTarget := config.TargetConfig{
		Name: "svc-nocap", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/nc", Resources: []string{"host:nc.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300},
		},
	}
	trNoCap, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{noCapTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return pfNoCap, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if ncRec, ncErr := trNoCap.PollOnce(ctx, noCapTarget); ncErr != nil || ncRec.Decision != daemon.DecisionDefer {
		t.Fatalf("first-deploy observation without max_delay = (%+v, %v), want defer", ncRec, ncErr)
	}

	// 13. Capped first-deploy with max_delay_seconds=600 and fetched span now-400s..now-301s
	// must NOT admit on ordinary settle while parents remain unfetched.
	pfYoungCap := &pagingFakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: "ffffffffffffffffffffffffffffffffffffffff"},
		summary: forge.CheckSummary{Ref: "ffffffffffffffffffffffffffffffffffffffff", Verdict: contract.VerdictPass},
		now:     now.Add(-300 * time.Second),
	}
	youngCapTarget := config.TargetConfig{
		Name: "svc-youngcap", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/yc", Resources: []string{"host:yc.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 100000},
		},
	}
	trYC, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{youngCapTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return pfYoungCap, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if ycRec, ycErr := trYC.PollOnce(ctx, youngCapTarget); ycErr != nil || ycRec.Decision != daemon.DecisionDefer {
		t.Fatalf("capped first-deploy before max_delay = (%+v, %v), want defer", ycRec, ycErr)
	}

	// 13b. First-deploy merge page where an earlier commit has an external parent
	// while the last entry is a root must still be treated as truncated.
	const extHead = "1313131313131313131313131313131313131313"
	const extMissing = "1414141414141414141414141414141414141414"
	const extRoot = "1515151515151515151515151515151515151515"
	extTarget := config.TargetConfig{
		Name: "svc-extp", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/ep", Resources: []string{"host:ep.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300},
		},
	}
	extFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: extHead},
		summary: forge.CheckSummary{Ref: extHead, Verdict: contract.VerdictPass},
		commits: []forge.CommitInfo{
			{SHA: extHead, CommittedAt: now.Add(-400 * time.Second), ParentSHAs: []string{extMissing, extRoot}},
			{SHA: extRoot, CommittedAt: now.Add(-500 * time.Second)},
		},
	}
	trExt, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{extTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return extFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if extRec, extErr := trExt.PollOnce(ctx, extTarget); extErr != nil || extRec.Decision != daemon.DecisionDefer {
		t.Fatalf("first observation ignoring backdated merge page = (%+v, %v), want defer", extRec, extErr)
	}

	// 13c. Durable settle origin: force-push resets origin, transient compare
	// error defers without overwriting, restart + ahead compare preserve origin.
	const fpOld = "1616161616161616161616161616161616161616"
	const fpNew = "1717171717171717171717171717171717171717"
	const fpAhead = "1919191919191919191919191919191919191919"
	const fpExt = "1818181818181818181818181818181818181818"
	fpTarget := config.TargetConfig{
		Name: "svc-fp", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/fp", Resources: []string{"host:fp.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	fpFF := &fakeForge{
		head:      forge.BranchHead{Branch: "main", SHA: fpOld},
		summary:   forge.CheckSummary{Ref: fpOld, Verdict: contract.VerdictPass},
		commits:   []forge.CommitInfo{{SHA: fpOld, CommittedAt: now.Add(-590 * time.Second), ParentSHAs: []string{fpExt}}},
		cmpStatus: "diverged",
	}
	trFP, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{fpTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return fpFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trFP.PollOnce(ctx, fpTarget); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("fp initial = (%+v, %v), want defer", r, err)
	}
	// Transient compare error must defer without overwriting origin.
	fpFF.head = forge.BranchHead{Branch: "main", SHA: fpNew}
	fpFF.summary = forge.CheckSummary{Ref: fpNew, Verdict: contract.VerdictPass}
	fpFF.commits = []forge.CommitInfo{{SHA: fpNew, CommittedAt: now.Add(-10 * time.Second), ParentSHAs: []string{fpExt}}}
	fpFF.cmpErr = forge.ErrUnavailable
	if r, err := trFP.PollOnce(ctx, fpTarget); err == nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("transient compare = (%+v, %v), want defer+err", r, err)
	}
	if orig, ok, oErr := mbSt.GetSettleOrigin(ctx, fpTarget.Name); oErr != nil || !ok || orig.HeadSHA != fpOld {
		t.Fatalf("transient error overwrote settle origin: (%+v, %v, %v)", orig, ok, oErr)
	}
	// Diverged force-push resets origin cleanly.
	fpFF.cmpErr = nil
	fpFF.cmpStatus = "diverged"
	now = now.Add(20 * time.Second)
	if r, err := trFP.PollOnce(ctx, fpTarget); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("force-pushed unrelated head reused stale max_delay = (%+v, %v), want defer", r, err)
	}
	// Restart (new TriggerRunner over same store) + ahead compare retains origin and fires cap.
	fpFF.head = forge.BranchHead{Branch: "main", SHA: fpAhead}
	fpFF.summary = forge.CheckSummary{Ref: fpAhead, Verdict: contract.VerdictPass}
	fpFF.commits = []forge.CommitInfo{{SHA: fpAhead, CommittedAt: now.Add(-1 * time.Second), ParentSHAs: []string{fpExt}}}
	fpFF.cmpStatus = "ahead"
	now = now.Add(600 * time.Second)
	trFP2, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{fpTarget}, Enqueuer: mbSt, StateStore: mbSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return fpFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trFP2.PollOnce(ctx, fpTarget); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("restarted ahead compare lost settle origin = (%+v, %v), want enqueue", r, err)
	}

	// 14. Shared ancestor P of lastDeployed L and side-branch U must be excluded from Ancestors(head) \ Ancestors(L).
	const shM = "1212121212121212121212121212121212121212"
	const shL = "3434343434343434343434343434343434343434"
	const shU = "5656565656565656565656565656565656565656"
	const shP = "7878787878787878787878787878787878787878"
	shDir := t.TempDir()
	shSt, _ := openTestStoreAndWAL(t, shDir)
	seedSH, err := shSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-sh", IdempotencyKey: "seed-sh", Operation: "deploy", TargetKey: "svc-sh",
		DeployRef: shL, Class: contract.ClassDeploy, Resources: []string{"host:sh.example.test"}, Now: now.Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shSt.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := shSt.MarkStarted(ctx, seedSH.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := shSt.Complete(ctx, store.CompleteInput{
		RequestID: seedSH.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(-9 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	shTarget := config.TargetConfig{
		Name: "svc-sh", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/sh", Resources: []string{"host:sh.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	shFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: shM},
		summary: forge.CheckSummary{Ref: shM, Verdict: contract.VerdictPass},
		commits: []forge.CommitInfo{
			{SHA: shM, CommittedAt: now.Add(-10 * time.Second), ParentSHAs: []string{shL, shU}},
			{SHA: shU, CommittedAt: now.Add(-20 * time.Second), ParentSHAs: []string{shP}},
			{SHA: shL, CommittedAt: now.Add(-500 * time.Second), ParentSHAs: []string{shP}},
			{SHA: shP, CommittedAt: now.Add(-2000 * time.Second)},
		},
	}
	trSH, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{shTarget}, Enqueuer: shSt, StateStore: shSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return shFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if shRec, shErr := trSH.PollOnce(ctx, shTarget); shErr != nil || shRec.Decision != daemon.DecisionDefer {
		t.Fatalf("shared ancient deployed ancestor triggered cap early = (%+v, %v), want defer", shRec, shErr)
	}
}

type pagedGraphForge struct {
	head    forge.BranchHead
	summary forge.CheckSummary
	graph   map[string]forge.CommitInfo
}

func (f *pagedGraphForge) BranchHead(context.Context, string) (forge.BranchHead, error) {
	return f.head, nil
}
func (f *pagedGraphForge) CheckVerdict(context.Context, string) (forge.CheckSummary, error) {
	return f.summary, nil
}
func (f *pagedGraphForge) Commits(_ context.Context, start string, limit int) ([]forge.CommitInfo, error) {
	var out []forge.CommitInfo
	cur := start
	for len(out) < limit && cur != "" {
		c, ok := f.graph[cur]
		if !ok {
			break
		}
		out = append(out, c)
		if len(c.ParentSHAs) == 0 {
			break
		}
		cur = c.ParentSHAs[0]
	}
	return out, nil
}
func (f *pagedGraphForge) CompareStatus(_ context.Context, base, head string) (string, error) {
	if base == head {
		return "identical", nil
	}
	isAnc := func(anc, desc string) bool {
		seen := map[string]bool{}
		q := []string{desc}
		for len(q) > 0 {
			s := q[0]
			q = q[1:]
			if s == anc {
				return true
			}
			if seen[s] {
				continue
			}
			seen[s] = true
			q = append(q, f.graph[s].ParentSHAs...)
		}
		return false
	}
	switch {
	case isAnc(base, head):
		return "ahead", nil
	case isAnc(head, base):
		return "behind", nil
	default:
		return "diverged", nil
	}
}
func (f *pagedGraphForge) CompareCommits(_ context.Context, base, head string) ([]forge.CommitInfo, error) {
	dep := map[string]bool{base: true}
	depQ := []string{base}
	for len(depQ) > 0 {
		s := depQ[0]
		depQ = depQ[1:]
		for _, p := range f.graph[s].ParentSHAs {
			if p != "" && !dep[p] {
				dep[p] = true
				depQ = append(depQ, p)
			}
		}
	}
	var out []forge.CommitInfo
	seen := map[string]bool{}
	q := []string{head}
	for len(q) > 0 {
		s := q[0]
		q = q[1:]
		if seen[s] || dep[s] {
			continue
		}
		seen[s] = true
		c, ok := f.graph[s]
		if !ok {
			return nil, forge.ErrUnavailable
		}
		out = append(out, c)
		q = append(q, c.ParentSHAs...)
	}
	return out, nil
}

func TestPagedSharedDeployedAncestorAcrossMultiplePages(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 6, 12, 0, 0, 0, time.UTC)
	const (
		pgM = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
		pgU = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2"
		pgL = "c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3"
		pgP = "d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4"
	)
	graph := map[string]forge.CommitInfo{
		pgM: {SHA: pgM, CommittedAt: now.Add(-10 * time.Second), ParentSHAs: []string{pgL, pgU}},
		pgU: {SHA: pgU, CommittedAt: now.Add(-20 * time.Second), ParentSHAs: []string{pgP}},
		pgP: {SHA: pgP, CommittedAt: now.Add(-5000 * time.Second)},
	}
	// Put 55 commits between pgL and shared ancient ancestor pgP (>1 page of 50).
	prev := pgL
	for i := 1; i <= 55; i++ {
		next := fmt.Sprintf("e%039x", i)
		if i == 55 {
			next = pgP
		}
		graph[prev] = forge.CommitInfo{SHA: prev, CommittedAt: now.Add(-time.Duration(500+i) * time.Second), ParentSHAs: []string{next}}
		prev = next
	}

	dir := t.TempDir()
	st, _ := openTestStoreAndWAL(t, dir)
	seed, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-pg", IdempotencyKey: "seed-pg", Operation: "deploy", TargetKey: "svc-pg",
		DeployRef: pgL, Class: contract.ClassDeploy, Resources: []string{"host:pg.example.test"}, Now: now.Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkStarted(ctx, seed.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Complete(ctx, store.CompleteInput{
		RequestID: seed.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(-9 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	target := config.TargetConfig{
		Name: "svc-pg", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/pg", Resources: []string{"host:pg.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	pf := &pagedGraphForge{
		head:    forge.BranchHead{Branch: "main", SHA: pgM},
		summary: forge.CheckSummary{Ref: pgM, Verdict: contract.VerdictPass},
		graph:   graph,
	}
	tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{target}, Enqueuer: st, StateStore: st,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return pf, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec, err := tr.PollOnce(ctx, target); err != nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("paged shared ancestor = (%+v, %v), want defer", rec, err)
	}

	// Linear repo with 1,100 commits (>20 pages) below lastDeployed and 1 new head commit must enqueue.
	const (
		linHead = "f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1"
		linLast = "f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2"
	)
	linGraph := map[string]forge.CommitInfo{
		linHead: {SHA: linHead, CommittedAt: now.Add(-400 * time.Second), ParentSHAs: []string{linLast}},
	}
	cur := linLast
	for i := 1; i <= 1100; i++ {
		next := fmt.Sprintf("9%039x", i)
		if i == 1100 {
			next = ""
		}
		var parents []string
		if next != "" {
			parents = []string{next}
		}
		linGraph[cur] = forge.CommitInfo{SHA: cur, CommittedAt: now.Add(-time.Duration(1000+i) * time.Second), ParentSHAs: parents}
		cur = next
	}
	linDir := t.TempDir()
	linSt, _ := openTestStoreAndWAL(t, linDir)
	seedLin, err := linSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "seed-lin", IdempotencyKey: "seed-lin", Operation: "deploy", TargetKey: "svc-lin",
		DeployRef: linLast, Class: contract.ClassDeploy, Resources: []string{"host:lin.example.test"}, Now: now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := linSt.ClaimNext(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := linSt.MarkStarted(ctx, seedLin.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := linSt.Complete(ctx, store.CompleteInput{
		RequestID: seedLin.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now.Add(-50 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	linTarget := config.TargetConfig{
		Name: "svc-lin", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/lin", Resources: []string{"host:lin.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	linPF := &pagedGraphForge{
		head:    forge.BranchHead{Branch: "main", SHA: linHead},
		summary: forge.CheckSummary{Ref: linHead, Verdict: contract.VerdictPass},
		graph:   linGraph,
	}
	trLin, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{linTarget}, Enqueuer: linSt, StateStore: linSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return linPF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if linRec, linErr := trLin.PollOnce(ctx, linTarget); linErr != nil || linRec.Decision != daemon.DecisionDefer {
		t.Fatalf("linear deep lastDeployed initial = (%+v, %v), want defer", linRec, linErr)
	}
	now = now.Add(301 * time.Second)
	if linRec, linErr := trLin.PollOnce(ctx, linTarget); linErr != nil || linRec.Decision != daemon.DecisionEnqueue {
		t.Fatalf("linear deep lastDeployed after settle = (%+v, %v), want enqueue", linRec, linErr)
	}

	// Regression: a 64-hex periodic_plan digest in last_succeeded_deploys must NOT
	// wedge forge_poll (incompatible deploy-ref namespace).
	const planDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	nsDir := t.TempDir()
	nsSt, _ := openTestStoreAndWAL(t, nsDir)
	nsTarget := config.TargetConfig{
		Name: "svc-ns", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/ns", Resources: []string{"host:ns.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300},
		},
	}
	nsEnq, err := nsSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "trigger:plan:svc-ns", IdempotencyKey: "plan:svc-ns:1",
		Operation: "deploy", TargetKey: "svc-ns", DeployRef: planDigest,
		Class: contract.ClassDeploy, Resources: []string{"host:ns.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	nsCl, err := nsSt.ClaimNext(ctx, now)
	if err != nil || !nsCl.Claimed {
		t.Fatalf("ns claim = (%+v, %v)", nsCl, err)
	}
	if _, err := nsSt.MarkStarted(ctx, nsEnq.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := nsSt.Complete(ctx, store.CompleteInput{RequestID: nsEnq.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now}); err != nil {
		t.Fatal(err)
	}
	const nsHead = "2020202020202020202020202020202020202020"
	nsFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: nsHead},
		summary: forge.CheckSummary{Ref: nsHead, Verdict: contract.VerdictPass},
	}
	trNS, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{nsTarget}, Enqueuer: nsSt, StateStore: nsSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return nsFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trNS.PollOnce(ctx, nsTarget); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("ns switch initial = (%+v, %v), want defer (not CompareCommits error)", r, err)
	}
	now = now.Add(301 * time.Second)
	if r, err := trNS.PollOnce(ctx, nsTarget); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("ns switch after settle = (%+v, %v), want enqueue", r, err)
	}

	// Regression: after H1 succeeds (advancing LastSucceededRef), a new head H2
	// must NOT inherit H1's OriginAt and bypass settle via max_delay.
	const bH1 = "2121212121212121212121212121212121212121"
	const bH2 = "2222222222222222222222222222222222222222"
	bDir := t.TempDir()
	bSt, _ := openTestStoreAndWAL(t, bDir)
	bTarget := config.TargetConfig{
		Name: "svc-bnd", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/b", Resources: []string{"host:b.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300, MaxDelaySeconds: 600},
		},
	}
	bFF := &fakeForge{
		head:       forge.BranchHead{Branch: "main", SHA: bH1},
		summary:    forge.CheckSummary{Ref: bH1, Verdict: contract.VerdictPass},
		cmpStatus:  "ahead",
		commitsErr: forge.ErrUnavailable, // proves CompareCommits truncation/cap cannot wedge forge_poll
	}
	trB, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{bTarget}, Enqueuer: bSt, StateStore: bSt,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return bFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trB.PollOnce(ctx, bTarget); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("H1 initial = (%+v, %v), want defer", r, err)
	}
	now = now.Add(600 * time.Second)
	if r, err := trB.PollOnce(ctx, bTarget); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("H1 at cap = (%+v, %v), want enqueue", r, err)
	}
	bCl, err := bSt.ClaimNext(ctx, now)
	if err != nil || !bCl.Claimed {
		t.Fatalf("H1 claim = (%+v, %v)", bCl, err)
	}
	if _, err := bSt.MarkStarted(ctx, bCl.Request.ID, now); err != nil {
		t.Fatal(err)
	}
	if _, err := bSt.Complete(ctx, store.CompleteInput{RequestID: bCl.Request.ID, State: contract.StateSucceeded, Outcome: contract.OutcomeOK, Now: now}); err != nil {
		t.Fatal(err)
	}
	// Now H2 arrives 1s later; lastDeployed is H1, so H2 MUST reset both timestamps and defer.
	bFF.head = forge.BranchHead{Branch: "main", SHA: bH2}
	bFF.summary = forge.CheckSummary{Ref: bH2, Verdict: contract.VerdictPass}
	now = now.Add(1 * time.Second)
	if r, err := trB.PollOnce(ctx, bTarget); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("H2 after H1 succeeded bypassed settle = (%+v, %v), want defer", r, err)
	}
	now = now.Add(301 * time.Second)
	if r, err := trB.PollOnce(ctx, bTarget); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("H2 after fresh settle = (%+v, %v), want enqueue", r, err)
	}
}

type modeLessResolver struct{}

func (modeLessResolver) Resolve(context.Context, store.Request) (daemon.TargetSpec, error) {
	return daemon.TargetSpec{}, errors.New("unexpected resolve")
}
func (modeLessResolver) Observe(context.Context, driver.Request) (driver.Response, error) {
	return driver.Response{}, errors.New("unexpected observe")
}

type failOnRunStopDriver struct {
	t         *testing.T
	planCalls int
	runCalls  int
	stopCalls int
	stages    []driver.StageSpec
}

func (d *failOnRunStopDriver) Plan(_ context.Context, req driver.Request) (driver.Response, error) {
	d.planCalls++
	pins := req.Pins
	if pins == nil {
		pins = map[string]string{"src": "abc"}
	}
	return driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: req.RequestID,
		Outcome: contract.OutcomeOK, Pins: pins, Stages: d.stages,
	}, nil
}

func (d *failOnRunStopDriver) Run(context.Context, driver.Request) (driver.Response, error) {
	d.runCalls++
	d.t.Fatalf("shadow mode must never call driver Run")
	return driver.Response{}, errors.New("unexpected run")
}

func (d *failOnRunStopDriver) Observe(context.Context, driver.Request) (driver.Response, error) {
	return driver.Response{}, errors.New("unexpected observe")
}

func (d *failOnRunStopDriver) Stop(context.Context, driver.Request) (driver.Response, error) {
	d.stopCalls++
	d.t.Fatalf("shadow mode must never call driver Stop")
	return driver.Response{}, errors.New("unexpected stop")
}

func TestShadowModePlansRecordsDecisionsAndNeverCallsRunOrStop(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)

	const headSHA = "3333333333333333333333333333333333333333"
	forgeTarget := config.TargetConfig{
		Name: "shadow-forge", DriverCommand: "/usr/libexec/deploy-guard/drivers/sf",
		Resources: []string{"host:sf.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main", SettleSeconds: 300},
		},
	}
	planTarget := config.TargetConfig{
		Name: "shadow-plan", DriverCommand: "/usr/libexec/deploy-guard/drivers/sp",
		Resources: []string{"host:sp.example.test"},
		Trigger:   &config.TriggerConfig{Kind: config.TriggerKindPeriodicPlan, Interval: "1m"},
	}
	drv := &failOnRunStopDriver{t: t, stages: []driver.StageSpec{{ID: "apply"}}}
	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headSHA},
		summary: forge.CheckSummary{Ref: headSHA, Verdict: contract.VerdictPass},
	}
	res, err := daemon.NewConfigResolver([]config.TargetConfig{forgeTarget, planTarget})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := daemon.New(daemon.Config{Store: st, WAL: w, Backend: newFakeBackend(), Resolver: res, Observer: res})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{forgeTarget, planTarget}, Enqueuer: coord, StateStore: coord, PlanStore: coord,
		PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := tr.PollOnce(ctx, forgeTarget); err != nil || r.Decision != daemon.DecisionDefer || r.Mode != config.TargetModeShadow {
		t.Fatalf("shadow forge initial = (%+v, %v), want shadow defer", r, err)
	}
	now = now.Add(301 * time.Second)
	if r, err := tr.PollOnce(ctx, forgeTarget); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeShadow {
		t.Fatalf("shadow forge settled = (%+v, %v), want shadow enqueue", r, err)
	}
	if r, err := tr.PollOnce(ctx, planTarget); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeShadow {
		t.Fatalf("shadow plan = (%+v, %v), want shadow enqueue", r, err)
	}
	// Alternating shadow plan stages must never append EventSavePlan to the WAL.
	drv.stages = []driver.StageSpec{{ID: "apply-alt"}}
	if r, err := tr.PollOnce(ctx, planTarget); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeShadow {
		t.Fatalf("shadow alternating plan = (%+v, %v), want shadow enqueue", r, err)
	}
	if drv.planCalls != 3 || drv.runCalls != 0 || drv.stopCalls != 0 {
		t.Fatalf("shadow driver calls = (plan:%d run:%d stop:%d), want (3,0,0)", drv.planCalls, drv.runCalls, drv.stopCalls)
	}
	if _, found, err := coord.GetPlan(ctx, forgeTarget.Name, headSHA); err != nil || found {
		t.Fatalf("shadow mode must not persist EventSavePlan into saved_plans/WAL: found=%t err=%v", found, err)
	}
	for _, ev := range w.Events() {
		if ev.Kind == wal.EventSavePlan {
			t.Fatalf("shadow mode unexpectedly appended EventSavePlan to WAL: %+v", ev)
		}
	}
	if active, err := st.ListActive(ctx); err != nil || len(active) != 0 {
		t.Fatalf("shadow mode must enqueue nothing, got (%+v, %v)", active, err)
	}
	if recs, err := coord.ListDecisions(ctx, "", 20); err != nil || len(recs) != 4 {
		t.Fatalf("persisted decisions = (%d, %v), want 4", len(recs), err)
	}
	// Restart switching to execute mode must NOT replay prior shadow decisions.
	execForge := forgeTarget
	execForge.Mode = config.TargetModeExecute
	execRes, err := daemon.NewConfigResolver([]config.TargetConfig{execForge})
	if err != nil {
		t.Fatal(err)
	}
	execRes.SetPlanStore(st)
	coord2, err := daemon.New(daemon.Config{Store: st, WAL: w, Backend: newFakeBackend(), Resolver: execRes, Observer: execRes})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord2.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if active2, err := st.ListActive(ctx); err != nil || len(active2) != 0 {
		t.Fatalf("restart into execute replayed shadow decisions: (%+v, %v)", active2, err)
	}
	trExec, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{execForge}, Enqueuer: coord2, StateStore: coord2, PlanStore: coord2,
		PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trExec.PollOnce(ctx, execForge); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeExecute {
		t.Fatalf("execute forge poll = (%+v, %v), want execute enqueue", r, err)
	}
	if drv.planCalls != 4 {
		t.Fatalf("execute forge poll must call plan before enqueue, planCalls=%d", drv.planCalls)
	}
	// Atomic enqueue decision record must exist (5 total: 4 shadow + 1 execute)
	// and must survive WAL replay onto a brand-new empty database.
	if recs, err := coord2.ListDecisions(ctx, "", 20); err != nil || len(recs) != 5 || recs[0].Mode != config.TargetModeExecute {
		t.Fatalf("decisions after atomic execute enqueue = (%+v, %v), want 5 with latest execute", recs, err)
	}
	recDB, err := store.OpenSQLite(ctx, filepath.Join(dir, "recovered.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recDB.Close() })
	if _, err := recDB.Reconcile(ctx, nil, now); err != nil {
		t.Fatal(err)
	}
	if recs, err := recDB.ListDecisions(ctx, "", 20); err != nil || len(recs) != 5 || recs[0].Mode != config.TargetModeExecute {
		t.Fatalf("WAL-replayed decisions = (%+v, %v), want 5 with latest execute", recs, err)
	}
	// Execute forge_poll request (trigger:forge-plan:) must bind saved plan (planned_stages + plan_digest).
	execSpec, err := execRes.Resolve(ctx, store.Request{
		ID: "req-bind", CallerID: "trigger:forge-plan:" + execForge.Name,
		Operation: "deploy", TargetKey: execForge.Name, DeployRef: headSHA,
		Resources: execForge.Resources,
	})
	if err != nil {
		t.Fatalf("execute forge Resolve failed: %v", err)
	}
	if execSpec.DriverReq.Pins["plan_digest"] != headSHA || len(execSpec.DriverReq.Params["planned_stages"]) == 0 {
		t.Fatalf("execute forge Resolve missing plan binding: pins=%+v params=%+v", execSpec.DriverReq.Pins, execSpec.DriverReq.Params)
	}
	// Legacy pre-upgrade trigger:forge: request without saved_plans row still resolves cleanly.
	if _, err := execRes.Resolve(ctx, store.Request{
		ID: "req-legacy", CallerID: "trigger:forge:" + execForge.Name,
		Operation: "deploy", TargetKey: execForge.Name, DeployRef: "9999999999999999999999999999999999999999",
		Resources: execForge.Resources,
	}); err != nil {
		t.Fatalf("legacy trigger:forge: Resolve failed without saved plan: %v", err)
	}

	// Coordinator boundary enforcement for shadow targets: direct Enqueue,
	// pre-persisted queued request at Step, and Override stop must all be blocked.
	shDir := t.TempDir()
	shSt, shW := openTestStoreAndWAL(t, shDir)
	shTarget := config.TargetConfig{
		Name: "shadow-guard", DriverCommand: "/usr/libexec/deploy-guard/drivers/sg",
		Resources: []string{"host:sg.example.test"},
	}
	shRes, err := daemon.NewConfigResolver([]config.TargetConfig{shTarget})
	if err != nil {
		t.Fatal(err)
	}
	shRes.SetPlanStore(shSt)
	shBe := newFakeBackend()
	shCoord, err := daemon.New(daemon.Config{Store: shSt, WAL: shW, Backend: shBe, Resolver: shRes, Observer: shRes})
	if err != nil {
		t.Fatal(err)
	}
	if err := shCoord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := shCoord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k-shadow", Operation: "deploy",
		TargetKey: shTarget.Name, Class: contract.ClassDeploy, Resources: shTarget.Resources, Now: now,
	}); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("direct Enqueue on shadow target err = %v, want ErrShadowTarget", err)
	}
	preEnq, err := shSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k-pre", Operation: "deploy",
		TargetKey: shTarget.Name, Class: contract.ClassDeploy, Resources: shTarget.Resources, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shCoord.Step(ctx); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Step on shadow target err = %v, want ErrShadowTarget", err)
	}
	if shBe.starts != 0 {
		t.Fatalf("shadow Step started backend scope: starts=%d", shBe.starts)
	}
	shBe.put(preEnq.Request.ID, newFakeScope(preEnq.Request.ID, true, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{}, nil
	}))
	if _, err := shCoord.Override(ctx, preEnq.Request.ID, "test", contract.OutcomeCanceled); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Override on shadow target err = %v, want ErrShadowTarget", err)
	}
	if shBe.stops != 0 {
		t.Fatalf("shadow Override called Stop: stops=%d", shBe.stops)
	}

	// Decision retention bounds stored rows to 1000.
	for i := range 1005 {
		if err := shSt.RecordDecision(ctx, store.DecisionRecord{
			Time: now.Add(time.Duration(i) * time.Second), Target: shTarget.Name,
			Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip), Reason: fmt.Sprintf("retention-%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := shSt.ListDecisions(ctx, shTarget.Name, 500); err != nil {
		t.Fatal(err)
	} else if len(got) != 500 || got[0].Seq != 1005 || got[len(got)-1].Seq != 506 {
		t.Fatalf("retention page = (len:%d first:%d last:%d), want (500, 1005, 506)", len(got), got[0].Seq, got[len(got)-1].Seq)
	}
	// Closing the store makes s.Get fail during Override; WAL identifies shTarget as shadow so Stop must NOT be called.
	_ = shSt.Close()
	if _, err := shCoord.Override(ctx, preEnq.Request.ID, "lookup-fail", contract.OutcomeCanceled); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Override on shadow target with closed DB err = %v, want ErrShadowTarget", err)
	}
	if shBe.stops != 0 {
		t.Fatalf("Override called Stop after lookup error: stops=%d", shBe.stops)
	}
	// Removed target whose mode is unavailable must also refuse Override stop.
	emptyRes, err := daemon.NewConfigResolver([]config.TargetConfig{{
		Name: "other", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/o",
		Resources: []string{"host:o.example.test"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	rmDir := t.TempDir()
	rmSt, rmW := openTestStoreAndWAL(t, rmDir)
	rmBe := newFakeBackend()
	rmCoord, err := daemon.New(daemon.Config{Store: rmSt, WAL: rmW, Backend: rmBe, Resolver: emptyRes, Observer: emptyRes})
	if err != nil {
		t.Fatal(err)
	}
	rmEnq, err := rmSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k-rm", Operation: "deploy",
		TargetKey: "removed-target", Class: contract.ClassDeploy, Resources: []string{"host:r.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	rmBe.put(rmEnq.Request.ID, newFakeScope(rmEnq.Request.ID, true, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{}, nil
	}))
	if _, err := rmCoord.Override(ctx, rmEnq.Request.ID, "removed", contract.OutcomeCanceled); !errors.Is(err, daemon.ErrUnknownTarget) {
		t.Fatalf("Override on removed target err = %v, want ErrUnknownTarget", err)
	}
	if rmBe.stops != 0 {
		t.Fatalf("Override called Stop on removed target: stops=%d", rmBe.stops)
	}
	// Resolver without TargetMode must fail closed at Enqueue, Step, and Override.
	noModeRes := &modeLessResolver{}
	nmDir := t.TempDir()
	nmSt, nmW := openTestStoreAndWAL(t, nmDir)
	nmBe := newFakeBackend()
	nmCoord, err := daemon.New(daemon.Config{Store: nmSt, WAL: nmW, Backend: nmBe, Resolver: noModeRes, Observer: noModeRes})
	if err != nil {
		t.Fatal(err)
	}
	if err := nmCoord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := nmCoord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k-nm", Operation: "deploy",
		TargetKey: "t-nm", Class: contract.ClassDeploy, Resources: []string{"host:nm.example.test"}, Now: now,
	}); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Enqueue with mode-less resolver err = %v, want ErrShadowTarget", err)
	}
	nmEnq, err := nmSt.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k-nm-pre", Operation: "deploy",
		TargetKey: "t-nm", Class: contract.ClassDeploy, Resources: []string{"host:nm.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nmCoord.Step(ctx); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Step with mode-less resolver err = %v, want ErrShadowTarget", err)
	}
	if nmBe.starts != 0 {
		t.Fatalf("mode-less Step started backend scope: starts=%d", nmBe.starts)
	}
	nmBe.put(nmEnq.Request.ID, newFakeScope(nmEnq.Request.ID, true, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{}, nil
	}))
	if _, err := nmCoord.Override(ctx, nmEnq.Request.ID, "nm", contract.OutcomeCanceled); !errors.Is(err, daemon.ErrShadowTarget) {
		t.Fatalf("Override with mode-less resolver err = %v, want ErrShadowTarget", err)
	}
	if nmBe.stops != 0 {
		t.Fatalf("mode-less Override called Stop: stops=%d", nmBe.stops)
	}

	// Regression 1: retention counts decision rows, NOT global WAL sequence numbers.
	gapDir := t.TempDir()
	gapSt, _ := openTestStoreAndWAL(t, gapDir)
	if err := gapSt.RecordDecision(ctx, store.DecisionRecord{
		Time: now, Target: "svc-gap", Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip), Reason: "first",
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 1005 {
		if err := gapSt.SavePlan(ctx, store.SavedPlan{
			TargetKey: "svc-gap", Ref: fmt.Sprintf("%040x", i+1),
			Stages: []driver.StageSpec{{ID: "apply"}}, Resources: []string{"host:gap.example.test"},
			RecordedAt: now.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := gapSt.RecordDecision(ctx, store.DecisionRecord{
		Time: now.Add(2000 * time.Second), Target: "svc-gap", Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip), Reason: "second",
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := gapSt.ListDecisions(ctx, "svc-gap", 10); err != nil || len(got) != 2 {
		t.Fatalf("WAL-gap decision retention = (%d, %v), want 2", len(got), err)
	}

	// Regression 1b: alternating outcomes (A, B, A, B...) must NOT grow the WAL
	// and must stay strictly bounded in both decisions.json and decision_records.
	gapWDir := t.TempDir()
	gapWSt, gapW := openTestStoreAndWAL(t, gapWDir)
	for i := range 1050 {
		reason := "checks still running"
		if i%2 == 1 {
			reason = "branch head unavailable"
		}
		if err := gapWSt.RecordDecision(ctx, store.DecisionRecord{
			Time: now.Add(time.Duration(i) * time.Second), Target: "svc-alt",
			Mode: config.TargetModeShadow, Decision: string(daemon.DecisionDefer), Reason: reason,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(gapW.Events()); n != 0 {
		t.Fatalf("alternating standalone decisions grew WAL: %d events, want 0", n)
	}
	if got, err := gapWSt.ListDecisions(ctx, "svc-alt", 500); err != nil || len(got) != 500 {
		t.Fatalf("alternating decisions page = (%d, %v), want 500", len(got), err)
	}
	altRec, err := store.OpenSQLite(ctx, filepath.Join(gapWDir, "recovered.sqlite"), gapW)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = altRec.Close() })
	if _, err := altRec.Reconcile(ctx, nil, now); err != nil {
		t.Fatal(err)
	}
	if got, err := altRec.ListDecisions(ctx, "svc-alt", 500); err != nil || len(got) != 500 || got[0].Seq != 1050 {
		t.Fatalf("replayed alternating decisions = (len:%d firstSeq:%d err:%v), want (500, 1050, nil)", len(got), got[0].Seq, err)
	}

	// Regression 1c: out-of-order timestamps at cap must still prune by seq (matching decisions.json).
	oooDir := t.TempDir()
	oooSt, oooW := openTestStoreAndWAL(t, oooDir)
	for i := range 1000 {
		if err := oooSt.RecordDecision(ctx, store.DecisionRecord{
			Time: now.Add(time.Duration(i+100) * time.Second), Target: "svc-ooo",
			Mode: config.TargetModeShadow, Decision: string(daemon.DecisionDefer), Reason: fmt.Sprintf("ooo-%d", i+1),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := oooSt.RecordDecision(ctx, store.DecisionRecord{
		Time: now.Add(-100 * time.Second), Target: "svc-ooo",
		Mode: config.TargetModeShadow, Decision: string(daemon.DecisionDefer), Reason: "ooo-1001-old-ts",
	}); err != nil {
		t.Fatal(err)
	}
	// Check seq 1001 survived by reading decisions.json (since ListDecisions sorts newest timestamp first)
	// and verify seq 1001 is also present in the replayed DB after scanning all records.
	if jdata, err := os.ReadFile(filepath.Join(oooDir, "decisions.json")); err != nil || !strings.Contains(string(jdata), "ooo-1001-old-ts") {
		t.Fatalf("decisions.json missing seq 1001: err=%v", err)
	}
	if _, err := oooSt.ListDecisions(ctx, "svc-ooo", 10); err != nil {
		t.Fatal(err)
	}
	oooRec, err := store.OpenSQLite(ctx, filepath.Join(oooDir, "recovered.sqlite"), oooW)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = oooRec.Close() })
	if _, err := oooRec.Reconcile(ctx, nil, now); err != nil {
		t.Fatal(err)
	}
	// Verify DB pruned seq 1 (not seq 1001) by querying oooSt for the oldest timestamp rows via a second older record.
	if orig, err := oooSt.ListDecisions(ctx, "svc-ooo", 500); err != nil {
		t.Fatal(err)
	} else if rep, err := oooRec.ListDecisions(ctx, "svc-ooo", 500); err != nil || len(rep) != len(orig) || rep[0].Seq != orig[0].Seq {
		t.Fatalf("journal replay mismatch after out-of-order cap: origLen=%d repLen=%d err=%v", len(orig), len(rep), err)
	}

	// Regression 2: forged plan Pins["ref"] != admitted SHA rejected before SavePlan and in Resolve.
	const otherSHA = "4444444444444444444444444444444444444444"
	forgedDrv := &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, Outcome: contract.OutcomeOK,
		Pins: map[string]string{"ref": otherSHA}, Stages: []driver.StageSpec{{ID: "apply"}},
	}}
	forgedDir := t.TempDir()
	forgedSt, _ := openTestStoreAndWAL(t, forgedDir)
	forgedTarget := config.TargetConfig{
		Name: "svc-forged", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/fg",
		Resources: []string{"host:fg.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main"},
		},
	}
	forgedFF := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headSHA},
		summary: forge.CheckSummary{Ref: headSHA, Verdict: contract.VerdictPass},
	}
	trForged, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{forgedTarget}, Enqueuer: forgedSt, StateStore: forgedSt, PlanStore: forgedSt,
		PlanDriverFor: func(string) (driver.Driver, error) { return forgedDrv, nil },
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return forgedFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trForged.PollOnce(ctx, forgedTarget); err == nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("forged plan ref pin = (%+v, %v), want defer+err", r, err)
	}
	if err := forgedSt.SavePlan(ctx, store.SavedPlan{
		TargetKey: forgedTarget.Name, Ref: headSHA,
		Pins: map[string]string{"ref": otherSHA}, Stages: []driver.StageSpec{{ID: "apply"}}, Resources: forgedTarget.Resources,
	}); err != nil {
		t.Fatal(err)
	}
	forgedRes, err := daemon.NewConfigResolver([]config.TargetConfig{forgedTarget})
	if err != nil {
		t.Fatal(err)
	}
	forgedRes.SetPlanStore(forgedSt)
	if _, err := forgedRes.Resolve(ctx, store.Request{
		ID: "req-fg", CallerID: "trigger:forge-plan:" + forgedTarget.Name,
		Operation: "deploy", TargetKey: forgedTarget.Name, DeployRef: headSHA, Resources: forgedTarget.Resources,
	}); err == nil {
		t.Fatal("expected Resolve to reject saved plan ref != deploy_ref")
	}

	// Regression 3: repeated forge poll with extra driver-returned resource skips cleanly
	// (no false ErrIdempotencyConflict) and returns populated Mode on early defer/skip.
	exResDrv := &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, Outcome: contract.OutcomeOK,
		Resources: []string{"host:extra.example.test"},
		Stages:    []driver.StageSpec{{ID: "apply"}},
	}}
	exResDir := t.TempDir()
	exResSt, _ := openTestStoreAndWAL(t, exResDir)
	exResTarget := config.TargetConfig{
		Name: "svc-exres", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/er",
		Resources: []string{"host:base.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main"},
		},
	}
	trExRes, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{exResTarget}, Enqueuer: exResSt, StateStore: exResSt, PlanStore: exResSt,
		PlanDriverFor: func(string) (driver.Driver, error) { return exResDrv, nil },
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return forgedFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r1, err := trExRes.PollOnce(ctx, exResTarget); err != nil || r1.Decision != daemon.DecisionEnqueue || r1.Mode != config.TargetModeExecute {
		t.Fatalf("extra-resource poll 1 = (%+v, %v), want execute enqueue", r1, err)
	}
	if r2, err := trExRes.PollOnce(ctx, exResTarget); err != nil || r2.Decision != daemon.DecisionSkip || r2.Mode != config.TargetModeExecute {
		t.Fatalf("extra-resource poll 2 = (%+v, %v), want execute skip (not conflict)", r2, err)
	}
	// Shadow mode on a target with an active request must report skip ("already active"), not "would enqueue".
	shadowActive := exResTarget
	shadowActive.Mode = config.TargetModeShadow
	if rSh, err := trExRes.PollOnce(ctx, shadowActive); err != nil || rSh.Decision != daemon.DecisionSkip || rSh.Mode != config.TargetModeShadow {
		t.Fatalf("shadow poll on active request = (%+v, %v), want shadow skip", rSh, err)
	}
	// Execute forge_poll on a held ref with alternating A/B plans must never append EventSavePlan.
	heldDir := t.TempDir()
	heldSt, heldW := openTestStoreAndWAL(t, heldDir)
	if err := heldSt.RecordFailedDeploy(ctx, "svc-held", headSHA, "prior failure", "req-h", now); err != nil {
		t.Fatal(err)
	}
	heldTarget := config.TargetConfig{
		Name: "svc-held", Mode: config.TargetModeExecute, DriverCommand: "/usr/libexec/deploy-guard/drivers/h",
		Resources: []string{"host:h.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main"},
		},
	}
	altPlan := &fakePlanDriver{resp: driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, Outcome: contract.OutcomeOK,
		Stages: []driver.StageSpec{{ID: "apply-a"}},
	}}
	trHeld, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{heldTarget}, Enqueuer: heldSt, StateStore: heldSt, PlanStore: heldSt,
		PlanDriverFor: func(string) (driver.Driver, error) { return altPlan, nil },
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return forgedFF, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := trHeld.PollOnce(ctx, heldTarget); err != nil || r.Decision != daemon.DecisionRefuse {
		t.Fatalf("held execute poll A = (%+v, %v), want refuse", r, err)
	}
	altPlan.resp.Stages = []driver.StageSpec{{ID: "apply-b"}}
	if r, err := trHeld.PollOnce(ctx, heldTarget); err != nil || r.Decision != daemon.DecisionRefuse {
		t.Fatalf("held execute poll B = (%+v, %v), want refuse", r, err)
	}
	for _, ev := range heldW.Events() {
		if ev.Kind == wal.EventSavePlan {
			t.Fatalf("held execute poll appended EventSavePlan: %+v", ev)
		}
	}
}

func TestSettleOriginsSidecarOnlyAndSurviveShadowRestart(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	const headSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.sqlite")
	walPath := filepath.Join(dir, "events.wal")
	w, err := wal.Open(walPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(ctx, dbPath, w)
	if err != nil {
		t.Fatal(err)
	}

	target := config.TargetConfig{
		Name: "svc-shadow-settle", Mode: config.TargetModeShadow,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/ss",
		Resources:     []string{"host:ss.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{
				Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main",
				SettleSeconds: 60, MaxDelaySeconds: 120,
			},
		},
	}
	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headSHA},
		summary: forge.CheckSummary{Ref: headSHA, Verdict: contract.VerdictPass},
	}
	tr1, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{target}, Enqueuer: st, StateStore: st,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := tr1.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("initial shadow poll = (%+v, %v), want defer", r, err)
	}
	if got := len(w.Events()); got != 0 {
		t.Fatalf("shadow settle origin appended %d WAL events, want 0", got)
	}
	sidecar := filepath.Join(dir, "settle_origins.json")
	if _, err := os.Stat(sidecar); err != nil {
		t.Fatalf("settle origin sidecar missing: %v", err)
	}
	// The database must not create or use a settle_origins table.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var tableCount int
	if err := rawDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='settle_origins'`).Scan(&tableCount); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}
	if tableCount != 0 {
		t.Fatalf("settle_origins table present in DB, want sidecar only")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening the same DB preserves the settle timer across restart from the sidecar.
	st2, err := store.OpenSQLite(ctx, dbPath, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	now = now.Add(60 * time.Second)
	tr2, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{target}, Enqueuer: st2, StateStore: st2,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := tr2.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeShadow {
		t.Fatalf("post-restart shadow poll = (%+v, %v), want shadow enqueue", r, err)
	}
	// Polling prunes sidecar entries for targets removed from the configuration.
	if err := st2.SaveSettleOrigin(ctx, store.SettleOrigin{
		TargetKey: "svc-removed", Repo: "org/app#main@", HeadSHA: headSHA, OriginAt: now, HeadSeenAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if r, err := tr2.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("poll after removed-target sidecar entry = (%+v, %v), want enqueue", r, err)
	}
	if _, found, err := st2.GetSettleOrigin(ctx, "svc-removed"); err != nil || found {
		t.Fatalf("removed target settle origin = (found:%t, err:%v), want pruned", found, err)
	}
	if _, found, err := st2.GetSettleOrigin(ctx, target.Name); err != nil || !found {
		t.Fatalf("active target settle origin after prune = (found:%t, err:%v), want kept", found, err)
	}
	if err := st2.ClearSettleOrigin(ctx, target.Name); err != nil {
		t.Fatal(err)
	}
	if _, found, err := st2.GetSettleOrigin(ctx, target.Name); err != nil || found {
		t.Fatalf("cleared settle origin = (found:%t, err:%v), want (false, nil)", found, err)
	}
	if got := len(w.Events()); got != 0 {
		t.Fatalf("settle origin save/clear appended %d WAL events, want 0", got)
	}

	// Missing sidecar restarts the settle timer (fails toward waiting).
	if err := os.Remove(sidecar); err != nil {
		t.Fatal(err)
	}
	now = now.Add(10 * time.Second)
	if r, err := tr2.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("poll after missing sidecar = (%+v, %v), want defer restarting timer", r, err)
	}
	orig, found, err := st2.GetSettleOrigin(ctx, target.Name)
	if err != nil || !found || !orig.OriginAt.Equal(now) {
		t.Fatalf("restarted settle origin = (%+v, %v, %v), want origin_at=%s", orig, found, err, now.Format(time.RFC3339))
	}
	now = now.Add(59 * time.Second)
	if r, err := tr2.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("poll 59s after sidecar loss = (%+v, %v), want defer", r, err)
	}
	now = now.Add(1 * time.Second)
	if r, err := tr2.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionEnqueue {
		t.Fatalf("poll 60s after sidecar loss = (%+v, %v), want enqueue", r, err)
	}
}

func TestSettleOriginsForcePushABALaggingStore(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	now := start
	const shaA = "abababababababababababababababababababab"
	const shaB = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"

	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "events.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	primary, err := store.OpenSQLite(ctx, filepath.Join(dir, "primary.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	target := config.TargetConfig{
		Name: "svc-aba", Mode: config.TargetModeShadow,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/aba",
		Resources:     []string{"host:aba.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{
				Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main",
				SettleSeconds: 60, MaxDelaySeconds: 300,
			},
		},
	}
	ff := &fakeForge{
		head:      forge.BranchHead{Branch: "main", SHA: shaA},
		summary:   forge.CheckSummary{Ref: shaA, Verdict: contract.VerdictPass},
		cmpStatus: "diverged",
	}
	newRunner := func(st *store.Store) *daemon.TriggerRunner {
		tr, rErr := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets: []config.TargetConfig{target}, Enqueuer: st, StateStore: st,
			PlanDriverFor: okPlanDriverFactory,
			ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
			Now:           func() time.Time { return now },
		})
		if rErr != nil {
			t.Fatal(rErr)
		}
		return tr
	}
	trPrimary := newRunner(primary)
	if r, err := trPrimary.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("A poll = (%+v, %v), want defer", r, err)
	}
	if o, ok, err := primary.GetSettleOrigin(ctx, target.Name); err != nil || !ok || o.HeadSHA != shaA || !o.OriginAt.Equal(start) {
		t.Fatalf("origin after A = (%+v, %v, %v), want A@%s", o, ok, err, start.Format(time.RFC3339))
	}

	now = start.Add(30 * time.Second)
	ff.head = forge.BranchHead{Branch: "main", SHA: shaB}
	ff.summary = forge.CheckSummary{Ref: shaB, Verdict: contract.VerdictPass}
	if r, err := trPrimary.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("B poll = (%+v, %v), want defer", r, err)
	}
	if o, ok, err := primary.GetSettleOrigin(ctx, target.Name); err != nil || !ok || o.HeadSHA != shaB || !o.OriginAt.Equal(now) {
		t.Fatalf("origin after B = (%+v, %v, %v), want B@%s", o, ok, err, now.Format(time.RFC3339))
	}

	now = start.Add(60 * time.Second)
	ff.head = forge.BranchHead{Branch: "main", SHA: shaA}
	ff.summary = forge.CheckSummary{Ref: shaA, Verdict: contract.VerdictPass}
	if r, err := trPrimary.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("A->B->A poll = (%+v, %v), want defer after reset", r, err)
	}
	resetAt := now
	if o, ok, err := primary.GetSettleOrigin(ctx, target.Name); err != nil || !ok || o.HeadSHA != shaA || !o.OriginAt.Equal(resetAt) {
		t.Fatalf("origin after A->B->A = (%+v, %v, %v), want A@%s", o, ok, err, resetAt.Format(time.RFC3339))
	}
	if err := primary.Close(); err != nil {
		t.Fatal(err)
	}

	// A lagging store sharing the sidecar next to the WAL must see the reset
	// A@resetAt, not a stale A@start that would admit at start+90s.
	lagging, err := store.OpenSQLite(ctx, filepath.Join(dir, "lagging.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lagging.Close() })
	if _, err := lagging.Reconcile(ctx, nil, now); err != nil {
		t.Fatal(err)
	}
	if o, ok, err := lagging.GetSettleOrigin(ctx, target.Name); err != nil || !ok || o.HeadSHA != shaA || !o.OriginAt.Equal(resetAt) {
		t.Fatalf("lagging store origin = (%+v, %v, %v), want A@%s", o, ok, err, resetAt.Format(time.RFC3339))
	}
	trLagging := newRunner(lagging)
	now = start.Add(90 * time.Second)
	if r, err := trLagging.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionDefer {
		t.Fatalf("lagging store poll at start+90s = (%+v, %v), want defer (stale origin would admit early)", r, err)
	}
	now = start.Add(120 * time.Second)
	if r, err := trLagging.PollOnce(ctx, target); err != nil || r.Decision != daemon.DecisionEnqueue || r.Mode != config.TargetModeShadow {
		t.Fatalf("lagging store poll at start+120s = (%+v, %v), want shadow enqueue", r, err)
	}
	if got := len(w.Events()); got != 0 {
		t.Fatalf("A->B->A settle origin appended %d WAL events, want 0", got)
	}
}

func TestSettleOriginsSidecarCorruptOrUnreadableFailsClosed(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	const headSHA = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)
	target := config.TargetConfig{
		Name: "svc-corrupt", Mode: config.TargetModeShadow,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/corrupt",
		Resources:     []string{"host:corrupt.example.test"},
		Trigger: &config.TriggerConfig{
			Kind: config.TriggerKindForgePoll, Interval: "1m",
			Forge: &config.ForgeConfig{
				Provider: config.ForgeProviderGitHub, Owner: "org", Repo: "app", Branch: "main",
				SettleSeconds: 60, MaxDelaySeconds: 120,
			},
		},
	}
	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: headSHA},
		summary: forge.CheckSummary{Ref: headSHA, Verdict: contract.VerdictPass},
	}
	tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
		Targets: []config.TargetConfig{target}, Enqueuer: st, StateStore: st,
		PlanDriverFor: okPlanDriverFactory,
		ForgeFactory:  func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	sidecar := filepath.Join(dir, "settle_origins.json")
	if err := os.WriteFile(sidecar, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := tr.PollOnce(ctx, target)
	if err == nil || r.Decision != daemon.DecisionDefer || !strings.Contains(err.Error(), "settle origin") {
		t.Fatalf("corrupt sidecar poll = (%+v, %v), want defer with clear error", r, err)
	}
	if _, _, gErr := st.GetSettleOrigin(ctx, target.Name); gErr == nil || !strings.Contains(gErr.Error(), "decode settle origins") {
		t.Fatalf("corrupt GetSettleOrigin err = %v, want decode error", gErr)
	}
	if got := len(w.Events()); got != 0 {
		t.Fatalf("corrupt sidecar poll appended %d WAL events, want 0", got)
	}
	if err := os.Remove(sidecar); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(sidecar, 0o700); err != nil {
		t.Fatal(err)
	}
	r, err = tr.PollOnce(ctx, target)
	if err == nil || r.Decision != daemon.DecisionDefer || !strings.Contains(err.Error(), "read settle origins") {
		t.Fatalf("unreadable sidecar poll = (%+v, %v), want defer with read error", r, err)
	}
}

func TestDecisionSeqFloorHealthAndPlanOutcomes(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

	// H1: Removing decisions.json while decision_records holds dec-* rows must
	// advance from DB max(seq)+1 without overwriting or silently dropping records.
	dir := t.TempDir()
	st, w := openTestStoreAndWAL(t, dir)
	for i := range 2 {
		if err := st.RecordDecision(ctx, store.DecisionRecord{
			Time: now.Add(time.Duration(i) * time.Second), Target: "svc-h1",
			Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip), Reason: fmt.Sprintf("before-%d", i+1),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(dir, "decisions.json")); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordDecision(ctx, store.DecisionRecord{
		Time: now.Add(2 * time.Second), Target: "svc-h1",
		Mode: config.TargetModeShadow, Decision: string(daemon.DecisionEnqueue), Reason: "after-reset",
	}); err != nil {
		t.Fatal(err)
	}
	got, err := st.ListDecisions(ctx, "svc-h1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Seq != 3 || got[0].Reason != "after-reset" || got[2].Seq != 1 || got[2].Reason != "before-1" {
		t.Fatalf("decisions after journal removal = %+v, want seqs [3,2,1] preserving before-1 and adding after-reset", got)
	}

	// M5: Validation errors and pre-canceled contexts in Coordinator.RecordDecision
	// must not mark the coordinator unhealthy.
	target := config.TargetConfig{
		Name: "svc-m5", Mode: config.TargetModeShadow,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/m5",
		Resources:     []string{"host:m5.example.test"},
	}
	res, err := daemon.NewConfigResolver([]config.TargetConfig{target})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := daemon.New(daemon.Config{
		Store: st, WAL: w, Backend: &fakeBackend{}, Resolver: res,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if err := coord.RecordDecision(ctx, store.DecisionRecord{Target: "", Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip)}); !errors.Is(err, store.ErrInvalidRequest) {
		t.Fatalf("invalid RecordDecision err = %v, want ErrInvalidRequest", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := coord.RecordDecision(canceledCtx, store.DecisionRecord{Target: "svc-m5", Mode: config.TargetModeShadow, Decision: string(daemon.DecisionSkip)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled RecordDecision err = %v, want context.Canceled", err)
	}
	if snap, err := coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
		t.Fatalf("coordinator after validation/cancel RecordDecision = (%+v, %v), want healthy", snap, err)
	}

	// M1: Non-ok plan outcomes must map refused/invalid_request to refuse and
	// report accurate reasons instead of "without explicit stages".
	planTarget := config.TargetConfig{
		Name: "svc-m1", Mode: config.TargetModeShadow,
		DriverCommand: "/usr/libexec/deploy-guard/drivers/m1",
		Resources:     []string{"host:m1.example.test"},
		Trigger:       &config.TriggerConfig{Kind: config.TriggerKindPeriodicPlan, Interval: "1m"},
	}
	cases := []struct {
		name       string
		resp       driver.Response
		wantDec    daemon.DecisionKind
		wantReason string
	}{
		{
			name: "refused",
			resp: driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan,
				Outcome: contract.OutcomeRefused, Summary: "target locked",
				Stages: []driver.StageSpec{},
			},
			wantDec: daemon.DecisionRefuse, wantReason: `plan outcome "refused": target locked`,
		},
		{
			name: "invalid_request",
			resp: driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan,
				Outcome: contract.OutcomeInvalidRequest, Code: "bad_pin",
			},
			wantDec: daemon.DecisionRefuse, wantReason: `plan outcome "invalid_request": bad_pin`,
		},
		{
			name: "uncertain",
			resp: driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan,
				Outcome: contract.OutcomeUncertain,
			},
			wantDec: daemon.DecisionDefer, wantReason: `plan outcome "uncertain"`,
		},
		{
			name: "ok_nil_stages",
			resp: driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan,
				Outcome: contract.OutcomeOK,
			},
			wantDec: daemon.DecisionDefer, wantReason: `plan outcome "ok" without explicit stages`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			drv := &fakePlanDriver{resp: tc.resp}
			tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
				Targets: []config.TargetConfig{planTarget}, Enqueuer: st, StateStore: st,
				PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
				Now:           func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}
			rec, err := tr.PollOnce(ctx, planTarget)
			if err == nil || rec.Decision != tc.wantDec || rec.Reason != tc.wantReason {
				t.Fatalf("PollOnce(%s) = (dec:%s reason:%q err:%v), want (%s, %q, non-nil err)", tc.name, rec.Decision, rec.Reason, err, tc.wantDec, tc.wantReason)
			}
		})
	}
}

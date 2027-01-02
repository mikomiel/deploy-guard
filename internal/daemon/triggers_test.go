package daemon_test

import (
	"context"
	"errors"
	"path/filepath"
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

func TestTriggerRunnerForgePollDedupAndVerdicts(t *testing.T) {
	const sha = "1111111111111111111111111111111111111111"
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
			},
		},
	}

	ff := &fakeForge{
		head:    forge.BranchHead{Branch: "main", SHA: sha},
		summary: forge.CheckSummary{Ref: sha, Verdict: contract.VerdictPass},
	}
	mkRunner := func(enq daemon.Enqueuer) *daemon.TriggerRunner {
		t.Helper()
		tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets:      []config.TargetConfig{target},
			Enqueuer:     enq,
			ForgeFactory: func(config.ForgeConfig) (forge.Client, error) { return ff, nil },
			Now:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}

	// Red, pending, and unreadable verdicts never enqueue.
	for _, tc := range []struct {
		name string
		sum  forge.CheckSummary
		err  error
		want daemon.DecisionKind
	}{
		{"red", forge.CheckSummary{Ref: sha, Verdict: contract.VerdictFail}, nil, daemon.DecisionRefuse},
		{"running", forge.CheckSummary{Ref: sha, Verdict: contract.VerdictPass, Running: true}, nil, daemon.DecisionDefer},
		{"unavailable", forge.CheckSummary{}, forge.ErrUnavailable, daemon.DecisionDefer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ff.summary, ff.summaryErr = tc.sum, tc.err
			rec, _ := mkRunner(st).PollOnce(ctx, target)
			if rec.Decision != tc.want {
				t.Fatalf("decision = %s, want %s (%s)", rec.Decision, tc.want, rec.Reason)
			}
			if q, err := st.ListQueue(ctx); err != nil || len(q) != 0 {
				t.Fatalf("queue = (%+v, %v), want empty", q, err)
			}
		})
	}

	// Green head polled twice and across a restart produces exactly one request.
	ff.summary, ff.summaryErr = forge.CheckSummary{Ref: sha, Verdict: contract.VerdictPass}, nil
	tr1 := mkRunner(st)
	rec1, err := tr1.PollOnce(ctx, target)
	if err != nil || rec1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("first green poll = (%+v, %v), want enqueue", rec1, err)
	}
	rec2, err := tr1.PollOnce(ctx, target)
	if err != nil || rec2.Decision != daemon.DecisionSkip {
		t.Fatalf("second green poll = (%+v, %v), want skip", rec2, err)
	}
	// Simulated restart: fresh TriggerRunner against same store/WAL.
	st2, _ := openTestStoreAndWAL(t, dir)
	if _, err := st2.Reconcile(ctx, nil, now); err != nil {
		t.Fatal(err)
	}
	rec3, err := mkRunner(st2).PollOnce(ctx, target)
	if err != nil || rec3.Decision != daemon.DecisionSkip {
		t.Fatalf("post-restart poll = (%+v, %v), want skip", rec3, err)
	}
	if q, err := st2.ListQueue(ctx); err != nil || len(q) != 1 {
		t.Fatalf("queue len = %d (err=%v), want 1", len(q), err)
	}
}

func TestTriggerRunnerPeriodicPlanSkipErrorAndDedup(t *testing.T) {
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
	mkRunner := func(enq daemon.Enqueuer) *daemon.TriggerRunner {
		t.Helper()
		tr, err := daemon.NewTriggerRunner(daemon.TriggerConfig{
			Targets:       []config.TargetConfig{target},
			Enqueuer:      enq,
			PlanDriverFor: func(string) (driver.Driver, error) { return drv, nil },
			Now:           func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}

	// Explicit empty stages means no work -> skip, no request.
	drv.resp = driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-plan",
		Outcome: contract.OutcomeOK, Stages: []driver.StageSpec{},
	}
	rec, err := mkRunner(st).PollOnce(ctx, target)
	if err != nil || rec.Decision != daemon.DecisionSkip {
		t.Fatalf("empty stages = (%+v, %v), want skip", rec, err)
	}
	if q, err := st.ListQueue(ctx); err != nil || len(q) != 0 {
		t.Fatalf("queue after empty plan = (%+v, %v), want empty", q, err)
	}

	// Absent/nil stages or driver error -> defer + error, never skip.
	drv.resp.Stages = nil
	rec, err = mkRunner(st).PollOnce(ctx, target)
	if err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("nil stages = (%+v, %v), want defer+err", rec, err)
	}
	drv.err = errors.New("driver boom")
	rec, err = mkRunner(st).PollOnce(ctx, target)
	if err == nil || rec.Decision != daemon.DecisionDefer {
		t.Fatalf("driver error = (%+v, %v), want defer+err", rec, err)
	}

	// Non-empty plan deduplicates by content (pins + stages) across repeats and restarts.
	drv.err = nil
	drv.resp = driver.Response{
		Protocol: driver.ProtocolVersion, Verb: driver.VerbPlan, RequestID: "plan-svc-plan",
		Outcome: contract.OutcomeOK,
		Pins:    map[string]string{"src-a": "aaa", "src-b": "bbb"},
		Stages:  []driver.StageSpec{{ID: "publish", Name: "publish"}},
	}
	tr1 := mkRunner(st)
	rec1, err := tr1.PollOnce(ctx, target)
	if err != nil || rec1.Decision != daemon.DecisionEnqueue {
		t.Fatalf("first non-empty plan = (%+v, %v), want enqueue", rec1, err)
	}
	// Different RequestID/time with identical pins+stages must still dedup.
	drv.resp.RequestID = "plan-svc-plan-2"
	now = now.Add(time.Hour)
	rec2, err := tr1.PollOnce(ctx, target)
	if err != nil || rec2.Decision != daemon.DecisionSkip {
		t.Fatalf("unchanged plan = (%+v, %v), want skip", rec2, err)
	}
	// Changed pins enqueue a new request.
	drv.resp.Pins = map[string]string{"src-a": "ccc", "src-b": "bbb"}
	rec3, err := tr1.PollOnce(ctx, target)
	if err != nil || rec3.Decision != daemon.DecisionEnqueue {
		t.Fatalf("changed pins plan = (%+v, %v), want enqueue", rec3, err)
	}
	if q, err := st.ListQueue(ctx); err != nil || len(q) != 2 {
		t.Fatalf("queue len = %d (err=%v), want 2", len(q), err)
	}
}

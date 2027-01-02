package daemon_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

type fakeHandle struct {
	meta   scope.ScopeMeta
	waitFn func(context.Context) (scope.RunResult, error)
}

func (h *fakeHandle) Meta() scope.ScopeMeta { return h.meta }

func (h *fakeHandle) Wait(ctx context.Context) (scope.RunResult, error) {
	return h.waitFn(ctx)
}

type fakeScopeState struct {
	handle   *fakeHandle
	live     bool
	stopped  bool
	stopErr  error
	onStop   func()
	stopCh   chan struct{}
	stopOnce sync.Once
}

func newFakeScope(id string, live bool, waitFn func(context.Context) (scope.RunResult, error)) *fakeScopeState {
	st := &fakeScopeState{live: live, stopCh: make(chan struct{})}
	st.handle = &fakeHandle{
		meta:   scope.ScopeMeta{RequestID: id, Backend: scope.BackendProcessGroup},
		waitFn: waitFn,
	}
	return st
}

type fakeBackend struct {
	mu         sync.Mutex
	scopes     map[string]*fakeScopeState
	starts     int
	stops      int
	startFn    func(context.Context, string, scope.ExecSpec, driver.Request) (daemon.ScopeHandle, error)
	onReattach func(id string)
	reattach   map[string]error
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		scopes:   make(map[string]*fakeScopeState),
		reattach: make(map[string]error),
	}
}

func (b *fakeBackend) Start(ctx context.Context, id string, s scope.ExecSpec, req driver.Request) (daemon.ScopeHandle, error) {
	b.mu.Lock()
	b.starts++
	fn := b.startFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, id, s, req)
	}
	b.mu.Lock()
	st := b.scopes[id]
	if st == nil {
		b.mu.Unlock()
		return nil, scope.ErrScopeNotFound
	}
	st.live = true
	h := st.handle
	b.mu.Unlock()
	return h, nil
}

func (b *fakeBackend) ListLive(context.Context) (map[string]bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]bool)
	for id, st := range b.scopes {
		if st.live {
			out[id] = true
		}
	}
	return out, nil
}

func (b *fakeBackend) Reattach(_ context.Context, id string) (daemon.ScopeHandle, bool, error) {
	b.mu.Lock()
	hook := b.onReattach
	b.mu.Unlock()
	if hook != nil {
		hook(id)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.reattach[id]; err != nil {
		return nil, false, err
	}
	st := b.scopes[id]
	if st == nil {
		return nil, false, nil
	}
	return st.handle, st.live, nil
}

func (b *fakeBackend) Stop(_ context.Context, id string) error {
	b.mu.Lock()
	b.stops++
	st := b.scopes[id]
	if st == nil {
		b.mu.Unlock()
		return scope.ErrScopeNotFound
	}
	hook := st.onStop
	stopErr := st.stopErr
	if stopErr != nil {
		b.mu.Unlock()
		if hook != nil {
			hook()
		}
		return stopErr
	}
	st.live = false
	st.stopped = true
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
	st.stopOnce.Do(func() { close(st.stopCh) })
	return nil
}

func (b *fakeBackend) put(id string, st *fakeScopeState) {
	b.mu.Lock()
	b.scopes[id] = st
	b.mu.Unlock()
}

func (b *fakeBackend) counts() (starts, stops int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.starts, b.stops
}

type fakeResolver struct {
	mu        sync.Mutex
	specs     map[string]daemon.TargetSpec
	errs      map[string]error
	onResolve func(store.Request)
}

func newFakeResolver() *fakeResolver {
	return &fakeResolver{
		specs: make(map[string]daemon.TargetSpec),
		errs:  make(map[string]error),
	}
}

func (r *fakeResolver) TargetMode(string) (string, bool) {
	return config.TargetModeExecute, true
}

func (r *fakeResolver) Resolve(_ context.Context, req store.Request) (daemon.TargetSpec, error) {
	r.mu.Lock()
	hook := r.onResolve
	err := r.errs[req.ID]
	spec, ok := r.specs[req.ID]
	r.mu.Unlock()
	if hook != nil {
		hook(req)
	}
	if err != nil {
		return daemon.TargetSpec{}, err
	}
	if ok {
		return spec, nil
	}
	return daemon.TargetSpec{
		Exec: scope.ExecSpec{Command: "/usr/bin/true"},
	}, nil
}

type fakeObserver struct {
	mu    sync.Mutex
	calls int
	fn    func(context.Context, driver.Request) (driver.Response, error)
}

func (o *fakeObserver) Observe(ctx context.Context, req driver.Request) (driver.Response, error) {
	o.mu.Lock()
	o.calls++
	fn := o.fn
	o.mu.Unlock()
	if fn == nil {
		return driver.Response{}, errors.New("unexpected observe call")
	}
	return fn(ctx, req)
}

func (o *fakeObserver) callCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.calls
}

type harness struct {
	t        *testing.T
	dir      string
	walLog   *wal.Log
	st       *store.Store
	backend  *fakeBackend
	resolver *fakeResolver
	observer *fakeObserver
	coord    *daemon.Coordinator
	now      time.Time
}

func newHarness(t *testing.T, withObserver bool) *harness {
	t.Helper()
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "daemon.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(context.Background(), filepath.Join(dir, "queue1.sqlite"), w)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	b := newFakeBackend()
	r := newFakeResolver()
	var obs *fakeObserver
	var obsIf daemon.Observer
	if withObserver {
		obs = &fakeObserver{}
		obsIf = obs
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c, err := daemon.New(daemon.Config{
		Store:        st,
		WAL:          w,
		Backend:      b,
		Resolver:     r,
		Observer:     obsIf,
		PollInterval: 10 * time.Millisecond,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	return &harness{
		t: t, dir: dir, walLog: w, st: st,
		backend: b, resolver: r, observer: obs, coord: c, now: now,
	}
}

func (h *harness) enqueue(key string, class contract.RequestClass, target string, resources ...string) store.Request {
	h.t.Helper()
	res, err := h.st.Enqueue(context.Background(), store.EnqueueInput{
		CallerID:       "test-caller",
		IdempotencyKey: key,
		Operation:      "deploy",
		TargetKey:      target,
		Class:          class,
		Resources:      resources,
		Now:            h.now,
	})
	if err != nil {
		h.t.Fatalf("Enqueue(%s): %v", key, err)
	}
	return res.Request
}

func runResp(id string, out contract.Outcome, st contract.RequestState, plans ...string) *driver.Response {
	return &driver.Response{
		Protocol:        driver.ProtocolVersion,
		Verb:            driver.VerbRun,
		RequestID:       id,
		Outcome:         out,
		State:           st,
		UnresolvedPlans: plans,
	}
}

func waitEvent(t *testing.T, ch <-chan daemon.Event, match func(daemon.Event) bool) daemon.Event {
	t.Helper()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("event channel closed before matching event")
			}
			if match(ev) {
				return ev
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for event")
		}
	}
}

func oversizedPlans() []string {
	plans := make([]string, 600)
	for i := range plans {
		plans[i] = fmt.Sprintf("plan-%04d-%s", i, strings.Repeat("p", 1024))
	}
	return plans
}

func TestCoordinatorHappyPathAndEvents(t *testing.T) {
	if daemon.WrapScopeManager(nil) != nil {
		t.Fatalf("WrapScopeManager(nil) must return nil")
	}
	h := newHarness(t, false)
	ctx := context.Background()
	req := h.enqueue("happy-1", contract.ClassDeploy, "service-alpha", "host:node-01.example.test")
	ch, unsub := h.coord.Subscribe(req.ID)
	defer unsub()
	defer unsub() // idempotent

	h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{
			RequestID: req.ID,
			ExitState: scope.ExitProven,
			Response:  runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded),
		}, nil
	}))

	claimed, err := h.coord.Step(ctx)
	if err != nil || !claimed {
		t.Fatalf("Step = (%t, %v), want (true, nil)", claimed, err)
	}
	waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })

	got, err := h.st.Get(ctx, req.ID)
	if err != nil || got.State != contract.StateSucceeded || got.Outcome != contract.OutcomeOK {
		t.Fatalf("got = (%+v, %v), want succeeded/ok", got, err)
	}
	snap, err := h.coord.Snapshot(ctx)
	if err != nil || !snap.Healthy || snap.NeedsReconcile || len(snap.Reservations) != 0 || len(snap.ActiveRequestIDs) != 0 {
		t.Fatalf("snap = (%+v, %v), want healthy with no locks", snap, err)
	}

	// Verify Run closes subscriber channels cleanly on exit.
	h.backend.mu.Lock()
	h.backend.scopes[req.ID].live = false
	h.backend.mu.Unlock()
	runCtx, cancel := context.WithCancel(ctx)
	allCh, allUnsub := h.coord.Subscribe("")
	defer allUnsub()
	done := make(chan error, 1)
	go func() { done <- h.coord.Run(runCtx) }()
	waitEvent(t, allCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventReconciled })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected subscriber channel closed after Run exit")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for subscriber channel close")
	}
}

func TestCoordinatorPartialAndFailClosedDowngrade(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()
	allCh, unsub := h.coord.Subscribe("")
	defer unsub()

	r1 := h.enqueue("partial-1", contract.ClassDeploy, "svc-a", "host:a.example.test")
	r2 := h.enqueue("downgrade-1", contract.ClassDeploy, "svc-b", "host:b.example.test")
	h.backend.put(r1.ID, newFakeScope(r1.ID, false, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{RequestID: r1.ID, ExitState: scope.ExitProven, Response: runResp(r1.ID, contract.OutcomeOK, contract.StatePartial, "plan-a")}, nil
	}))
	h.backend.put(r2.ID, newFakeScope(r2.ID, false, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{RequestID: r2.ID, ExitState: scope.ExitProven, Response: runResp(r2.ID, contract.OutcomeOK, contract.StateSucceeded, "plan-b")}, nil
	}))

	for range 2 {
		if claimed, err := h.coord.Step(ctx); err != nil || !claimed {
			t.Fatalf("Step = (%t, %v)", claimed, err)
		}
	}
	done := map[string]contract.RequestState{}
	for len(done) < 2 {
		ev := waitEvent(t, allCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
		done[ev.RequestID] = ev.State
	}
	for id, want := range map[string]string{r1.ID: "plan-a", r2.ID: "plan-b"} {
		got, err := h.st.Get(ctx, id)
		if err != nil || got.State != contract.StatePartial || !slices.Equal(got.UnresolvedPlans, []string{want}) {
			t.Fatalf("row %s = (%+v, %v), want partial with [%s]", id, got, err, want)
		}
	}
}

func TestCoordinatorFailedDeployLatchAndForeignMarker(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()

	// 1. Refusal before change (FOREIGN_MARKER_HELD, BUSY_RETRYABLE, invalid_request)
	// must NOT latch the ref; the ref stays retryable once contention clears.
	for _, tc := range []struct {
		name       string
		key        string
		target     string
		ref        string
		outcome    contract.Outcome
		state      contract.RequestState
		contention contract.ContentionCode
		owner      string
		summary    string
	}{
		{
			name: "foreign_marker", key: "dep-foreign", target: "svc-foreign", ref: "ref-v1",
			outcome: contract.OutcomeRefused, state: contract.StateRefused,
			contention: contract.ContentionForeignMarkerHeld, owner: "external-run", summary: "marker held",
		},
		{
			name: "busy_retryable", key: "dep-busy", target: "svc-busy-ref", ref: "ref-v2",
			outcome: contract.OutcomeRefused, state: contract.StateRefused,
			contention: contract.ContentionBusyRetryable, summary: "lock busy",
		},
		{
			name: "invalid_request", key: "dep-invalid", target: "svc-invalid", ref: "ref-v3",
			outcome: contract.OutcomeInvalidRequest, state: contract.StateRefused,
			summary: "bad request",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r1 := h.enqueue(tc.key, contract.ClassDeploy, tc.target, "host:"+tc.target+".example.test")
			h.resolver.specs[r1.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: tc.ref}
			ch1, u1 := h.coord.Subscribe(r1.ID)
			defer u1()
			h.backend.put(r1.ID, newFakeScope(r1.ID, false, func(context.Context) (scope.RunResult, error) {
				resp := runResp(r1.ID, tc.outcome, tc.state)
				resp.Contention = tc.contention
				resp.ContentionOwner = tc.owner
				resp.Summary = tc.summary
				return scope.RunResult{RequestID: r1.ID, ExitState: scope.ExitProven, Response: resp}, nil
			}))
			if _, err := h.coord.Step(ctx); err != nil {
				t.Fatalf("Step(%s): %v", tc.key, err)
			}
			wantKind := daemon.EventCompleted
			if tc.outcome == contract.OutcomeRefused {
				wantKind = daemon.EventRefused
			}
			ev := waitEvent(t, ch1, func(ev daemon.Event) bool { return ev.Kind == wantKind })
			if ev.Contention != tc.contention || ev.State != contract.StateFailed || ev.Outcome != tc.outcome {
				t.Fatalf("unexpected refusal event: %+v", ev)
			}
			held, err := h.st.IsFailedDeployHeld(ctx, tc.target, tc.ref)
			if err != nil || held {
				t.Fatalf("IsFailedDeployHeld(%s, %s) = (%t, %v), want (false, nil)", tc.target, tc.ref, held, err)
			}

			rRetry := h.enqueue(tc.key+"-retry", contract.ClassDeploy, tc.target, "host:"+tc.target+".example.test")
			h.resolver.specs[rRetry.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: tc.ref}
			h.backend.put(rRetry.ID, newFakeScope(rRetry.ID, false, func(context.Context) (scope.RunResult, error) {
				return scope.RunResult{RequestID: rRetry.ID, ExitState: scope.ExitProven, Response: runResp(rRetry.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
			}))
			startsBefore, _ := h.backend.counts()
			if claimed, err := h.coord.Step(ctx); err != nil || !claimed {
				t.Fatalf("Step(%s-retry) = (%t, %v)", tc.key, claimed, err)
			}
			startsAfter, _ := h.backend.counts()
			if startsAfter != startsBefore+1 {
				t.Fatalf("refused deploy retry must launch scope: starts %d -> %d", startsBefore, startsAfter)
			}
		})
	}

	// 2. Deploy that fails after starting (OutcomeOK + StateFailed) records the latch.
	rFail := h.enqueue("dep-fail", contract.ClassDeploy, "svc-latch", "host:l1.example.test")
	h.resolver.specs[rFail.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-v1"}
	chFail, uFail := h.coord.Subscribe(rFail.ID)
	defer uFail()
	h.backend.put(rFail.ID, newFakeScope(rFail.ID, false, func(context.Context) (scope.RunResult, error) {
		resp := runResp(rFail.ID, contract.OutcomeOK, contract.StateFailed)
		resp.Summary = "apply failed"
		return scope.RunResult{RequestID: rFail.ID, ExitState: scope.ExitProven, Response: resp}, nil
	}))
	if _, err := h.coord.Step(ctx); err != nil {
		t.Fatalf("Step(dep-fail): %v", err)
	}
	ev := waitEvent(t, chFail, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
	if ev.State != contract.StateFailed || ev.Outcome != contract.OutcomeOK {
		t.Fatalf("unexpected failed deploy event: %+v", ev)
	}
	held, err := h.st.IsFailedDeployHeld(ctx, "svc-latch", "ref-v1")
	if err != nil || !held {
		t.Fatalf("IsFailedDeployHeld = (%t, %v), want (true, nil)", held, err)
	}

	// 3. Subsequent deploy of the latched ref is refused without starting a scope.
	r2 := h.enqueue("dep-held", contract.ClassDeploy, "svc-latch", "host:l1.example.test")
	h.resolver.specs[r2.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-v1"}
	startsBefore, _ := h.backend.counts()
	if claimed, err := h.coord.Step(ctx); err != nil || !claimed {
		t.Fatalf("Step(dep-held) = (%t, %v)", claimed, err)
	}
	startsAfter, _ := h.backend.counts()
	if startsAfter != startsBefore {
		t.Fatalf("held deploy must not launch scope: starts %d -> %d", startsBefore, startsAfter)
	}
	got2, err := h.st.Get(ctx, r2.ID)
	if err != nil || got2.State != contract.StateFailed || got2.Outcome != contract.OutcomeRefused {
		t.Fatalf("got2 = (%+v, %v), want failed/refused", got2, err)
	}
}

func TestCoordinatorBusyRetryableContention(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()
	release := make(chan struct{})
	r1 := h.enqueue("busy-1", contract.ClassDeploy, "svc-busy", "host:shared.example.test")
	r2 := h.enqueue("busy-2", contract.ClassDeploy, "svc-busy", "host:shared.example.test")
	ch1, u1 := h.coord.Subscribe(r1.ID)
	defer u1()
	ch2, u2 := h.coord.Subscribe(r2.ID)
	defer u2()

	h.backend.put(r1.ID, newFakeScope(r1.ID, false, func(ctx context.Context) (scope.RunResult, error) {
		select {
		case <-release:
			return scope.RunResult{RequestID: r1.ID, ExitState: scope.ExitProven, Response: runResp(r1.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		case <-ctx.Done():
			return scope.RunResult{}, ctx.Err()
		}
	}))
	if claimed, err := h.coord.Step(ctx); err != nil || !claimed {
		t.Fatalf("Step(r1) = (%t, %v)", claimed, err)
	}
	claimed, err := h.coord.Step(ctx)
	if err != nil || claimed {
		t.Fatalf("Step(r2) = (%t, %v), want (false, nil)", claimed, err)
	}
	ev := waitEvent(t, ch2, func(ev daemon.Event) bool { return ev.Kind == daemon.EventContention })
	if ev.Contention != contract.ContentionBusyRetryable {
		t.Fatalf("got contention %q, want %q", ev.Contention, contract.ContentionBusyRetryable)
	}
	close(release)
	waitEvent(t, ch1, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
}

func TestCoordinatorRestartReattachLiveAndShutdownLeavesAlive(t *testing.T) {
	h := newHarness(t, true)
	ctx := context.Background()
	req := h.enqueue("live-restart", contract.ClassDeploy, "svc-live", "host:live.example.test")

	// Simulate crash after ClaimNext + Start committed to WAL/DB.
	claim, err := h.st.ClaimNext(ctx, h.now)
	if err != nil || !claim.Claimed {
		t.Fatalf("ClaimNext: %+v %v", claim, err)
	}
	if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
		t.Fatalf("MarkStarted: %v", err)
	}

	finish := make(chan struct{})
	h.backend.put(req.ID, newFakeScope(req.ID, true, func(ctx context.Context) (scope.RunResult, error) {
		select {
		case <-finish:
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		case <-ctx.Done():
			return scope.RunResult{}, ctx.Err()
		}
	}))

	// Daemon 1 starts, reattaches live scope, then cancels without Stop or uncertain.
	runCtx, cancel := context.WithCancel(ctx)
	allCh, u := h.coord.Subscribe(req.ID)
	defer u()
	done := make(chan error, 1)
	go func() { done <- h.coord.Run(runCtx) }()
	waitEvent(t, allCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventReattached })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", err)
	}
	starts, stops := h.backend.counts()
	if starts != 0 || stops != 0 {
		t.Fatalf("expected 0 starts and 0 stops on shutdown, got starts=%d stops=%d", starts, stops)
	}
	if got, err := h.st.Get(ctx, req.ID); err != nil || got.State != contract.StateRunning {
		t.Fatalf("row after shutdown = (%+v, %v), want running", got, err)
	}

	// Daemon 2 reattaches and completes once scope finishes.
	c2, err := daemon.New(daemon.Config{
		Store: h.st, WAL: h.walLog, Backend: h.backend, Resolver: h.resolver, Observer: h.observer,
		PollInterval: 10 * time.Millisecond, Now: func() time.Time { return h.now },
	})
	if err != nil {
		t.Fatalf("daemon.New(2): %v", err)
	}
	ch2, u2 := c2.Subscribe(req.ID)
	defer u2()
	if err := c2.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(2): %v", err)
	}
	close(finish)
	waitEvent(t, ch2, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
	if starts, _ = h.backend.counts(); starts != 0 || h.observer.callCount() != 0 {
		t.Fatalf("expected 0 starts and 0 observe calls, got starts=%d observe=%d", starts, h.observer.callCount())
	}
}

func TestCoordinatorRestartFinishedScopeSkipsObserveAndRerun(t *testing.T) {
	h := newHarness(t, true)
	ctx := context.Background()
	req := h.enqueue("fin-restart", contract.ClassDeploy, "svc-fin", "host:fin.example.test")
	if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
		t.Fatalf("MarkStarted: %v", err)
	}
	h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
		return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
	}))
	if err := h.coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got, err := h.st.Get(ctx, req.ID)
	if err != nil || got.State != contract.StateSucceeded {
		t.Fatalf("got = (%+v, %v), want succeeded", got, err)
	}
	starts, _ := h.backend.counts()
	if starts != 0 || h.observer.callCount() != 0 {
		t.Fatalf("expected 0 starts and 0 observe calls, got starts=%d observe=%d", starts, h.observer.callCount())
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
		t.Fatalf("locks = (%v, %v), want empty", locks, err)
	}
}

func TestCoordinatorLostScopeObserve(t *testing.T) {
	h := newHarness(t, true)
	ctx := context.Background()
	req := h.enqueue("lost-1", contract.ClassDeploy, "svc-lost", "host:lost.example.test")
	if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
		t.Fatalf("MarkStarted: %v", err)
	}

	// First observation reports Alive=true -> stays uncertain holding lock.
	h.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
		if r.Verb != driver.VerbObserve || r.ScopeID != req.ID {
			t.Fatalf("unexpected observe req: %+v", r)
		}
		return driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
			Outcome: contract.OutcomeOK, Observed: &driver.ObserveStatus{Alive: true},
		}, nil
	}
	if err := h.coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(alive): %v", err)
	}
	got, err := h.st.Get(ctx, req.ID)
	if err != nil || got.State != contract.StateUncertain {
		t.Fatalf("got = (%+v, %v), want uncertain", got, err)
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 1 {
		t.Fatalf("locks = (%v, %v), want 1 held", locks, err)
	}

	// Second observation reports exited + succeeded -> resolves ViaReconcile and releases lock.
	h.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
		return driver.Response{
			Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
			Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
			Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded},
		}, nil
	}
	resolved, err := h.coord.ReconcileUncertain(ctx, req.ID)
	if err != nil || resolved.State != contract.StateSucceeded {
		t.Fatalf("ReconcileUncertain = (%+v, %v), want succeeded", resolved, err)
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
		t.Fatalf("locks = (%v, %v), want empty", locks, err)
	}
}

func TestCoordinatorOverrideStopAndTeardownFailure(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()

	// 1. Failed Stop aborts override and keeps reservations held.
	rFail := h.enqueue("ov-fail", contract.ClassDeploy, "svc-ovf", "host:ovf.example.test")
	var stFail *fakeScopeState
	stFail = newFakeScope(rFail.ID, false, func(ctx context.Context) (scope.RunResult, error) {
		select {
		case <-stFail.stopCh:
			return scope.RunResult{RequestID: rFail.ID, ExitState: scope.ExitProven, Stopped: true}, nil
		case <-ctx.Done():
			return scope.RunResult{}, ctx.Err()
		}
	})
	stFail.stopErr = scope.ErrTeardownFailed
	h.backend.put(rFail.ID, stFail)
	if _, err := h.coord.Step(ctx); err != nil {
		t.Fatalf("Step(ov-fail): %v", err)
	}
	if _, err := h.coord.Override(ctx, rFail.ID, "abort", contract.OutcomeCanceled); !errors.Is(err, scope.ErrTeardownFailed) {
		t.Fatalf("Override err = %v, want ErrTeardownFailed", err)
	}
	if got, err := h.st.Get(ctx, rFail.ID); err != nil || got.State != contract.StateRunning {
		t.Fatalf("row after failed stop = (%+v, %v), want running", got, err)
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 1 {
		t.Fatalf("locks after failed stop = (%v, %v), want 1", locks, err)
	}
	// Cleanly stop watcher via a succeeded override once Stop succeeds.
	h.backend.mu.Lock()
	stFail.stopErr = nil
	h.backend.mu.Unlock()
	ov, err := h.coord.Override(ctx, rFail.ID, "operator canceled", contract.OutcomeCanceled)
	if err != nil || ov.State != contract.StateFailed || ov.Outcome != contract.OutcomeCanceled {
		t.Fatalf("Override = (%+v, %v), want failed/canceled", ov, err)
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
		t.Fatalf("locks after override = (%v, %v), want empty", locks, err)
	}

	// 2. Also exercise live Stop path with a separate running scope.
	rLive := h.enqueue("ov-live", contract.ClassDeploy, "svc-ovl", "host:ovl.example.test")
	stLive := newFakeScope(rLive.ID, false, nil)
	stLive.handle.waitFn = func(context.Context) (scope.RunResult, error) {
		<-stLive.stopCh
		return scope.RunResult{RequestID: rLive.ID, ExitState: scope.ExitProven, Stopped: true}, nil
	}
	h.backend.put(rLive.ID, stLive)
	if _, err := h.coord.Step(ctx); err != nil {
		t.Fatalf("Step(ov-live): %v", err)
	}
	ov2, err := h.coord.Override(ctx, rLive.ID, "stop live", contract.OutcomeCanceled)
	if err != nil || ov2.State != contract.StateFailed || ov2.Outcome != contract.OutcomeCanceled {
		t.Fatalf("Override(live) = (%+v, %v), want failed/canceled", ov2, err)
	}
}

func TestCoordinatorDBOutageWALFallbackAndSwapStore(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()
	req := h.enqueue("wal-fb", contract.ClassDeploy, "svc-fb", "host:fb.example.test")
	ch, unsub := h.coord.Subscribe(req.ID)
	defer unsub()

	release := make(chan struct{})
	h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
		<-release
		return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
	}))
	if _, err := h.coord.Step(ctx); err != nil {
		t.Fatalf("Step: %v", err)
	}
	waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })

	// Simulate DB outage before finalize.
	if err := h.st.Close(); err != nil {
		t.Fatalf("Close db1: %v", err)
	}
	close(release)
	waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventWALFallback })

	termCount := 0
	for _, ev := range h.walLog.Events() {
		if ev.RequestID == req.ID && ev.Kind == wal.EventTerminal {
			termCount++
		}
	}
	if termCount != 1 {
		t.Fatalf("WAL terminal count = %d, want 1", termCount)
	}

	// Swap in a fresh lagging DB2 sharing the WAL; Reconcile aligns DB2 to WAL.
	db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue2.sqlite"), h.walLog)
	if err != nil {
		t.Fatalf("OpenSQLite(db2): %v", err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if err := h.coord.SwapStore(db2); err != nil {
		t.Fatalf("SwapStore: %v", err)
	}
	if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
		t.Fatalf("snap before reconcile = (%+v, %v), want unhealthy & needsReconcile", snap, err)
	}
	h.backend.mu.Lock()
	h.backend.scopes[req.ID].live = false
	h.backend.mu.Unlock()
	if err := h.coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(db2): %v", err)
	}
	got, err := db2.Get(ctx, req.ID)
	if err != nil || got.State != contract.StateSucceeded || got.Outcome != contract.OutcomeOK {
		t.Fatalf("db2 row = (%+v, %v), want succeeded/ok", got, err)
	}
	if snap, err := h.coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile || len(snap.Reservations) != 0 {
		t.Fatalf("snap after swap/reconcile = (%+v, %v)", snap, err)
	}
}

func TestCoordinatorStartErrorClassification(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()

	// 1. Pre-launch error marks failed/invalid_request and releases reservations.
	rInvalid := h.enqueue("start-invalid", contract.ClassDeploy, "svc-s1", "host:s1.example.test")
	h.backend.startFn = func(context.Context, string, scope.ExecSpec, driver.Request) (daemon.ScopeHandle, error) {
		return nil, scope.ErrInvalidConfig
	}
	if _, err := h.coord.Step(ctx); !errors.Is(err, scope.ErrInvalidConfig) {
		t.Fatalf("Step(invalid) err = %v, want ErrInvalidConfig", err)
	}
	gotInv, err := h.st.Get(ctx, rInvalid.ID)
	if err != nil || gotInv.State != contract.StateFailed || gotInv.Outcome != contract.OutcomeInvalidRequest {
		t.Fatalf("gotInv = (%+v, %v), want failed/invalid_request", gotInv, err)
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
		t.Fatalf("locks after pre-launch error = (%v, %v), want empty", locks, err)
	}

	// 2. ErrScopeExists and ambiguous I/O mark uncertain holding reservations.
	for _, tc := range []struct {
		key string
		err error
	}{
		{"start-exists", scope.ErrScopeExists},
		{"start-ambig", errors.New("broken pipe")},
	} {
		req := h.enqueue(tc.key, contract.ClassDeploy, "svc-"+tc.key, "host:"+tc.key+".example.test")
		h.backend.startFn = func(context.Context, string, scope.ExecSpec, driver.Request) (daemon.ScopeHandle, error) {
			return nil, tc.err
		}
		if _, err := h.coord.Step(ctx); !errors.Is(err, tc.err) {
			t.Fatalf("Step(%s) err = %v, want %v", tc.key, err, tc.err)
		}
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateUncertain {
			t.Fatalf("got(%s) = (%+v, %v), want uncertain", tc.key, got, err)
		}
	}
	if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 2 {
		t.Fatalf("locks after ambiguous start errors = (%v, %v), want 2 held", locks, err)
	}
}

func TestCoordinatorReviewRegressions(t *testing.T) {
	t.Run("restart_live_deploy_fails_and_latches", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("reg-live", contract.ClassDeploy, "svc-reg-live", "host:rl.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.SetDeployRef(ctx, req.ID, "ref-rl", h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}
		finish := make(chan struct{})
		h.backend.put(req.ID, newFakeScope(req.ID, true, func(context.Context) (scope.RunResult, error) {
			<-finish
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateFailed)}, nil
		}))
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		close(finish)
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })

		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-reg-live", "ref-rl"); err != nil || !held {
			t.Fatalf("expected ref-rl held, got (%t, %v)", held, err)
		}
		next := h.enqueue("reg-live-2", contract.ClassDeploy, "svc-reg-live", "host:rl.example.test")
		h.resolver.specs[next.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-rl"}
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(next): %v", err)
		}
		if got, err := h.st.Get(ctx, next.ID); err != nil || got.State != contract.StateFailed || got.Outcome != contract.OutcomeRefused {
			t.Fatalf("next = (%+v, %v), want failed/refused", got, err)
		}
	})

	t.Run("restart_finished_failed_deploy_latches", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("reg-fin", contract.ClassDeploy, "svc-reg-fin", "host:rf.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.SetDeployRef(ctx, req.ID, "ref-rf", h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateFailed)}, nil
		}))
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-reg-fin", "ref-rf"); err != nil || !held {
			t.Fatalf("expected ref-rf held, got (%t, %v)", held, err)
		}
	})

	t.Run("lost_deploy_observed_failed_latches", func(t *testing.T) {
		h := newHarness(t, true)
		ctx := context.Background()
		req := h.enqueue("reg-obs", contract.ClassDeploy, "svc-reg-obs", "host:ro.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.SetDeployRef(ctx, req.ID, "ref-ro", h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
			return driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
				Outcome: contract.OutcomeOK, State: contract.StateFailed,
				Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateFailed},
			}, nil
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-reg-obs", "ref-ro"); err != nil || !held {
			t.Fatalf("expected ref-ro held, got (%t, %v)", held, err)
		}
	})

	t.Run("db_outage_complete_wal_latch_replayed_on_db2", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("reg-wal", contract.ClassDeploy, "svc-reg-wal", "host:rw.example.test")
		h.resolver.specs[req.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-rw"}
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()

		release := make(chan struct{})
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			<-release
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateFailed)}, nil
		}))
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })
		if err := h.st.Close(); err != nil {
			t.Fatal(err)
		}
		close(release)
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventWALFallback })

		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-reg-wal.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		h.backend.mu.Lock()
		h.backend.scopes[req.ID].live = false
		h.backend.mu.Unlock()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		if held, err := db2.IsFailedDeployHeld(ctx, "svc-reg-wal", "ref-rw"); err != nil || !held {
			t.Fatalf("expected ref-rw held on db2, got (%t, %v)", held, err)
		}
		next, err := h.coord.Enqueue(ctx, store.EnqueueInput{
			CallerID: "c", IdempotencyKey: "k-next", Operation: "deploy", TargetKey: "svc-reg-wal",
			Class: contract.ClassDeploy, Resources: []string{"host:rw.example.test"}, Now: h.now,
		})
		if err != nil {
			t.Fatal(err)
		}
		h.resolver.specs[next.Request.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-rw"}
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(next on db2): %v", err)
		}
		if got, err := db2.Get(ctx, next.Request.ID); err != nil || got.State != contract.StateFailed || got.Outcome != contract.OutcomeRefused {
			t.Fatalf("next on db2 = (%+v, %v), want failed/refused", got, err)
		}
	})

	t.Run("restart_finished_unproven_or_invalid_keeps_uncertain_healthy", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			res  scope.RunResult
			err  error
		}{
			{"unproven", scope.RunResult{ExitState: scope.ExitUnproven}, nil},
			{"invalid", scope.RunResult{ExitState: scope.ExitProven, Response: &driver.Response{Protocol: "wrong"}}, nil},
			{"too_large", scope.RunResult{ExitState: scope.ExitProven}, scope.ErrOutputTooLarge},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newHarness(t, false)
				ctx := context.Background()
				stuck := h.enqueue("stuck-"+tc.name, contract.ClassDeploy, "svc-stuck", "host:stuck.example.test")
				if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
					t.Fatal(err)
				}
				if _, err := h.st.MarkStarted(ctx, stuck.ID, h.now); err != nil {
					t.Fatal(err)
				}
				other := h.enqueue("other-"+tc.name, contract.ClassCheck, "svc-other", "host:other.example.test")
				res := tc.res
				res.RequestID = stuck.ID
				h.backend.put(stuck.ID, newFakeScope(stuck.ID, false, func(context.Context) (scope.RunResult, error) {
					return res, tc.err
				}))
				h.backend.put(other.ID, newFakeScope(other.ID, false, func(context.Context) (scope.RunResult, error) {
					return scope.RunResult{RequestID: other.ID, ExitState: scope.ExitProven, Response: runResp(other.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
				}))

				runCtx, cancel := context.WithCancel(ctx)
				otherCh, unsub := h.coord.Subscribe(other.ID)
				defer unsub()
				done := make(chan error, 1)
				go func() { done <- h.coord.Run(runCtx) }()
				waitEvent(t, otherCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("Run err = %v, want context.Canceled", err)
				}

				snap, err := h.coord.Snapshot(ctx)
				if err != nil || !snap.Healthy || snap.NeedsReconcile || snap.UncertainCount != 1 || len(snap.Reservations) != 1 {
					t.Fatalf("snap = (%+v, %v), want healthy with 1 uncertain lock", snap, err)
				}
				gotStuck, err := h.st.Get(ctx, stuck.ID)
				if err != nil || gotStuck.State != contract.StateUncertain {
					t.Fatalf("stuck = (%+v, %v), want uncertain", gotStuck, err)
				}
				gotOther, err := h.st.Get(ctx, other.ID)
				if err != nil || gotOther.State != contract.StateSucceeded {
					t.Fatalf("other = (%+v, %v), want succeeded", gotOther, err)
				}
			})
		}
	})

	t.Run("override_db_outage_appends_wal_override_and_reconciles", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("reg-ov", contract.ClassDeploy, "svc-reg-ov", "host:rov.example.test")
		var st *fakeScopeState
		st = newFakeScope(req.ID, false, func(ctx context.Context) (scope.RunResult, error) {
			select {
			case <-st.stopCh:
				return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Stopped: true}, nil
			case <-ctx.Done():
				return scope.RunResult{}, ctx.Err()
			}
		})
		h.backend.put(req.ID, st)
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })
		if err := h.st.Close(); err != nil {
			t.Fatal(err)
		}

		if _, err := h.coord.Override(ctx, req.ID, "emergency stop", contract.OutcomeCanceled); err == nil {
			t.Fatalf("expected Override error during DB outage")
		}
		var ovCount int
		for _, ev := range h.walLog.Events() {
			if ev.RequestID == req.ID && ev.Kind == wal.EventOverride {
				ovCount++
			}
		}
		if ovCount != 1 {
			t.Fatalf("WAL EventOverride count = %d, want 1", ovCount)
		}

		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-reg-ov.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap before reconcile = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		got, err := db2.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateFailed || got.Outcome != contract.OutcomeCanceled || got.Reason != "emergency stop" {
			t.Fatalf("db2 row = (%+v, %v), want failed/canceled", got, err)
		}
		if locks, err := db2.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("db2 locks = (%v, %v), want empty", locks, err)
		}
	})

	t.Run("set_deploy_ref_db_outage_marks_uncertain_not_refused", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		dbPath := filepath.Join(h.dir, "queue1.sqlite")
		blocker, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("sql.Open(blocker): %v", err)
		}
		defer func() { _ = blocker.Close() }()
		var blockerTx *sql.Tx
		defer func() {
			if blockerTx != nil {
				_ = blockerTx.Rollback()
			}
		}()

		req := h.enqueue("reg-set-outage", contract.ClassDeploy, "svc-set-outage", "host:so.example.test")
		h.resolver.specs[req.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-set-outage"}
		// Hold a SQLite write transaction so WAL read IsFailedDeployHeld succeeds
		// while the SetDeployRef write fails with SQLITE_BUSY after busy_timeout.
		h.resolver.onResolve = func(r store.Request) {
			if r.ID != req.ID {
				return
			}
			tx, txErr := blocker.BeginTx(ctx, nil)
			if txErr != nil {
				t.Errorf("BeginTx(blocker): %v", txErr)
				return
			}
			if _, execErr := tx.ExecContext(ctx, "UPDATE requests SET updated_at = updated_at WHERE id = ?", req.ID); execErr != nil {
				_ = tx.Rollback()
				t.Errorf("blocker UPDATE: %v", execErr)
				return
			}
			blockerTx = tx
		}
		_, stepErr := h.coord.Step(ctx)
		if stepErr == nil {
			t.Fatalf("expected Step error during SetDeployRef DB write outage")
		}
		if blockerTx != nil {
			_ = blockerTx.Rollback()
			blockerTx = nil
		}
		if starts, _ := h.backend.counts(); starts != 0 {
			t.Fatalf("expected 0 scope starts, got %d", starts)
		}
		var uncCount, termCount int
		var uncReason string
		for _, ev := range h.walLog.Events() {
			if ev.RequestID != req.ID {
				continue
			}
			switch ev.Kind {
			case wal.EventUncertain:
				uncCount++
				uncReason = ev.Reason
			case wal.EventTerminal, wal.EventOverride:
				termCount++
			}
		}
		if uncCount != 1 || termCount != 0 || !strings.HasPrefix(uncReason, "set deploy_ref failed:") {
			t.Fatalf("WAL counts = (uncertain=%d, terminal=%d, reason=%q), want (1, 0, set deploy_ref failed:...)", uncCount, termCount, uncReason)
		}
		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-set-outage.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		got, err := db2.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateUncertain {
			t.Fatalf("db2 row = (%+v, %v), want uncertain", got, err)
		}
		if locks, err := db2.ListReservations(ctx); err != nil || len(locks) != 1 {
			t.Fatalf("db2 locks = (%v, %v), want 1 held", locks, err)
		}

		// Validation errors on SetDeployRef still fail pre-launch and release locks.
		h2 := newHarness(t, false)
		reqBad := h2.enqueue("reg-set-invalid", contract.ClassDeploy, "svc-set-invalid", "host:si.example.test")
		h2.resolver.specs[reqBad.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: strings.Repeat("x", 4097)}
		if _, err := h2.coord.Step(ctx); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("Step(invalid ref) err = %v, want ErrInvalidRequest", err)
		}
		if starts, _ := h2.backend.counts(); starts != 0 {
			t.Fatalf("expected 0 scope starts on invalid ref, got %d", starts)
		}
		gotBad, err := h2.st.Get(ctx, reqBad.ID)
		if err != nil || gotBad.State != contract.StateFailed || gotBad.Outcome != contract.OutcomeInvalidRequest {
			t.Fatalf("invalid ref row = (%+v, %v), want failed/invalid_request", gotBad, err)
		}
		if locks, err := h2.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("invalid ref locks = (%v, %v), want empty", locks, err)
		}
	})

	t.Run("enqueue_replay_succeeds_after_step_populates_deploy_ref", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("reg-replay", contract.ClassDeploy, "svc-replay", "host:rp.example.test")
		h.resolver.specs[req.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-replay"}
		release := make(chan struct{})
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			<-release
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		}))
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })

		replay, err := h.coord.Enqueue(ctx, store.EnqueueInput{
			CallerID:       "test-caller",
			IdempotencyKey: "reg-replay",
			Operation:      "deploy",
			TargetKey:      "svc-replay",
			Class:          contract.ClassDeploy,
			Resources:      []string{"host:rp.example.test"},
			Now:            h.now,
		})
		if err != nil || !replay.Reused || replay.Request.ID != req.ID || replay.Request.DeployRef != "ref-replay" || replay.Request.CallerDeployRef != "" {
			t.Fatalf("replay = (%+v, %v), want reused with deploy_ref=ref-replay", replay, err)
		}
		close(release)
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
	})

	t.Run("resolve_cancel_and_transient_do_not_terminalize", func(t *testing.T) {
		ctx := context.Background()

		// Cancellation leaves the claimed request non-terminal and marks unhealthy.
		hCancel := newHarness(t, false)
		rCancel := hCancel.enqueue("res-cancel", contract.ClassDeploy, "svc-rc", "host:rc.example.test")
		hCancel.resolver.errs[rCancel.ID] = context.Canceled
		if _, err := hCancel.coord.Step(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Step(cancel) err = %v, want context.Canceled", err)
		}
		if got, err := hCancel.st.Get(ctx, rCancel.ID); err != nil || got.State != contract.StateRunning {
			t.Fatalf("cancel row = (%+v, %v), want running", got, err)
		}
		if snap, err := hCancel.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile || len(snap.Reservations) != 1 {
			t.Fatalf("cancel snap = (%+v, %v), want unhealthy & 1 lock", snap, err)
		}

		// Transient error marks uncertain (holding locks), not terminal failed/refused.
		hTrans := newHarness(t, false)
		rTrans := hTrans.enqueue("res-trans", contract.ClassDeploy, "svc-rt", "host:rt.example.test")
		hTrans.resolver.errs[rTrans.ID] = errors.New("temporary dns error")
		if _, err := hTrans.coord.Step(ctx); err == nil {
			t.Fatalf("expected transient resolve error")
		}
		if got, err := hTrans.st.Get(ctx, rTrans.ID); err != nil || got.State != contract.StateUncertain {
			t.Fatalf("transient row = (%+v, %v), want uncertain", got, err)
		}
		if locks, err := hTrans.st.ListReservations(ctx); err != nil || len(locks) != 1 {
			t.Fatalf("transient locks = (%v, %v), want 1 held", locks, err)
		}

		// Validation error still terminalizes as failed/invalid_request and releases locks.
		hVal := newHarness(t, false)
		rVal := hVal.enqueue("res-val", contract.ClassDeploy, "svc-rv", "host:rv.example.test")
		hVal.resolver.errs[rVal.ID] = store.ErrInvalidRequest
		if _, err := hVal.coord.Step(ctx); !errors.Is(err, store.ErrInvalidRequest) {
			t.Fatalf("Step(validation) err = %v, want ErrInvalidRequest", err)
		}
		if got, err := hVal.st.Get(ctx, rVal.ID); err != nil || got.State != contract.StateFailed || got.Outcome != contract.OutcomeInvalidRequest {
			t.Fatalf("validation row = (%+v, %v), want failed/invalid_request", got, err)
		}
		if locks, err := hVal.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("validation locks = (%v, %v), want empty", locks, err)
		}
	})

	t.Run("claim_next_error_marks_unhealthy", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("claim-err", contract.ClassDeploy, "svc-ce", "host:ce.example.test")
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		blocker, err := sql.Open("sqlite", filepath.Join(h.dir, "queue1.sqlite"))
		if err != nil {
			t.Fatalf("sql.Open(blocker): %v", err)
		}
		defer func() { _ = blocker.Close() }()
		tx, err := blocker.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx(blocker): %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, "UPDATE requests SET updated_at = updated_at WHERE id = ?", req.ID); err != nil {
			t.Fatalf("blocker UPDATE: %v", err)
		}

		if _, err := h.coord.Step(ctx); err == nil {
			t.Fatalf("expected Step error on locked SQLite ClaimNext")
		}
		snap, err := h.coord.Snapshot(ctx)
		if err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after ClaimNext error = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
	})

	t.Run("oversized_reason_truncated_within_wal_limit", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("big-reason", contract.ClassDeploy, "svc-br", "host:br.example.test")
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			resp := runResp(req.ID, contract.OutcomeOK, contract.StateFailed)
			resp.Summary = strings.Repeat("s", (1<<20)+1024)
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: resp}, nil
		}))
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		ev := waitEvent(t, ch, func(ev daemon.Event) bool {
			return ev.Kind == daemon.EventCompleted || ev.Kind == daemon.EventWALFallback
		})
		if ev.Kind != daemon.EventCompleted {
			t.Fatalf("expected EventCompleted, got %+v", ev)
		}
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateFailed || len(got.Reason) == 0 || len(got.Reason) > 4096 {
			t.Fatalf("got = (state=%s, reasonLen=%d, err=%v), want failed with 1..4096 byte reason", got.State, len(got.Reason), err)
		}
	})

	t.Run("event_start_persisted_before_backend_start_with_ref", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("start-before-wal", contract.ClassDeploy, "svc-sbw", "host:sbw.example.test")
		h.resolver.specs[req.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-sbw"}

		sawStartInWAL := false
		sawTargetRef := false
		h.backend.startFn = func(_ context.Context, id string, _ scope.ExecSpec, _ driver.Request) (daemon.ScopeHandle, error) {
			for _, ev := range h.walLog.Events() {
				if ev.RequestID == id && ev.Kind == wal.EventStart {
					sawStartInWAL = true
					if ev.TargetKey == "svc-sbw" && ev.DeployRef == "ref-sbw" {
						sawTargetRef = true
					}
				}
			}
			// Simulate crash immediately after scope launch.
			return nil, errors.New("crash after start")
		}
		if _, err := h.coord.Step(ctx); err == nil {
			t.Fatalf("expected ambiguous start error")
		}
		if !sawStartInWAL || !sawTargetRef {
			t.Fatalf("expected EventStart with target/ref in WAL before Backend.Start (sawStart=%t sawRef=%t)", sawStartInWAL, sawTargetRef)
		}

		// Standby DB2 missing original DB1 rows synthesizes full metadata and latches on failed completion.
		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-sbw.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StateFailed)}, nil
		}))
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		if held, err := db2.IsFailedDeployHeld(ctx, "svc-sbw", "ref-sbw"); err != nil || !held {
			t.Fatalf("expected ref-sbw latched on db2, got (%t, %v)", held, err)
		}
		replay, err := h.coord.Enqueue(ctx, store.EnqueueInput{
			CallerID:       "test-caller",
			IdempotencyKey: "start-before-wal",
			Operation:      "deploy",
			TargetKey:      "svc-sbw",
			Class:          contract.ClassDeploy,
			Resources:      []string{"host:sbw.example.test"},
			Now:            h.now,
		})
		if err != nil || !replay.Reused || replay.Request.ID != req.ID {
			t.Fatalf("idempotent replay on db2 = (%+v, %v), want reused %s", replay, err, req.ID)
		}
	})

	t.Run("oversized_unresolved_plans_mark_uncertain_not_stuck", func(t *testing.T) {
		plans := oversizedPlans()

		// Run path: marks uncertain holding lock, keeps coordinator healthy.
		hRun := newHarness(t, false)
		ctx := context.Background()
		req := hRun.enqueue("big-plans-run", contract.ClassDeploy, "svc-bpr", "host:bpr.example.test")
		hRun.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{
				RequestID: req.ID,
				ExitState: scope.ExitProven,
				Response:  runResp(req.ID, contract.OutcomeOK, contract.StatePartial, plans...),
			}, nil
		}))
		ch, unsub := hRun.coord.Subscribe(req.ID)
		defer unsub()
		if _, err := hRun.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		ev := waitEvent(t, ch, func(ev daemon.Event) bool {
			return ev.Kind == daemon.EventUncertain || ev.Kind == daemon.EventWALFallback || ev.Kind == daemon.EventCompleted
		})
		if ev.Kind != daemon.EventUncertain || !strings.Contains(ev.Reason, "unresolved_plans") {
			t.Fatalf("expected EventUncertain for oversized plans, got %+v", ev)
		}
		snap, err := hRun.coord.Snapshot(ctx)
		if err != nil || !snap.Healthy || snap.NeedsReconcile || snap.UncertainCount != 1 || len(snap.Reservations) != 1 {
			t.Fatalf("run snap = (%+v, %v), want healthy with 1 uncertain lock", snap, err)
		}

		// Observe path: keeps uncertain holding lock, stays healthy.
		hObs := newHarness(t, true)
		rObs := hObs.enqueue("big-plans-obs", contract.ClassDeploy, "svc-bpo", "host:bpo.example.test")
		if _, err := hObs.st.ClaimNext(ctx, hObs.now); err != nil {
			t.Fatal(err)
		}
		if _, err := hObs.st.MarkStarted(ctx, rObs.ID, hObs.now); err != nil {
			t.Fatal(err)
		}
		hObs.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
			return driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
				Outcome: contract.OutcomeOK, State: contract.StatePartial, UnresolvedPlans: plans,
				Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StatePartial},
			}, nil
		}
		if err := hObs.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(obs): %v", err)
		}
		gotObs, err := hObs.st.Get(ctx, rObs.ID)
		if err != nil || gotObs.State != contract.StateUncertain {
			t.Fatalf("obs row = (%+v, %v), want uncertain", gotObs, err)
		}
		obsSnap, err := hObs.coord.Snapshot(ctx)
		if err != nil || !obsSnap.Healthy || obsSnap.NeedsReconcile || len(obsSnap.Reservations) != 1 {
			t.Fatalf("obs snap = (%+v, %v), want healthy with 1 held lock", obsSnap, err)
		}
	})

	t.Run("aborted_override_racing_watcher_exit_forces_reconcile", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("ov-race", contract.ClassDeploy, "svc-ovr", "host:ovr.example.test")

		release := make(chan struct{})
		watcherReturned := make(chan struct{})
		var returnedOnce sync.Once
		st := newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			<-release
			defer returnedOnce.Do(func() { close(watcherReturned) })
			return scope.RunResult{
				RequestID: req.ID,
				ExitState: scope.ExitProven,
				Response:  runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded),
			}, nil
		})
		st.stopErr = scope.ErrTeardownFailed
		st.onStop = func() {
			close(release)
			<-watcherReturned
			// Give watcher goroutine a moment to observe overriding[id] and exit.
			time.Sleep(25 * time.Millisecond)
		}
		h.backend.put(req.ID, st)
		ch, unsub := h.coord.Subscribe(req.ID)
		defer unsub()
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step: %v", err)
		}
		waitEvent(t, ch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })

		if _, err := h.coord.Override(ctx, req.ID, "abort", contract.OutcomeCanceled); !errors.Is(err, scope.ErrTeardownFailed) {
			t.Fatalf("Override err = %v, want ErrTeardownFailed", err)
		}
		snap, err := h.coord.Snapshot(ctx)
		if err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after aborted override = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Subsequent Reconcile finalizes the finished scope and restores health.
		h.backend.mu.Lock()
		st.live = false
		h.backend.mu.Unlock()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateSucceeded {
			t.Fatalf("row after reconcile = (%+v, %v), want succeeded", got, err)
		}
		snapAfter, err := h.coord.Snapshot(ctx)
		if err != nil || !snapAfter.Healthy || snapAfter.NeedsReconcile || len(snapAfter.Reservations) != 0 {
			t.Fatalf("snap after reconcile = (%+v, %v), want healthy with no locks", snapAfter, err)
		}
	})

	t.Run("override_serializes_with_launch_and_reconcile_rejects_terminal_live_scope", func(t *testing.T) {
		ctx := context.Background()

		// 1. Override arriving during Resolve prevents MarkStarted and Backend.Start.
		hRes := newHarness(t, false)
		rRes := hRes.enqueue("ov-resolve", contract.ClassDeploy, "svc-ovr-res", "host:ovres.example.test")
		inResolve := make(chan struct{})
		releaseResolve := make(chan struct{})
		hRes.resolver.onResolve = func(r store.Request) {
			if r.ID == rRes.ID {
				close(inResolve)
				<-releaseResolve
			}
		}
		stepDone := make(chan error, 1)
		go func() {
			_, err := hRes.coord.Step(ctx)
			stepDone <- err
		}()
		<-inResolve

		ovDone := make(chan error, 1)
		go func() {
			_, err := hRes.coord.Override(ctx, rRes.ID, "cancel before start", contract.OutcomeCanceled)
			ovDone <- err
		}()
		select {
		case err := <-ovDone:
			t.Fatalf("Override returned early while launch in progress: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(releaseResolve)
		if err := <-stepDone; err != nil {
			t.Fatalf("Step err = %v, want nil", err)
		}
		if err := <-ovDone; err != nil {
			t.Fatalf("Override err = %v, want nil", err)
		}
		if starts, _ := hRes.backend.counts(); starts != 0 {
			t.Fatalf("expected 0 starts when override raced Resolve, got %d", starts)
		}
		gotRes, err := hRes.st.Get(ctx, rRes.ID)
		if err != nil || gotRes.State != contract.StateFailed || gotRes.Outcome != contract.OutcomeCanceled {
			t.Fatalf("row = (%+v, %v), want failed/canceled", gotRes, err)
		}
		if locks, err := hRes.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("locks = (%v, %v), want empty", locks, err)
		}

		// 2. Override arriving after MarkStarted and during Backend.Start waits for
		// watcher registration, stops the newly launched scope, and commits cleanly.
		hLaunch := newHarness(t, false)
		rLaunch := hLaunch.enqueue("ov-launch", contract.ClassDeploy, "svc-ovr-launch", "host:ovlaunch.example.test")
		stLaunch := newFakeScope(rLaunch.ID, false, nil)
		stLaunch.handle.waitFn = func(ctx context.Context) (scope.RunResult, error) {
			select {
			case <-stLaunch.stopCh:
				return scope.RunResult{RequestID: rLaunch.ID, ExitState: scope.ExitProven, Stopped: true}, nil
			case <-ctx.Done():
				return scope.RunResult{}, ctx.Err()
			}
		}
		hLaunch.backend.put(rLaunch.ID, stLaunch)
		enteredStart := make(chan struct{})
		releaseStart := make(chan struct{})
		hLaunch.backend.startFn = func(_ context.Context, id string, _ scope.ExecSpec, _ driver.Request) (daemon.ScopeHandle, error) {
			sawWALStart := false
			for _, ev := range hLaunch.walLog.Events() {
				if ev.RequestID == id && ev.Kind == wal.EventStart {
					sawWALStart = true
				}
			}
			if !sawWALStart {
				return nil, errors.New("expected WAL EventStart before Backend.Start")
			}
			close(enteredStart)
			<-releaseStart
			hLaunch.backend.mu.Lock()
			stLaunch.live = true
			hLaunch.backend.mu.Unlock()
			return stLaunch.handle, nil
		}

		stepDone2 := make(chan error, 1)
		go func() {
			_, err := hLaunch.coord.Step(ctx)
			stepDone2 <- err
		}()
		<-enteredStart

		ovDone2 := make(chan error, 1)
		go func() {
			_, err := hLaunch.coord.Override(ctx, rLaunch.ID, "cancel during start", contract.OutcomeCanceled)
			ovDone2 <- err
		}()
		select {
		case err := <-ovDone2:
			t.Fatalf("Override returned early while Backend.Start in progress: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(releaseStart)
		if err := <-stepDone2; err != nil {
			t.Fatalf("Step(2) err = %v, want nil", err)
		}
		if err := <-ovDone2; err != nil {
			t.Fatalf("Override(2) err = %v, want nil", err)
		}
		starts2, stops2 := hLaunch.backend.counts()
		if starts2 != 1 || stops2 != 1 {
			t.Fatalf("counts = (starts=%d, stops=%d), want (1, 1)", starts2, stops2)
		}
		hLaunch.backend.mu.Lock()
		stillLive := stLaunch.live
		hLaunch.backend.mu.Unlock()
		if stillLive {
			t.Fatalf("expected launched scope stopped by serialized override")
		}
		gotLaunch, err := hLaunch.st.Get(ctx, rLaunch.ID)
		if err != nil || gotLaunch.State != contract.StateFailed || gotLaunch.Outcome != contract.OutcomeCanceled {
			t.Fatalf("row = (%+v, %v), want failed/canceled", gotLaunch, err)
		}
		if locks, err := hLaunch.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("locks after stopped override = (%v, %v), want empty", locks, err)
		}
		if err := hLaunch.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile after stopped override: %v", err)
		}

		// 3. Reconcile fails closed if a terminal request still has a live scope.
		hLaunch.backend.mu.Lock()
		stLaunch.live = true
		hLaunch.backend.mu.Unlock()
		if err := hLaunch.coord.Reconcile(ctx); !errors.Is(err, contract.ErrInvalidTransition) {
			t.Fatalf("Reconcile(live terminal scope) err = %v, want ErrInvalidTransition", err)
		}
		snap, err := hLaunch.coord.Snapshot(ctx)
		if err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after live terminal scope = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
	})

	t.Run("swap_store_during_reconcile_preserves_needs_reconcile_and_latch", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()

		rLatch := h.enqueue("swap-rec-latch", contract.ClassDeploy, "svc-swap-rec", "host:swap-rec.example.test")
		h.resolver.specs[rLatch.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-swap-rec"}
		chLatch, uLatch := h.coord.Subscribe(rLatch.ID)
		defer uLatch()
		h.backend.put(rLatch.ID, newFakeScope(rLatch.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: rLatch.ID, ExitState: scope.ExitProven, Response: runResp(rLatch.ID, contract.OutcomeOK, contract.StateFailed)}, nil
		}))
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(rLatch): %v", err)
		}
		waitEvent(t, chLatch, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
		h.backend.mu.Lock()
		h.backend.scopes[rLatch.ID].live = false
		h.backend.mu.Unlock()

		rActive := h.enqueue("swap-rec-active", contract.ClassDeploy, "svc-active", "host:active.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, rActive.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.backend.put(rActive.ID, newFakeScope(rActive.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: rActive.ID, ExitState: scope.ExitProven, Response: runResp(rActive.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		}))

		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-swap-rec.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })

		var swapOnce sync.Once
		h.backend.mu.Lock()
		h.backend.onReattach = func(id string) {
			if id == rActive.ID {
				swapOnce.Do(func() {
					if swapErr := h.coord.SwapStore(db2); swapErr != nil {
						t.Errorf("SwapStore(db2): %v", swapErr)
					}
				})
			}
		}
		h.backend.mu.Unlock()

		if err := h.coord.Reconcile(ctx); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Reconcile err = %v, want ErrReconcileRequired", err)
		}
		snap, err := h.coord.Snapshot(ctx)
		if err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after mid-reconcile SwapStore = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Enqueue against unreconciled db2 must fail closed.
		nextIn := store.EnqueueInput{
			CallerID:       "test-caller",
			IdempotencyKey: "swap-rec-next",
			Operation:      "deploy",
			TargetKey:      "svc-swap-rec",
			Class:          contract.ClassDeploy,
			Resources:      []string{"host:swap-rec.example.test"},
			Now:            h.now,
		}
		if _, err := h.coord.Enqueue(ctx, nextIn); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Enqueue on unreconciled db2 err = %v, want ErrReconcileRequired", err)
		}

		// Reconcile db2 first to finalize rActive and replay the failed-deploy latch.
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		enqNext, err := h.coord.Enqueue(ctx, nextIn)
		if err != nil {
			t.Fatalf("Enqueue(rNext on reconciled db2): %v", err)
		}
		rNext := enqNext.Request
		h.resolver.specs[rNext.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-swap-rec"}
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(rNext): %v", err)
		}
		gotNext, err := db2.Get(ctx, rNext.ID)
		if err != nil || gotNext.State != contract.StateFailed || gotNext.Outcome != contract.OutcomeRefused {
			t.Fatalf("rNext on db2 = (%+v, %v), want failed/refused", gotNext, err)
		}
		gotActive, err := db2.Get(ctx, rActive.ID)
		if err != nil || gotActive.State != contract.StateSucceeded {
			t.Fatalf("rActive on db2 = (%+v, %v), want succeeded", gotActive, err)
		}
		if held, err := db2.IsFailedDeployHeld(ctx, "svc-swap-rec", "ref-swap-rec"); err != nil || !held {
			t.Fatalf("expected ref-swap-rec held on db2, got (%t, %v)", held, err)
		}
		snapAfter, err := h.coord.Snapshot(ctx)
		if err != nil || !snapAfter.Healthy || snapAfter.NeedsReconcile {
			t.Fatalf("snap after db2 Step = (%+v, %v), want healthy & reconciled", snapAfter, err)
		}
	})

	t.Run("aborted_override_during_reconcile_preserves_needs_reconcile", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()

		r1 := h.enqueue("ov-rec-1", contract.ClassDeploy, "svc-ovrec-1", "host:ovr1.example.test")
		release1 := make(chan struct{})
		returned1 := make(chan struct{})
		var retOnce sync.Once
		st1 := newFakeScope(r1.ID, false, func(context.Context) (scope.RunResult, error) {
			<-release1
			defer retOnce.Do(func() { close(returned1) })
			return scope.RunResult{
				RequestID: r1.ID,
				ExitState: scope.ExitProven,
				Response:  runResp(r1.ID, contract.OutcomeOK, contract.StateSucceeded),
			}, nil
		})
		st1.stopErr = scope.ErrTeardownFailed
		st1.onStop = func() {
			close(release1)
			<-returned1
			time.Sleep(25 * time.Millisecond)
		}
		h.backend.put(r1.ID, st1)
		ch1, u1 := h.coord.Subscribe(r1.ID)
		defer u1()
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(r1): %v", err)
		}
		waitEvent(t, ch1, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })

		r2 := h.enqueue("ov-rec-2", contract.ClassDeploy, "svc-ovrec-2", "host:ovr2.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, r2.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.backend.put(r2.ID, newFakeScope(r2.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: r2.ID, ExitState: scope.ExitProven, Response: runResp(r2.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		}))

		var ovOnce sync.Once
		h.backend.mu.Lock()
		h.backend.onReattach = func(id string) {
			if id == r2.ID {
				ovOnce.Do(func() {
					if _, ovErr := h.coord.Override(ctx, r1.ID, "abort", contract.OutcomeCanceled); !errors.Is(ovErr, scope.ErrTeardownFailed) {
						t.Errorf("Override(r1) err = %v, want ErrTeardownFailed", ovErr)
					}
				})
			}
		}
		h.backend.mu.Unlock()

		if err := h.coord.Reconcile(ctx); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Reconcile err = %v, want ErrReconcileRequired", err)
		}
		snap, err := h.coord.Snapshot(ctx)
		if err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after aborted override during reconcile = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		h.backend.mu.Lock()
		st1.live = false
		h.backend.mu.Unlock()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("second Reconcile: %v", err)
		}
		for _, id := range []string{r1.ID, r2.ID} {
			got, err := h.st.Get(ctx, id)
			if err != nil || got.State != contract.StateSucceeded {
				t.Fatalf("row %s = (%+v, %v), want succeeded", id, got, err)
			}
		}
		if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("locks = (%v, %v), want empty", locks, err)
		}
		snapAfter, err := h.coord.Snapshot(ctx)
		if err != nil || !snapAfter.Healthy || snapAfter.NeedsReconcile {
			t.Fatalf("snap after second reconcile = (%+v, %v), want healthy & reconciled", snapAfter, err)
		}
	})

	t.Run("override_verifies_stop_for_finished_non_live_reattached_handle", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("ov-fin-handle", contract.ClassDeploy, "svc-ofh", "host:ofh.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkUncertain(ctx, req.ID, "prior unproven exit", h.now); err != nil {
			t.Fatal(err)
		}
		st := newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitUnproven}, nil
		})
		st.stopErr = scope.ErrTeardownFailed
		h.backend.put(req.ID, st)

		if _, err := h.coord.Override(ctx, req.ID, "force cancel", contract.OutcomeCanceled); !errors.Is(err, scope.ErrTeardownFailed) {
			t.Fatalf("Override err = %v, want ErrTeardownFailed", err)
		}
		if _, stops := h.backend.counts(); stops != 1 {
			t.Fatalf("expected Stop called once on non-live handle, got %d", stops)
		}
		gotUnc, err := h.st.Get(ctx, req.ID)
		if err != nil || gotUnc.State != contract.StateUncertain {
			t.Fatalf("row after failed stop = (%+v, %v), want uncertain", gotUnc, err)
		}
		if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 1 {
			t.Fatalf("locks after failed stop = (%v, %v), want 1 held", locks, err)
		}

		h.backend.mu.Lock()
		st.stopErr = nil
		h.backend.mu.Unlock()
		ov, err := h.coord.Override(ctx, req.ID, "force cancel", contract.OutcomeCanceled)
		if err != nil || ov.State != contract.StateFailed || ov.Outcome != contract.OutcomeCanceled {
			t.Fatalf("Override(2) = (%+v, %v), want failed/canceled", ov, err)
		}
		if _, stops := h.backend.counts(); stops != 2 {
			t.Fatalf("expected Stop called twice, got %d", stops)
		}
		if locks, err := h.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("locks after override = (%v, %v), want empty", locks, err)
		}
	})

	t.Run("step_aborts_before_start_if_unhealthy_or_swapped_mid_step", func(t *testing.T) {
		ctx := context.Background()

		// Subcase A: SwapStore during Resolve aborts Step before Backend.Start.
		hSwap := newHarness(t, false)
		rSwap := hSwap.enqueue("step-swap", contract.ClassDeploy, "svc-ss", "host:ss.example.test")
		db2, err := store.OpenSQLite(ctx, filepath.Join(hSwap.dir, "queue-ss2.sqlite"), hSwap.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		hSwap.resolver.onResolve = func(r store.Request) {
			if r.ID == rSwap.ID {
				if swapErr := hSwap.coord.SwapStore(db2); swapErr != nil {
					t.Errorf("SwapStore(db2): %v", swapErr)
				}
			}
		}
		if _, err := hSwap.coord.Step(ctx); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Step(swap) err = %v, want ErrReconcileRequired", err)
		}
		if starts, _ := hSwap.backend.counts(); starts != 0 {
			t.Fatalf("expected 0 starts after mid-step swap, got %d", starts)
		}
		if snap, err := hSwap.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap(swap) = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Subcase B: aborted Override bumping healthEpoch during Resolve aborts Step before Start.
		hUn := newHarness(t, false)
		rOther := hUn.enqueue("step-other", contract.ClassDeploy, "svc-so-run", "host:so-run.example.test")
		relOther := make(chan struct{})
		stOther := newFakeScope(rOther.ID, false, func(ctx context.Context) (scope.RunResult, error) {
			select {
			case <-relOther:
				return scope.RunResult{RequestID: rOther.ID, ExitState: scope.ExitProven, Response: runResp(rOther.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
			case <-ctx.Done():
				return scope.RunResult{}, ctx.Err()
			}
		})
		stOther.stopErr = scope.ErrTeardownFailed
		hUn.backend.put(rOther.ID, stOther)
		chOther, uOther := hUn.coord.Subscribe(rOther.ID)
		defer uOther()
		if _, err := hUn.coord.Step(ctx); err != nil {
			t.Fatalf("Step(rOther): %v", err)
		}
		waitEvent(t, chOther, func(ev daemon.Event) bool { return ev.Kind == daemon.EventStarted })

		rNext := hUn.enqueue("step-next", contract.ClassDeploy, "svc-so-next", "host:so-next.example.test")
		hUn.resolver.onResolve = func(r store.Request) {
			if r.ID == rNext.ID {
				if _, ovErr := hUn.coord.Override(ctx, rOther.ID, "abort", contract.OutcomeCanceled); !errors.Is(ovErr, scope.ErrTeardownFailed) {
					t.Errorf("Override(rOther) err = %v, want ErrTeardownFailed", ovErr)
				}
			}
		}
		if _, err := hUn.coord.Step(ctx); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Step(rNext) err = %v, want ErrReconcileRequired", err)
		}
		close(relOther)
		waitEvent(t, chOther, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
		if starts, _ := hUn.backend.counts(); starts != 1 {
			t.Fatalf("expected only rOther started (starts=1), got %d", starts)
		}
		if snap, err := hUn.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap(unhealthy) = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
	})

	t.Run("reconcile_finished_scope_serializes_with_override_no_double_terminal_wal", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("rec-ov-wal", contract.ClassDeploy, "svc-row", "host:row.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}

		inWait := make(chan struct{})
		releaseWait := make(chan struct{})
		var waitOnce sync.Once
		st := newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			waitOnce.Do(func() {
				if err := h.st.Close(); err != nil {
					t.Errorf("Close h.st: %v", err)
				}
				close(inWait)
			})
			<-releaseWait
			return scope.RunResult{
				RequestID: req.ID,
				ExitState: scope.ExitProven,
				Response:  runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded),
			}, nil
		})
		h.backend.put(req.ID, st)

		recDone := make(chan error, 1)
		go func() { recDone <- h.coord.Reconcile(ctx) }()
		<-inWait

		ovDone := make(chan error, 1)
		go func() {
			_, err := h.coord.Override(ctx, req.ID, "override race", contract.OutcomeCanceled)
			ovDone <- err
		}()
		select {
		case err := <-ovDone:
			t.Fatalf("Override returned early while Reconcile finished-scope wait in progress: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(releaseWait)
		<-recDone
		<-ovDone

		termCount := 0
		for _, ev := range h.walLog.Events() {
			if ev.RequestID == req.ID && (ev.Kind == wal.EventTerminal || ev.Kind == wal.EventOverride) {
				termCount++
			}
		}
		if termCount != 1 {
			t.Fatalf("WAL terminal/override count = %d, want 1", termCount)
		}
		if _, err := wal.PlanReconciliation(h.walLog.Events(), nil, nil); err != nil {
			t.Fatalf("PlanReconciliation after fallback/override race: %v", err)
		}
	})

	t.Run("reconcile_reattach_error_on_uncertain_fails_closed_and_not_found_observes", func(t *testing.T) {
		ctx := context.Background()

		// Subcase A: real reattach error on uncertain request fails closed.
		hErr := newHarness(t, false)
		rErr := hErr.enqueue("unc-reattach-err", contract.ClassDeploy, "svc-ure", "host:ure.example.test")
		if _, err := hErr.st.ClaimNext(ctx, hErr.now); err != nil {
			t.Fatal(err)
		}
		if _, err := hErr.st.MarkUncertain(ctx, rErr.ID, "lost", hErr.now); err != nil {
			t.Fatal(err)
		}
		hErr.backend.mu.Lock()
		hErr.backend.reattach[rErr.ID] = scope.ErrScopeNotLive
		hErr.backend.mu.Unlock()
		if err := hErr.coord.Reconcile(ctx); !errors.Is(err, scope.ErrScopeNotLive) {
			t.Fatalf("Reconcile err = %v, want ErrScopeNotLive", err)
		}
		if snap, err := hErr.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap(reattach err) = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Subcase B: ErrScopeNotFound on uncertain request falls through to Observe.
		hNF := newHarness(t, true)
		rNF := hNF.enqueue("unc-reattach-nf", contract.ClassDeploy, "svc-urnf", "host:urnf.example.test")
		if _, err := hNF.st.ClaimNext(ctx, hNF.now); err != nil {
			t.Fatal(err)
		}
		if _, err := hNF.st.MarkUncertain(ctx, rNF.ID, "lost", hNF.now); err != nil {
			t.Fatal(err)
		}
		hNF.backend.mu.Lock()
		hNF.backend.reattach[rNF.ID] = scope.ErrScopeNotFound
		hNF.backend.mu.Unlock()
		hNF.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
			return driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
				Outcome: contract.OutcomeOK, State: contract.StateSucceeded,
				Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StateSucceeded},
			}, nil
		}
		if err := hNF.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(not found): %v", err)
		}
		if hNF.observer.callCount() != 1 {
			t.Fatalf("expected 1 observe call, got %d", hNF.observer.callCount())
		}
		gotNF, err := hNF.st.Get(ctx, rNF.ID)
		if err != nil || gotNF.State != contract.StateSucceeded {
			t.Fatalf("row(not found) = (%+v, %v), want succeeded", gotNF, err)
		}
		if locks, err := hNF.st.ListReservations(ctx); err != nil || len(locks) != 0 {
			t.Fatalf("locks(not found) = (%v, %v), want empty", locks, err)
		}
		if snap, err := hNF.coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
			t.Fatalf("snap(not found) = (%+v, %v), want healthy & reconciled", snap, err)
		}
	})

	t.Run("enqueue_approve_cancel_and_reconcile_uncertain_blocked_until_reconciled", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()

		enqIn := store.EnqueueInput{
			CallerID:       "retry-caller",
			IdempotencyKey: "retry-key",
			Operation:      "deploy",
			TargetKey:      "svc-retry",
			Class:          contract.ClassDeploy,
			Resources:      []string{"host:retry.example.test"},
			Now:            h.now,
		}
		enq, err := h.st.Enqueue(ctx, enqIn)
		if err != nil {
			t.Fatalf("seed Enqueue: %v", err)
		}
		req := enq.Request
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}

		// Swap in a blank lagging standby missing req while WAL holds Claim (RequestMeta) + Start.
		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-retry-gate.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}

		// All queue mutations and ReconcileUncertain must fail closed until Reconcile completes.
		if _, err := h.coord.Enqueue(ctx, enqIn); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Enqueue retry before reconcile err = %v, want ErrReconcileRequired", err)
		}
		if _, err := h.coord.Approve(ctx, req.ID); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Approve before reconcile err = %v, want ErrReconcileRequired", err)
		}
		if _, err := h.coord.CancelCaller(ctx, req.ID, enqIn.CallerID, enqIn.IdempotencyKey); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("CancelCaller before reconcile err = %v, want ErrReconcileRequired", err)
		}
		if _, err := h.coord.ReconcileUncertain(ctx, req.ID); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("ReconcileUncertain before reconcile err = %v, want ErrReconcileRequired", err)
		}

		// Reconcile synthesizes req without UNIQUE(caller_id, idempotency_key) conflict.
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{
				RequestID: req.ID,
				ExitState: scope.ExitProven,
				Response:  runResp(req.ID, contract.OutcomeOK, contract.StateSucceeded),
			}, nil
		}))
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
			t.Fatalf("snap after reconcile = (%+v, %v), want healthy & reconciled", snap, err)
		}

		// Idempotent retry after reconcile returns the original synthesized request ID.
		replay, err := h.coord.Enqueue(ctx, enqIn)
		if err != nil || !replay.Reused || replay.Request.ID != req.ID || replay.Request.State != contract.StateSucceeded {
			t.Fatalf("replay after reconcile = (%+v, %v), want reused %s succeeded", replay, err, req.ID)
		}
	})

	t.Run("pre_swap_enqueue_and_approve_survive_lagging_standby_failover", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db1): %v", err)
		}

		in1 := store.EnqueueInput{
			CallerID: "pre-c1", IdempotencyKey: "pre-k1", Operation: "deploy", TargetKey: "svc-pre-1",
			Class: contract.ClassDeploy, Resources: []string{"host:pre1.example.test"}, Now: h.now,
		}
		r1, err := h.coord.Enqueue(ctx, in1)
		if err != nil {
			t.Fatalf("Enqueue(r1): %v", err)
		}
		in2 := store.EnqueueInput{
			CallerID: "pre-c2", IdempotencyKey: "pre-k2", Operation: "deploy", TargetKey: "svc-pre-2",
			Class: contract.ClassDeploy, Resources: []string{"host:pre2.example.test"}, NeedsApproval: true, Now: h.now,
		}
		r2, err := h.coord.Enqueue(ctx, in2)
		if err != nil || r2.Request.State != contract.StateWaitingApproval {
			t.Fatalf("Enqueue(r2) = (%+v, %v), want waiting_approval", r2, err)
		}
		if app, err := h.coord.Approve(ctx, r2.Request.ID); err != nil || app.State != contract.StateQueued {
			t.Fatalf("Approve(r2) = (%+v, %v), want queued", app, err)
		}

		db2, err := store.OpenSQLite(ctx, filepath.Join(h.dir, "queue-pre-enq.sqlite"), h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}

		for _, id := range []string{r1.Request.ID, r2.Request.ID} {
			got, err := db2.Get(ctx, id)
			if err != nil || got.State != contract.StateQueued {
				t.Fatalf("db2 row %s = (%+v, %v), want queued", id, got, err)
			}
			h.backend.put(id, newFakeScope(id, false, func(context.Context) (scope.RunResult, error) {
				return scope.RunResult{
					RequestID: id,
					ExitState: scope.ExitProven,
					Response:  runResp(id, contract.OutcomeOK, contract.StateSucceeded),
				}, nil
			}))
		}
		allCh, unsub := h.coord.Subscribe("")
		defer unsub()
		for range 2 {
			if claimed, err := h.coord.Step(ctx); err != nil || !claimed {
				t.Fatalf("Step(db2) = (%t, %v)", claimed, err)
			}
		}
		done := map[string]bool{}
		for len(done) < 2 {
			ev := waitEvent(t, allCh, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })
			done[ev.RequestID] = true
		}
		for _, tc := range []struct {
			in     store.EnqueueInput
			wantID string
		}{
			{in1, r1.Request.ID},
			{in2, r2.Request.ID},
		} {
			replay, err := h.coord.Enqueue(ctx, tc.in)
			if err != nil || !replay.Reused || replay.Request.ID != tc.wantID || replay.Request.State != contract.StateSucceeded {
				t.Fatalf("replay %s = (%+v, %v), want reused succeeded", tc.wantID, replay, err)
			}
		}
	})

	t.Run("pre_swap_final_cancel_never_executes_after_lagging_standby_failover", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db1): %v", err)
		}

		in1 := store.EnqueueInput{
			CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-can-fo",
			JoinKey: "join-failover", Class: contract.ClassDeploy, Resources: []string{"host:cf.example.test"}, Now: h.now,
		}
		in2 := store.EnqueueInput{
			CallerID: "c2", IdempotencyKey: "k2", Operation: "deploy", TargetKey: "svc-can-fo",
			JoinKey: "join-failover", Class: contract.ClassDeploy, Resources: []string{"host:cf.example.test"}, Now: h.now,
		}
		r1, err := h.coord.Enqueue(ctx, in1)
		if err != nil {
			t.Fatal(err)
		}
		r2, err := h.coord.Enqueue(ctx, in2)
		if err != nil || !r2.Joined || r2.Request.ID != r1.Request.ID {
			t.Fatalf("join r2 = (%+v, %v)", r2, err)
		}

		// Seed lagging standby db2 with r1 still queued and only c1 uncanceled.
		db2Path := filepath.Join(h.dir, "queue-can-lag.sqlite")
		db2, err := store.OpenSQLite(ctx, db2Path, h.walLog)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db2.Close() })
		rawDB, err := sql.Open("sqlite", db2Path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rawDB.Close() }()
		ts := h.now.Format("2006-01-02T15:04:05.000000000Z")
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO requests (
			id, created_seq, caller_id, idempotency_key, class, priority, operation, target_key,
			join_key, caller_deploy_ref, deploy_ref, resources_json, state, outcome, not_before,
			reason, superseded_by, unresolved_plans_json, created_at, updated_at
		) VALUES (?, 1, 'c1', 'k1', 'deploy', 1, 'deploy', 'svc-can-fo', 'join-failover', '', '',
			'["host:cf.example.test"]', 'queued', '', '', '', '', '[]', ?, ?)`, r1.Request.ID, ts, ts); err != nil {
			t.Fatalf("seed db2 request: %v", err)
		}
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO request_callers (request_id, caller_id, idempotency_key, canceled, created_at)
			VALUES (?, 'c1', 'k1', 0, ?)`, r1.Request.ID, ts); err != nil {
			t.Fatalf("seed db2 caller: %v", err)
		}

		// Cancel both callers on db1 before failover.
		if cr1, err := h.coord.CancelCaller(ctx, r1.Request.ID, "c1", "k1"); err != nil || cr1.RequestCanceled {
			t.Fatalf("CancelCaller(c1) = (%+v, %v), want partial", cr1, err)
		}
		if cr2, err := h.coord.CancelCaller(ctx, r1.Request.ID, "c2", "k2"); err != nil || !cr2.RequestCanceled {
			t.Fatalf("CancelCaller(c2) = (%+v, %v), want final cancel", cr2, err)
		}

		if err := h.coord.SwapStore(db2); err != nil {
			t.Fatal(err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile(db2): %v", err)
		}
		got, err := db2.Get(ctx, r1.Request.ID)
		if err != nil || got.State != contract.StateCanceled || got.Outcome != contract.OutcomeCanceled {
			t.Fatalf("db2 row = (%+v, %v), want canceled/canceled", got, err)
		}
		if claimed, err := h.coord.Step(ctx); err != nil || claimed {
			t.Fatalf("Step(db2) = (%t, %v), want (false, nil)", claimed, err)
		}
		if starts, _ := h.backend.counts(); starts != 0 {
			t.Fatalf("expected 0 scope starts after final cancel failover, got %d", starts)
		}
		for _, in := range []store.EnqueueInput{in1, in2} {
			replay, err := h.coord.Enqueue(ctx, in)
			if err != nil || !replay.Reused || replay.Request.ID != r1.Request.ID || replay.Request.State != contract.StateCanceled {
				t.Fatalf("replay %s = (%+v, %v), want reused canceled", in.CallerID, replay, err)
			}
		}
	})

	t.Run("post_wal_queue_mutation_failure_marks_unhealthy", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		// 1. Ordinary idempotency conflict does not advance WAL and keeps healthy.
		in1 := store.EnqueueInput{
			CallerID: "hm-c1", IdempotencyKey: "hm-k1", Operation: "deploy", TargetKey: "svc-hm1",
			Class: contract.ClassDeploy, Resources: []string{"host:hm1.example.test"}, Now: h.now,
		}
		r1, err := h.coord.Enqueue(ctx, in1)
		if err != nil {
			t.Fatal(err)
		}
		badIn := in1
		badIn.Operation = "other"
		if _, err := h.coord.Enqueue(ctx, badIn); !errors.Is(err, store.ErrIdempotencyConflict) {
			t.Fatalf("conflict err = %v, want ErrIdempotencyConflict", err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
			t.Fatalf("snap after conflict = (%+v, %v), want healthy", snap, err)
		}

		// 2. Post-WAL DB failure (SQLite write lock held) marks unhealthy.
		blocker, err := sql.Open("sqlite", filepath.Join(h.dir, "queue1.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = blocker.Close() }()
		tx, err := blocker.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE requests SET updated_at = updated_at WHERE id = ?", r1.Request.ID); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		beforeSeq := h.walLog.LastSeq()
		_, enqErr := h.coord.Enqueue(ctx, store.EnqueueInput{
			CallerID: "hm-c2", IdempotencyKey: "hm-k2", Operation: "deploy", TargetKey: "svc-hm2",
			Class: contract.ClassDeploy, Resources: []string{"host:hm2.example.test"}, Now: h.now,
		})
		_ = tx.Rollback()
		if enqErr == nil || h.walLog.LastSeq() <= beforeSeq {
			t.Fatalf("expected post-WAL Enqueue error (err=%v, seq %d -> %d)", enqErr, beforeSeq, h.walLog.LastSeq())
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after post-WAL Enqueue failure = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Reconcile recovers the WAL-ahead enqueue and restores health.
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile after post-WAL Enqueue failure: %v", err)
		}

		// 3. Unreconciled WAL-ahead ErrReconcileRequired on Approve/CancelCaller marks unhealthy.
		rWait, err := h.coord.Enqueue(ctx, store.EnqueueInput{
			CallerID: "hm-w", IdempotencyKey: "hm-kw", Operation: "deploy", TargetKey: "svc-hmw",
			Class: contract.ClassDeploy, Resources: []string{"host:hmw.example.test"}, NeedsApproval: true, Now: h.now,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.walLog.Append(ctx, wal.Event{Time: h.now, Kind: wal.EventApprove, RequestID: rWait.Request.ID}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.coord.Approve(ctx, rWait.Request.ID); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("Approve WAL-ahead err = %v, want ErrReconcileRequired", err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after WAL-ahead Approve = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile after WAL-ahead Approve: %v", err)
		}
		if _, err := h.walLog.Append(ctx, wal.Event{
			Time: h.now, Kind: wal.EventCancelCaller, RequestID: r1.Request.ID,
			Caller: &wal.CallerRecord{CallerID: "hm-c1", IdempotencyKey: "hm-k1"},
			State:  contract.StateCanceled, Outcome: contract.OutcomeCanceled,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.coord.CancelCaller(ctx, r1.Request.ID, "hm-c1", "hm-k1"); !errors.Is(err, store.ErrReconcileRequired) {
			t.Fatalf("CancelCaller WAL-ahead err = %v, want ErrReconcileRequired", err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after WAL-ahead CancelCaller = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}
	})

	t.Run("set_deploy_ref_post_wal_failure_marks_unhealthy_even_when_mark_uncertain_succeeds", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		dbPath := filepath.Join(h.dir, "queue1.sqlite")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		defer func() { _ = rawDB.Close() }()
		if _, err := rawDB.ExecContext(ctx, `CREATE TRIGGER fail_set_deploy_ref
			BEFORE UPDATE OF deploy_ref ON requests
			WHEN NEW.deploy_ref = 'ref-set-transient'
			BEGIN
				SELECT RAISE(ABORT, 'injected set_deploy_ref failure');
			END`); err != nil {
			t.Fatalf("create trigger: %v", err)
		}

		req := h.enqueue("reg-set-tr", contract.ClassDeploy, "svc-set-tr", "host:st.example.test")
		h.resolver.specs[req.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-set-transient"}
		beforeSeq := h.walLog.LastSeq()
		_, stepErr := h.coord.Step(ctx)
		if stepErr == nil || !strings.Contains(stepErr.Error(), "injected set_deploy_ref failure") {
			t.Fatalf("Step err = %v, want injected set_deploy_ref failure", stepErr)
		}
		if h.walLog.LastSeq() <= beforeSeq {
			t.Fatalf("expected WAL advance before SetDeployRef SQL failure")
		}
		// MarkUncertain succeeded on DB, leaving DB row uncertain with empty deploy_ref while WAL holds ref-set-transient.
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StateUncertain || got.DeployRef != "" {
			t.Fatalf("row before reconcile = (%+v, %v), want uncertain with empty deploy_ref", got, err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || snap.Healthy || !snap.NeedsReconcile {
			t.Fatalf("snap after post-WAL SetDeployRef failure = (%+v, %v), want unhealthy & needsReconcile", snap, err)
		}

		// Clear the injected fault, then Reconcile restores deploy_ref from WAL and recovers health.
		if _, err := rawDB.ExecContext(ctx, `DROP TRIGGER fail_set_deploy_ref`); err != nil {
			t.Fatalf("drop trigger: %v", err)
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		reconciled, err := h.st.Get(ctx, req.ID)
		if err != nil || reconciled.State != contract.StateUncertain || reconciled.DeployRef != "ref-set-transient" {
			t.Fatalf("row after reconcile = (%+v, %v), want uncertain with deploy_ref=ref-set-transient", reconciled, err)
		}
		if snap, err := h.coord.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
			t.Fatalf("snap after reconcile = (%+v, %v), want healthy & reconciled", snap, err)
		}
	})
}

type blockingListLiveBackend struct {
	*fakeBackend
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingListLiveBackend) ListLive(ctx context.Context) (map[string]bool, error) {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return b.fakeBackend.ListLive(ctx)
}

func TestCoordinatorPartialDeployDoesNotLatch(t *testing.T) {
	t.Run("direct_partial_preserves_plans_and_allows_retry", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		r1 := h.enqueue("partial-nl-1", contract.ClassDeploy, "svc-pnl", "host:pnl.example.test")
		h.resolver.specs[r1.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-pnl"}
		ch1, u1 := h.coord.Subscribe(r1.ID)
		defer u1()
		h.backend.put(r1.ID, newFakeScope(r1.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: r1.ID, ExitState: scope.ExitProven, Response: runResp(r1.ID, contract.OutcomeOK, contract.StatePartial, "plan-opt-1")}, nil
		}))
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(r1): %v", err)
		}
		waitEvent(t, ch1, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })

		got1, err := h.st.Get(ctx, r1.ID)
		if err != nil || got1.State != contract.StatePartial || !slices.Equal(got1.UnresolvedPlans, []string{"plan-opt-1"}) {
			t.Fatalf("r1 = (%+v, %v), want partial with [plan-opt-1]", got1, err)
		}
		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-pnl", "ref-pnl"); err != nil || held {
			t.Fatalf("IsFailedDeployHeld after partial = (%t, %v), want (false, nil)", held, err)
		}

		// Retrying the same ref is allowed because partial does not create a refusal latch.
		r2 := h.enqueue("partial-nl-2", contract.ClassDeploy, "svc-pnl", "host:pnl.example.test")
		h.resolver.specs[r2.ID] = daemon.TargetSpec{Exec: scope.ExecSpec{Command: "/usr/bin/true"}, Ref: "ref-pnl"}
		ch2, u2 := h.coord.Subscribe(r2.ID)
		defer u2()
		h.backend.put(r2.ID, newFakeScope(r2.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: r2.ID, ExitState: scope.ExitProven, Response: runResp(r2.ID, contract.OutcomeOK, contract.StateSucceeded)}, nil
		}))
		if _, err := h.coord.Step(ctx); err != nil {
			t.Fatalf("Step(r2): %v", err)
		}
		waitEvent(t, ch2, func(ev daemon.Event) bool { return ev.Kind == daemon.EventCompleted })

		got2, err := h.st.Get(ctx, r2.ID)
		if err != nil || got2.State != contract.StateSucceeded || got2.Outcome != contract.OutcomeOK {
			t.Fatalf("r2 = (%+v, %v), want succeeded/ok", got2, err)
		}
	})

	t.Run("reconciled_partial_does_not_latch", func(t *testing.T) {
		h := newHarness(t, false)
		ctx := context.Background()
		req := h.enqueue("rec-pnl", contract.ClassDeploy, "svc-rec-pnl", "host:rpnl.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.SetDeployRef(ctx, req.ID, "ref-rpnl", h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.backend.put(req.ID, newFakeScope(req.ID, false, func(context.Context) (scope.RunResult, error) {
			return scope.RunResult{RequestID: req.ID, ExitState: scope.ExitProven, Response: runResp(req.ID, contract.OutcomeOK, contract.StatePartial, "plan-rpnl")}, nil
		}))
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StatePartial || !slices.Equal(got.UnresolvedPlans, []string{"plan-rpnl"}) {
			t.Fatalf("row = (%+v, %v), want partial with [plan-rpnl]", got, err)
		}
		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-rec-pnl", "ref-rpnl"); err != nil || held {
			t.Fatalf("IsFailedDeployHeld after reconciled partial = (%t, %v), want (false, nil)", held, err)
		}
	})

	t.Run("observed_partial_does_not_latch", func(t *testing.T) {
		h := newHarness(t, true)
		ctx := context.Background()
		req := h.enqueue("obs-pnl", contract.ClassDeploy, "svc-obs-pnl", "host:opnl.example.test")
		if _, err := h.st.ClaimNext(ctx, h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.SetDeployRef(ctx, req.ID, "ref-opnl", h.now); err != nil {
			t.Fatal(err)
		}
		if _, err := h.st.MarkStarted(ctx, req.ID, h.now); err != nil {
			t.Fatal(err)
		}
		h.observer.fn = func(_ context.Context, r driver.Request) (driver.Response, error) {
			return driver.Response{
				Protocol: driver.ProtocolVersion, Verb: driver.VerbObserve, RequestID: r.RequestID,
				Outcome: contract.OutcomeOK, State: contract.StatePartial, UnresolvedPlans: []string{"plan-opnl"},
				Observed: &driver.ObserveStatus{Alive: false, ChildrenExited: true, State: contract.StatePartial},
			}, nil
		}
		if err := h.coord.Reconcile(ctx); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got, err := h.st.Get(ctx, req.ID)
		if err != nil || got.State != contract.StatePartial || !slices.Equal(got.UnresolvedPlans, []string{"plan-opnl"}) {
			t.Fatalf("row = (%+v, %v), want partial with [plan-opnl]", got, err)
		}
		if held, err := h.st.IsFailedDeployHeld(ctx, "svc-obs-pnl", "ref-opnl"); err != nil || held {
			t.Fatalf("IsFailedDeployHeld after observed partial = (%t, %v), want (false, nil)", held, err)
		}
	})
}

func TestCoordinatorStaleQueueMutationsDoNotAbortReconcile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	w, err := wal.Open(filepath.Join(dir, "daemon.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "queue.sqlite"), w)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	blk := &blockingListLiveBackend{
		fakeBackend: newFakeBackend(),
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	c, err := daemon.New(daemon.Config{
		Store:        st,
		WAL:          w,
		Backend:      blk,
		Resolver:     newFakeResolver(),
		PollInterval: 10 * time.Millisecond,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	recErrCh := make(chan error, 1)
	go func() { recErrCh <- c.Reconcile(ctx) }()
	<-blk.entered

	if _, err := c.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-stale",
		Class: contract.ClassDeploy, Resources: []string{"host:stale.example.test"}, Now: now,
	}); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("Enqueue err = %v, want ErrReconcileRequired", err)
	}
	if _, err := c.Approve(ctx, "req-missing"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("Approve err = %v, want ErrReconcileRequired", err)
	}
	if _, err := c.CancelCaller(ctx, "req-missing", "c1", "k1"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("CancelCaller err = %v, want ErrReconcileRequired", err)
	}
	if err := c.RecordFailedDeploy(ctx, "svc-stale", "ref-1", "rollback", "req-1"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("RecordFailedDeploy err = %v, want ErrReconcileRequired", err)
	}
	if _, err := c.ClearFailedDeploy(ctx, "svc-stale", "ref-1"); !errors.Is(err, store.ErrReconcileRequired) {
		t.Fatalf("ClearFailedDeploy err = %v, want ErrReconcileRequired", err)
	}

	close(blk.release)
	if err := <-recErrCh; err != nil {
		t.Fatalf("Reconcile aborted by stale queue mutations: %v", err)
	}
	if snap, err := c.Snapshot(ctx); err != nil || !snap.Healthy || snap.NeedsReconcile {
		t.Fatalf("snap after reconcile = (%+v, %v), want healthy & reconciled", snap, err)
	}
}

func TestCoordinatorReadHoldAndObservability(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	w, err := wal.Open(filepath.Join(dir, "daemon.wal"))
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "queue.sqlite"), w)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var logMu sync.Mutex
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lockedWriter{mu: &logMu, buf: &logBuf}, nil))

	var (
		coord   *daemon.Coordinator
		evMu    sync.Mutex
		seen    []string
		snapErr error
	)
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	coord, err = daemon.New(daemon.Config{
		Store:    st,
		WAL:      w,
		Backend:  newFakeBackend(),
		Resolver: newFakeResolver(),
		Logger:   logger,
		OnEvent: func(ev daemon.Event) {
			// Call Snapshot inside OnEvent to prove delivery happens outside coordinator locks.
			if _, sErr := coord.Snapshot(ctx); sErr != nil {
				evMu.Lock()
				snapErr = sErr
				evMu.Unlock()
			}
			evMu.Lock()
			seen = append(seen, ev.Kind)
			evMu.Unlock()
		},
		PollInterval: 10 * time.Millisecond,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	enq, err := coord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "obs-c1", IdempotencyKey: "obs-k1", Operation: "deploy", TargetKey: "svc-obs",
		Class: contract.ClassDeploy, Resources: []string{"host:obs.example.test"}, Now: now,
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if got, err := coord.GetRequest(ctx, enq.Request.ID); err != nil || got.ID != enq.Request.ID {
		t.Fatalf("GetRequest = (%+v, %v)", got, err)
	}
	if q, err := coord.ListQueue(ctx); err != nil || len(q) != 1 || q[0].ID != enq.Request.ID {
		t.Fatalf("ListQueue = (%+v, %v)", q, err)
	}
	if active, err := coord.ListActive(ctx); err != nil || len(active) != 0 {
		t.Fatalf("ListActive = (%+v, %v)", active, err)
	}

	if err := coord.RecordFailedDeploy(ctx, "svc-obs", "ref-rb", "manual rollback", enq.Request.ID); err != nil {
		t.Fatalf("RecordFailedDeploy: %v", err)
	}
	holds, err := coord.ListFailedDeploys(ctx, "svc-obs")
	if err != nil || len(holds) != 1 || holds[0].Ref != "ref-rb" {
		t.Fatalf("ListFailedDeploys = (%+v, %v)", holds, err)
	}
	if cleared, err := coord.ClearFailedDeploy(ctx, "svc-obs", "ref-rb"); err != nil || !cleared {
		t.Fatalf("ClearFailedDeploy = (%t, %v), want (true, nil)", cleared, err)
	}
	if holds, err := coord.ListFailedDeploys(ctx, "svc-obs"); err != nil || len(holds) != 0 {
		t.Fatalf("ListFailedDeploys after clear = (%+v, %v)", holds, err)
	}

	evMu.Lock()
	gotSeen := slices.Clone(seen)
	gotSnapErr := snapErr
	evMu.Unlock()
	if gotSnapErr != nil {
		t.Fatalf("Snapshot inside OnEvent failed: %v", gotSnapErr)
	}
	if !slices.Contains(gotSeen, daemon.EventReconciled) {
		t.Fatalf("OnEvent saw %v, want %q", gotSeen, daemon.EventReconciled)
	}

	logMu.Lock()
	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	logMu.Unlock()
	if len(lines) == 0 || lines[0] == "" {
		t.Fatalf("expected structured slog JSON output")
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("invalid slog JSON %q: %v", lines[0], err)
	}
	if rec["msg"] != "coordinator event" || rec["kind"] != daemon.EventReconciled {
		t.Fatalf("unexpected slog record: %+v", rec)
	}
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestCoordinatorWALBackedHoldsFailover(t *testing.T) {
	h := newHarness(t, false)
	ctx := context.Background()
	if err := h.coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if err := h.coord.RecordFailedDeploy(ctx, "svc-w", "ref-keep", "manual rollback", ""); err != nil {
		t.Fatalf("RecordFailedDeploy(ref-keep): %v", err)
	}
	if err := h.coord.RecordFailedDeploy(ctx, "svc-w", "ref-drop", "temporary hold", ""); err != nil {
		t.Fatalf("RecordFailedDeploy(ref-drop): %v", err)
	}
	if cleared, err := h.coord.ClearFailedDeploy(ctx, "svc-w", "ref-drop"); err != nil || !cleared {
		t.Fatalf("ClearFailedDeploy(ref-drop) = (%t, %v)", cleared, err)
	}

	// Swap to a lagging standby seeded directly with the cleared hold.
	db2Path := filepath.Join(h.dir, "queue2.sqlite")
	db2, err := store.OpenSQLite(ctx, db2Path, h.walLog)
	if err != nil {
		t.Fatalf("OpenSQLite(db2): %v", err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	rawDB2, err := sql.Open("sqlite", db2Path)
	if err != nil {
		t.Fatalf("sql.Open(db2): %v", err)
	}
	defer func() { _ = rawDB2.Close() }()
	if _, err := rawDB2.ExecContext(ctx,
		`INSERT INTO failed_deploys (target_key, ref, reason, request_id, recorded_at) VALUES (?, ?, ?, ?, ?)`,
		"svc-w", "ref-drop", "temporary hold", "", h.now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("seed db2 stale hold: %v", err)
	}
	if err := h.coord.SwapStore(db2); err != nil {
		t.Fatalf("SwapStore(db2): %v", err)
	}
	if err := h.coord.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(db2): %v", err)
	}
	if held, err := db2.IsFailedDeployHeld(ctx, "svc-w", "ref-keep"); err != nil || !held {
		t.Fatalf("ref-keep missing after failover: (%t, %v)", held, err)
	}
	if held, err := db2.IsFailedDeployHeld(ctx, "svc-w", "ref-drop"); err != nil || held {
		t.Fatalf("ref-drop resurrected after failover: (%t, %v)", held, err)
	}
}

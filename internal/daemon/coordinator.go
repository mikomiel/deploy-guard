// Package daemon runs the single-loop coordinator and reconciler over the
// durable store, write-ahead log, and detached scope backend.
package daemon

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

const (
	defaultPollInterval = 50 * time.Millisecond
	subscriberBufSize   = 32
	walFallbackTimeout  = 5 * time.Second
	maxReasonBytes      = 4096
	maxPlansJSONBytes   = 512 << 10
)

// ErrInvalidConfig reports missing or invalid coordinator configuration.
var ErrInvalidConfig = errors.New("invalid coordinator config")

// ErrUnknownTarget reports an enqueue or resolve request for an unconfigured target.
var ErrUnknownTarget = errors.New("unknown target")

// ErrShadowTarget reports an attempted enqueue, launch, or stop on a shadow-mode target.
var ErrShadowTarget = errors.New("target is in shadow mode")

func isPlannedTriggerCaller(callerID string) bool {
	return strings.HasPrefix(callerID, "trigger:plan:") || strings.HasPrefix(callerID, "trigger:forge-plan:")
}

var errReconcileStale = fmt.Errorf("%w: coordinator state changed during reconcile", store.ErrReconcileRequired)

// Event kind values emitted on Coordinator subscriber channels.
const (
	EventClaimed      = "claimed"
	EventStarted      = "started"
	EventContention   = "contention"
	EventRefused      = "refused"
	EventUncertain    = "uncertain"
	EventCompleted    = "completed"
	EventOverridden   = "overridden"
	EventReconciled   = "reconciled"
	EventReattached   = "reattached"
	EventStoreSwapped = "store_swapped"
	EventWALFallback  = "wal_fallback"
)

// ScopeHandle represents a detached execution scope handle.
type ScopeHandle interface {
	Meta() scope.ScopeMeta
	Wait(ctx context.Context) (scope.RunResult, error)
}

// ScopeBackend launches, lists, reattaches, and stops detached scopes.
type ScopeBackend interface {
	Start(ctx context.Context, id string, s scope.ExecSpec, req driver.Request) (ScopeHandle, error)
	ListLive(ctx context.Context) (map[string]bool, error)
	Reattach(ctx context.Context, id string) (ScopeHandle, bool, error)
	Stop(ctx context.Context, id string) error
}

type scopeManagerAdapter struct {
	mgr *scope.Manager
}

// WrapScopeManager adapts a *scope.Manager to ScopeBackend, returning nil when
// m is nil.
func WrapScopeManager(m *scope.Manager) ScopeBackend {
	if m == nil {
		return nil
	}
	return &scopeManagerAdapter{mgr: m}
}

func (a *scopeManagerAdapter) Start(ctx context.Context, id string, s scope.ExecSpec, req driver.Request) (ScopeHandle, error) {
	h, err := a.mgr.Start(ctx, id, s, req)
	if err != nil || h == nil {
		return nil, err
	}
	return h, nil
}

func (a *scopeManagerAdapter) ListLive(ctx context.Context) (map[string]bool, error) {
	return a.mgr.ListLive(ctx)
}

func (a *scopeManagerAdapter) Reattach(ctx context.Context, id string) (ScopeHandle, bool, error) {
	h, live, err := a.mgr.Reattach(ctx, id)
	if err != nil || h == nil {
		return nil, live, err
	}
	return h, live, nil
}

func (a *scopeManagerAdapter) Stop(ctx context.Context, id string) error {
	return a.mgr.Stop(ctx, id)
}

// TargetSpec describes how to launch a claimed request in a detached scope.
type TargetSpec struct {
	Exec      scope.ExecSpec
	DriverReq driver.Request
	Ref       string
}

// TargetResolver maps a persisted request to its execution specification.
type TargetResolver interface {
	Resolve(ctx context.Context, req store.Request) (TargetSpec, error)
}

// Observer performs read-only driver observation for uncertain requests.
type Observer interface {
	Observe(ctx context.Context, req driver.Request) (driver.Response, error)
}

// Event reports a coordinator lifecycle or contention transition.
type Event struct {
	Time       time.Time
	Kind       string
	RequestID  string
	State      contract.RequestState
	Outcome    contract.Outcome
	Contention contract.ContentionCode
	Reason     string
	Detail     string
	Err        string
}

// StatusSnapshot summarizes coordinator health, queue depth, and active locks.
type StatusSnapshot struct {
	Healthy          bool
	NeedsReconcile   bool
	QueueDepth       int
	RunningCount     int
	UncertainCount   int
	ActiveRequestIDs []string
	Reservations     []store.Reservation
}

// Config configures a Coordinator.
type Config struct {
	Store        *store.Store
	WAL          *wal.Log
	Backend      ScopeBackend
	Resolver     TargetResolver
	Observer     Observer
	Logger       *slog.Logger
	OnEvent      func(Event)
	PollInterval time.Duration
	Now          func() time.Time
}

type subscriber struct {
	requestID string
	ch        chan Event
	closed    bool
}

type watcherEntry struct {
	done chan struct{}
}

type launchEntry struct {
	done chan struct{}
}

type overrideEntry struct {
	guardRisk bool
}

// Coordinator drives claim, launch, watch, override, and reconciliation loops.
// Lock order: walMu -> storeMu -> mu. Neither walMu, storeMu, nor mu is held
// across backend, resolver, or observer calls.
type Coordinator struct {
	storeMu sync.RWMutex
	store   *store.Store

	walMu sync.Mutex
	wal   *wal.Log

	backend  ScopeBackend
	resolver TargetResolver
	observer Observer
	logger   *slog.Logger
	onEvent  func(Event)
	poll     time.Duration
	nowFn    func() time.Time

	mu             sync.Mutex
	healthy        bool
	needsReconcile bool
	healthEpoch    uint64
	storeEpoch     uint64
	runCtx         context.Context
	watchers       map[string]*watcherEntry
	launching      map[string]*launchEntry
	overriding     map[string]*overrideEntry
	subs           map[*subscriber]struct{}
	subsClosed     bool

	wg sync.WaitGroup
}

// New validates cfg and constructs a Coordinator requiring reconciliation before
// its first claim.
func New(cfg Config) (*Coordinator, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: store is required", ErrInvalidConfig)
	}
	if cfg.WAL == nil {
		return nil, fmt.Errorf("%w: wal is required", ErrInvalidConfig)
	}
	if cfg.Backend == nil {
		return nil, fmt.Errorf("%w: backend is required", ErrInvalidConfig)
	}
	if cfg.Resolver == nil {
		return nil, fmt.Errorf("%w: resolver is required", ErrInvalidConfig)
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Coordinator{
		store:          cfg.Store,
		wal:            cfg.WAL,
		backend:        cfg.Backend,
		resolver:       cfg.Resolver,
		observer:       cfg.Observer,
		logger:         logger,
		onEvent:        cfg.OnEvent,
		poll:           poll,
		nowFn:          nowFn,
		needsReconcile: true,
		watchers:       make(map[string]*watcherEntry),
		launching:      make(map[string]*launchEntry),
		overriding:     make(map[string]*overrideEntry),
		subs:           make(map[*subscriber]struct{}),
	}, nil
}

func (c *Coordinator) now() time.Time {
	return c.nowFn().UTC()
}

func (c *Coordinator) withStore(fn func(*store.Store)) {
	c.storeMu.RLock()
	defer c.storeMu.RUnlock()
	fn(c.store)
}

func (c *Coordinator) markUnhealthyLocked() {
	c.healthy = false
	c.needsReconcile = true
	c.healthEpoch++
}

func (c *Coordinator) markUnhealthy() {
	c.mu.Lock()
	c.markUnhealthyLocked()
	c.mu.Unlock()
}

func (c *Coordinator) currentHealthEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.healthEpoch
}

func (c *Coordinator) healthEpochCurrent(epoch uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.healthEpoch == epoch
}

func (c *Coordinator) finishReconcile(epoch uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.healthEpoch != epoch {
		c.healthy = false
		c.needsReconcile = true
		return false
	}
	c.healthy = true
	c.needsReconcile = false
	return true
}

func (c *Coordinator) needsReconcileFlag() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.needsReconcile
}

func (c *Coordinator) launchAuthorizedLocked(hEpoch, stEpoch uint64) bool {
	return c.healthy && !c.needsReconcile && c.healthEpoch == hEpoch && c.storeEpoch == stEpoch
}

func (c *Coordinator) launchAuthorized(hEpoch, stEpoch uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.launchAuthorizedLocked(hEpoch, stEpoch)
}

func (c *Coordinator) tryBeginReconcileOp(id string) (*launchEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ov := c.overriding[id]; ov != nil {
		ov.guardRisk = true
		return nil, false
	}
	if c.watchers[id] != nil || c.launching[id] != nil {
		return nil, false
	}
	ls := &launchEntry{done: make(chan struct{})}
	c.launching[id] = ls
	return ls, true
}

func (c *Coordinator) beginUncertainOp(id string) (*launchEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.watchers[id] != nil || c.launching[id] != nil || c.overriding[id] != nil {
		return nil, false
	}
	ls := &launchEntry{done: make(chan struct{})}
	c.launching[id] = ls
	return ls, true
}

func (c *Coordinator) endLaunch(id string, ls *launchEntry) {
	c.mu.Lock()
	if c.launching[id] == ls {
		delete(c.launching, id)
	}
	c.mu.Unlock()
	close(ls.done)
}

func (c *Coordinator) inFlightForReconcile(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ov := c.overriding[id]; ov != nil {
		ov.guardRisk = true
		return true
	}
	return c.launching[id] != nil
}

func (c *Coordinator) yieldToOverride(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ov := c.overriding[id]; ov != nil {
		ov.guardRisk = true
		return true
	}
	return false
}

func (c *Coordinator) runCtxOr(fallback context.Context) context.Context {
	c.mu.Lock()
	rc := c.runCtx
	c.mu.Unlock()
	if rc != nil {
		return rc
	}
	return fallback
}

// Subscribe returns a buffered event stream filtered by requestID (or all
// events when requestID is empty) and an idempotent unsubscribe callback.
func (c *Coordinator) Subscribe(requestID string) (<-chan Event, func()) {
	sub := &subscriber{
		requestID: requestID,
		ch:        make(chan Event, subscriberBufSize),
	}
	c.mu.Lock()
	if c.subsClosed {
		sub.closed = true
		close(sub.ch)
		c.mu.Unlock()
		return sub.ch, func() {}
	}
	c.subs[sub] = struct{}{}
	c.mu.Unlock()

	unsub := func() {
		c.mu.Lock()
		if !sub.closed {
			sub.closed = true
			delete(c.subs, sub)
			close(sub.ch)
		}
		c.mu.Unlock()
	}
	return sub.ch, unsub
}

func (c *Coordinator) emit(ev Event) {
	if ev.Time.IsZero() {
		ev.Time = c.now()
	}
	c.mu.Lock()
	if !c.subsClosed {
		for sub := range c.subs {
			if sub.closed || (sub.requestID != "" && sub.requestID != ev.RequestID) {
				continue
			}
			select {
			case sub.ch <- ev:
			default:
			}
		}
	}
	c.mu.Unlock()
	if c.onEvent != nil {
		c.onEvent(ev)
	}
	c.logEvent(ev)
}

func (c *Coordinator) logEvent(ev Event) {
	level := slog.LevelInfo
	switch ev.Kind {
	case EventWALFallback:
		level = slog.LevelError
	case EventContention, EventRefused, EventUncertain, EventStoreSwapped:
		level = slog.LevelWarn
	}
	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs, slog.String("kind", ev.Kind))
	if ev.RequestID != "" {
		attrs = append(attrs, slog.String("request_id", ev.RequestID))
	}
	if ev.State != "" {
		attrs = append(attrs, slog.String("state", string(ev.State)))
	}
	if ev.Outcome != "" {
		attrs = append(attrs, slog.String("outcome", string(ev.Outcome)))
	}
	if ev.Contention != "" {
		attrs = append(attrs, slog.String("contention", string(ev.Contention)))
	}
	if ev.Reason != "" {
		attrs = append(attrs, slog.String("reason", ev.Reason))
	}
	if ev.Detail != "" {
		attrs = append(attrs, slog.String("detail", ev.Detail))
	}
	if ev.Err != "" {
		attrs = append(attrs, slog.String("err", ev.Err))
	}
	c.logger.LogAttrs(context.Background(), level, "coordinator event", attrs...)
}

func (c *Coordinator) closeSubscribers() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subsClosed {
		return
	}
	c.subsClosed = true
	for sub := range c.subs {
		if !sub.closed {
			sub.closed = true
			delete(c.subs, sub)
			close(sub.ch)
		}
	}
}

// SwapStore replaces the active Store and marks the coordinator unhealthy until
// Reconcile succeeds against the new store.
func (c *Coordinator) SwapStore(s *store.Store) error {
	if s == nil {
		return fmt.Errorf("%w: store is required", ErrInvalidConfig)
	}
	c.storeMu.Lock()
	c.store = s
	c.mu.Lock()
	c.storeEpoch++
	c.markUnhealthyLocked()
	c.mu.Unlock()
	c.storeMu.Unlock()
	c.emit(Event{
		Time:   c.now(),
		Kind:   EventStoreSwapped,
		Detail: "store swapped; reconciliation required",
	})
	return nil
}

// Enqueue forwards to the active Store under walMu -> storeMu.RLock -> mu,
// failing closed with ErrUnknownTarget for unconfigured targets and with
// store.ErrReconcileRequired until the store is reconciled.
func (c *Coordinator) Enqueue(ctx context.Context, in store.EnqueueInput) (store.EnqueueResult, error) {
	if v, ok := c.resolver.(interface{ HasTarget(string) bool }); ok && !v.HasTarget(in.TargetKey) {
		return store.EnqueueResult{}, fmt.Errorf("%w: %q", ErrUnknownTarget, in.TargetKey)
	}
	if err := c.requireExecuteMode(in.TargetKey); err != nil {
		return store.EnqueueResult{}, err
	}
	if in.Now.IsZero() {
		in.Now = c.now()
	}
	var (
		res store.EnqueueResult
		err error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		res, err = s.Enqueue(ctx, in)
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return res, err
}

// Approve forwards to the active Store under walMu -> storeMu.RLock -> mu,
// failing closed with store.ErrReconcileRequired until the store is reconciled.
func (c *Coordinator) Approve(ctx context.Context, requestID string) (store.Request, error) {
	var (
		req store.Request
		err error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		req, err = s.Approve(ctx, requestID, c.now())
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return req, err
}

// CancelCaller forwards to the active Store under walMu -> storeMu.RLock -> mu,
// failing closed with store.ErrReconcileRequired until the store is reconciled.
func (c *Coordinator) CancelCaller(ctx context.Context, requestID, callerID, idempotencyKey string) (store.CancelResult, error) {
	var (
		res store.CancelResult
		err error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		res, err = s.CancelCaller(ctx, requestID, callerID, idempotencyKey, c.now())
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return res, err
}

// GetRequest reads a single persisted request from the active Store.
func (c *Coordinator) GetRequest(ctx context.Context, id string) (store.Request, error) {
	var (
		req store.Request
		err error
	)
	c.withStore(func(s *store.Store) {
		req, err = s.Get(ctx, id)
	})
	return req, err
}

// ListQueue returns queued and waiting-approval requests from the active Store.
func (c *Coordinator) ListQueue(ctx context.Context) ([]store.Request, error) {
	var (
		out []store.Request
		err error
	)
	c.withStore(func(s *store.Store) {
		out, err = s.ListQueue(ctx)
	})
	return out, err
}

// ListActive returns running and uncertain requests from the active Store.
func (c *Coordinator) ListActive(ctx context.Context) ([]store.Request, error) {
	var (
		out []store.Request
		err error
	)
	c.withStore(func(s *store.Store) {
		out, err = s.ListActive(ctx)
	})
	return out, err
}

// ListFailedDeploys returns held rollback-refusal entries for targetKey.
func (c *Coordinator) ListFailedDeploys(ctx context.Context, targetKey string) ([]store.FailedDeploy, error) {
	var (
		out []store.FailedDeploy
		err error
	)
	c.withStore(func(s *store.Store) {
		out, err = s.ListFailedDeploys(ctx, targetKey)
	})
	return out, err
}

// RecordFailedDeploy records a rollback-refusal hold under walMu -> storeMu.RLock -> mu,
// failing closed with store.ErrReconcileRequired until the store is reconciled.
func (c *Coordinator) RecordFailedDeploy(ctx context.Context, targetKey, ref, reason, requestID string) error {
	var err error
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		err = s.RecordFailedDeploy(ctx, targetKey, ref, trimReason(reason), requestID, c.now())
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return err
}

// ClearFailedDeploy clears a rollback-refusal hold under walMu -> storeMu.RLock -> mu,
// failing closed with store.ErrReconcileRequired until the store is reconciled.
func (c *Coordinator) ClearFailedDeploy(ctx context.Context, targetKey, ref string) (bool, error) {
	var (
		cleared bool
		err     error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		cleared, err = s.ClearFailedDeploy(ctx, targetKey, ref)
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return cleared, err
}

// Snapshot returns health, queue depth, active requests, and current locks.
func (c *Coordinator) Snapshot(ctx context.Context) (StatusSnapshot, error) {
	var (
		queue          []store.Request
		active         []store.Request
		res            []store.Reservation
		healthy        bool
		needsReconcile bool
		err            error
	)
	c.withStore(func(s *store.Store) {
		if queue, err = s.ListQueue(ctx); err != nil {
			return
		}
		if active, err = s.ListActive(ctx); err != nil {
			return
		}
		if res, err = s.ListReservations(ctx); err != nil {
			return
		}
		c.mu.Lock()
		healthy, needsReconcile = c.healthy, c.needsReconcile
		c.mu.Unlock()
	})
	if err != nil {
		return StatusSnapshot{}, err
	}
	snap := StatusSnapshot{
		Healthy:          healthy,
		NeedsReconcile:   needsReconcile,
		QueueDepth:       len(queue),
		ActiveRequestIDs: make([]string, 0, len(active)),
		Reservations:     res,
	}
	for _, req := range active {
		snap.ActiveRequestIDs = append(snap.ActiveRequestIDs, req.ID)
		switch req.State {
		case contract.StateRunning:
			snap.RunningCount++
		case contract.StateUncertain:
			snap.UncertainCount++
		}
	}
	return snap, nil
}

// Run is single-use per Coordinator instance (construct a new Coordinator to
// restart). It reconciles once and polls Step until ctx is canceled. On
// cancellation it leaves live detached scopes running without calling Stop or
// marking them uncertain, waits for watcher goroutines to exit, and closes
// subscribers.
// Wait blocks until all coordinator watcher goroutines have exited.
func (c *Coordinator) Wait() {
	c.wg.Wait()
}

// Run reconciles once and drives the coordinator loop until ctx is canceled.
func (c *Coordinator) Run(ctx context.Context) error {
	return c.RunWithReady(ctx, nil)
}

// RunWithReady reconciles under one shared cancelable watcher context, invokes
// onReady once reconciled, and drives the coordinator loop. Every exit path
// cancels and drains all started watchers before returning.
func (c *Coordinator) RunWithReady(ctx context.Context, onReady func(context.Context) error) error {
	watchCtx, cancelWatch := context.WithCancel(ctx)
	c.mu.Lock()
	c.runCtx = watchCtx
	c.mu.Unlock()
	defer func() {
		cancelWatch()
		c.wg.Wait()
		c.mu.Lock()
		c.runCtx = nil
		c.mu.Unlock()
		c.closeSubscribers()
	}()

	for {
		err := c.Reconcile(watchCtx)
		if err == nil {
			break
		}
		if !errors.Is(err, errReconcileStale) || watchCtx.Err() != nil {
			return err
		}
	}

	if onReady != nil {
		if err := onReady(watchCtx); err != nil {
			return err
		}
	}

	ticker := time.NewTicker(c.poll)
	defer ticker.Stop()
	for {
		if err := watchCtx.Err(); err != nil {
			return err
		}
		claimed, err := c.Step(watchCtx)
		if watchCtx.Err() != nil {
			return watchCtx.Err()
		}
		if claimed && err == nil {
			continue
		}
		select {
		case <-watchCtx.Done():
			return watchCtx.Err()
		case <-ticker.C:
		}
	}
}

// Step reconciles if needed, claims the next eligible request, persists start
// intent in the WAL before launching its detached scope, and starts a watcher
// goroutine.
func (c *Coordinator) Step(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if c.needsReconcileFlag() {
		if err := c.Reconcile(ctx); err != nil {
			return false, err
		}
	}

	var (
		claim   store.ClaimResult
		hEpoch  uint64
		stEpoch uint64
		ls      *launchEntry
		err     error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		hEpoch = c.healthEpoch
		stEpoch = c.storeEpoch
		c.mu.Unlock()
		claim, err = s.ClaimNext(ctx, c.now())
		if err == nil && claim.Claimed {
			ls = &launchEntry{done: make(chan struct{})}
			c.mu.Lock()
			c.launching[claim.Request.ID] = ls
			c.mu.Unlock()
		}
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (!errors.Is(err, errReconcileStale) && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	if err != nil {
		return false, err
	}
	if !claim.Claimed {
		if ct := claim.Contention; ct != nil {
			c.emit(Event{
				Time:       c.now(),
				Kind:       EventContention,
				RequestID:  ct.RequestID,
				Contention: ct.Code,
				Detail:     contentionDetail(ct),
			})
		}
		return false, nil
	}

	req := claim.Request
	defer c.endLaunch(req.ID, ls)

	c.emit(Event{
		Time:      c.now(),
		Kind:      EventClaimed,
		RequestID: req.ID,
		State:     req.State,
	})
	if c.yieldToOverride(req.ID) {
		return true, nil
	}

	if err := c.requireExecuteMode(req.TargetKey); err != nil {
		reason := fmt.Sprintf("launch blocked for %q: %s", req.TargetKey, err.Error())
		_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeRefused, reason, nil, "", "", false, false)
		return true, errors.Join(err, compErr)
	}
	spec, err := c.resolver.Resolve(ctx, req)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			c.markUnhealthy()
			return true, err
		}
		if !c.launchAuthorized(hEpoch, stEpoch) {
			return true, errReconcileStale
		}
		if isValidationError(err) {
			_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeInvalidRequest, trimReason(err.Error()), nil, "", "", false, false)
			return true, errors.Join(err, compErr)
		}
		_, uErr := c.markUncertainOrWAL(ctx, req, "resolve failed: "+trimReason(err.Error()))
		return true, errors.Join(err, uErr)
	}

	if req.DeployRef != "" && spec.Ref != "" && spec.Ref != req.DeployRef {
		if !c.launchAuthorized(hEpoch, stEpoch) {
			return true, errReconcileStale
		}
		mismatchErr := fmt.Errorf("%w: resolved ref %q conflicts with deploy_ref %q", store.ErrInvalidRequest, spec.Ref, req.DeployRef)
		_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeInvalidRequest, trimReason(mismatchErr.Error()), nil, "", "", false, false)
		return true, errors.Join(mismatchErr, compErr)
	}
	effRef := spec.Ref
	if effRef == "" {
		effRef = req.DeployRef
	}
	if req.Class == contract.ClassDeploy && effRef != "" {
		var (
			held    bool
			holdErr error
		)
		c.withStore(func(s *store.Store) {
			c.mu.Lock()
			ok := c.launchAuthorizedLocked(hEpoch, stEpoch)
			c.mu.Unlock()
			if !ok {
				holdErr = errReconcileStale
				return
			}
			held, holdErr = s.IsFailedDeployHeld(ctx, req.TargetKey, effRef)
		})
		if errors.Is(holdErr, errReconcileStale) {
			return true, holdErr
		}
		if holdErr != nil {
			_, uErr := c.markUncertainOrWAL(ctx, req, "failed deploy hold check error: "+trimReason(holdErr.Error()))
			return true, errors.Join(holdErr, uErr)
		}
		if held {
			reason := fmt.Sprintf("ref %s is held after a prior failed deploy", effRef)
			_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeRefused, reason, nil, "", "", false, false)
			return true, compErr
		}
		if req.DeployRef == "" {
			setCtx, setCancel := c.writeContext(ctx)
			var (
				updated store.Request
				setErr  error
			)
			c.walMu.Lock()
			beforeSeq := c.wal.LastSeq()
			c.withStore(func(s *store.Store) {
				c.mu.Lock()
				ok := c.launchAuthorizedLocked(hEpoch, stEpoch)
				c.mu.Unlock()
				if !ok {
					setErr = errReconcileStale
					return
				}
				updated, setErr = s.SetDeployRef(setCtx, req.ID, effRef, c.now())
			})
			walAhead := setErr != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(setErr, store.ErrReconcileRequired) && !errors.Is(setErr, errReconcileStale)))
			if walAhead {
				c.markUnhealthy()
			}
			c.walMu.Unlock()
			setCancel()
			if errors.Is(setErr, errReconcileStale) {
				return true, setErr
			}
			if setErr != nil {
				if !walAhead && isValidationError(setErr) {
					_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeInvalidRequest, trimReason(setErr.Error()), nil, "", "", false, false)
					return true, errors.Join(setErr, compErr)
				}
				_, uErr := c.markUncertainOrWAL(ctx, req, "set deploy_ref failed: "+trimReason(setErr.Error()))
				return true, errors.Join(setErr, uErr)
			}
			req = updated
		}
	}

	if err := ctx.Err(); err != nil {
		c.markUnhealthy()
		return true, err
	}
	if !c.launchAuthorized(hEpoch, stEpoch) {
		return true, errReconcileStale
	}
	if c.yieldToOverride(req.ID) {
		return true, nil
	}

	// Persist EventStart (with TargetKey and DeployRef when set) before launch so
	// standby failover never loses start intent or rollback-latch ref metadata.
	if startErr := c.markStartedOrWAL(ctx, req, hEpoch, stEpoch); startErr != nil {
		return true, startErr
	}
	if !c.launchAuthorized(hEpoch, stEpoch) {
		return true, errReconcileStale
	}
	if c.yieldToOverride(req.ID) {
		return true, nil
	}

	driverReq := prepareDriverRequest(spec.DriverReq, req)
	handle, err := c.backend.Start(ctx, req.ID, spec.Exec, driverReq)
	if err != nil {
		if isPreLaunchStartError(err) {
			_, compErr := c.completeOrWAL(ctx, req, contract.StateFailed, contract.OutcomeInvalidRequest, trimReason(err.Error()), nil, "", "", false, false)
			return true, errors.Join(err, compErr)
		}
		_, uErr := c.markUncertainOrWAL(ctx, req, "scope start uncertain: "+trimReason(err.Error()))
		return true, errors.Join(err, uErr)
	}
	if handle == nil {
		startErr := fmt.Errorf("%w: backend returned nil handle", scope.ErrScopeNotLive)
		_, uErr := c.markUncertainOrWAL(ctx, req, "scope start returned nil handle")
		return true, errors.Join(startErr, uErr)
	}

	c.emit(Event{
		Time:      c.now(),
		Kind:      EventStarted,
		RequestID: req.ID,
		State:     contract.StateRunning,
	})
	c.startWatcher(c.runCtxOr(ctx), req, handle, false, nil)
	return true, nil
}

func prepareDriverRequest(dreq driver.Request, req store.Request) driver.Request {
	if dreq.Protocol == "" {
		dreq.Protocol = driver.ProtocolVersion
	}
	if dreq.Verb == "" {
		dreq.Verb = driver.VerbRun
	}
	if dreq.RequestID == "" {
		dreq.RequestID = req.ID
	}
	if dreq.Operation == "" {
		dreq.Operation = req.Operation
	}
	if dreq.Target == "" {
		dreq.Target = req.TargetKey
	}
	if len(dreq.Resources) == 0 {
		dreq.Resources = slices.Clone(req.Resources)
	}
	return dreq
}

func (c *Coordinator) startWatcher(watchCtx context.Context, req store.Request, handle ScopeHandle, viaReconcile bool, reconcileDone <-chan struct{}) {
	c.mu.Lock()
	if _, exists := c.watchers[req.ID]; exists {
		c.mu.Unlock()
		return
	}
	entry := &watcherEntry{done: make(chan struct{})}
	c.watchers[req.ID] = entry
	c.wg.Add(1)
	c.mu.Unlock()

	go func() {
		defer func() {
			c.mu.Lock()
			if c.watchers[req.ID] == entry {
				delete(c.watchers, req.ID)
			}
			c.mu.Unlock()
			close(entry.done)
			c.wg.Done()
		}()
		res, waitErr := handle.Wait(watchCtx)
		if watchCtx.Err() != nil {
			// Leave detached scope alive for the next daemon restart.
			return
		}
		if reconcileDone != nil {
			select {
			case <-reconcileDone:
			case <-watchCtx.Done():
				return
			}
		}
		c.mu.Lock()
		ov := c.overriding[req.ID]
		if ov != nil {
			ov.guardRisk = true
		}
		c.mu.Unlock()
		if ov != nil {
			return
		}
		if _, err := c.finalizeRunResult(watchCtx, req, res, waitErr, viaReconcile, false); err != nil {
			c.markUnhealthy()
		}
	}()
}

// Override stops any live scope for id before recording an operator override.
// If stopping fails, the request is not overridden and reservations remain held;
// reconciliation is required whenever a live watcher or stop attempt may have
// raced scope completion.
func (c *Coordinator) Override(ctx context.Context, id, reason string, out contract.Outcome) (store.Request, error) {
	reason = trimReason(reason)
	if reason == "" {
		return store.Request{}, fmt.Errorf("%w: reason is required", store.ErrInvalidRequest)
	}
	if out != contract.OutcomeCanceled && out != contract.OutcomeRefused {
		return store.Request{}, fmt.Errorf("%w: invalid override outcome %q", store.ErrInvalidRequest, out)
	}

	c.mu.Lock()
	if c.overriding[id] != nil {
		c.mu.Unlock()
		return store.Request{}, fmt.Errorf("%w: override already in progress for %s", store.ErrInvalidRequest, id)
	}
	ls := c.launching[id]
	entry := c.watchers[id]
	ov := &overrideEntry{guardRisk: entry != nil || ls != nil}
	c.overriding[id] = ov
	c.mu.Unlock()

	committed := false
	defer func() {
		c.mu.Lock()
		delete(c.overriding, id)
		if !committed && ov.guardRisk {
			c.markUnhealthyLocked()
		}
		c.mu.Unlock()
	}()

	if ls != nil {
		select {
		case <-ls.done:
		case <-ctx.Done():
			return store.Request{}, ctx.Err()
		}
		c.mu.Lock()
		entry = c.watchers[id]
		c.mu.Unlock()
	}

	needStop := entry != nil
	if !needStop {
		h, live, err := c.backend.Reattach(ctx, id)
		if err != nil && !errors.Is(err, scope.ErrScopeNotFound) {
			c.mu.Lock()
			ov.guardRisk = true
			c.mu.Unlock()
			return store.Request{}, fmt.Errorf("reattach before override %s: %w", id, err)
		}
		needStop = h != nil || live
	}
	if needStop {
		// Fail closed: never invoke backend.Stop when target ownership or mode
		// cannot be established. On DB outage, fall back to the WAL's authoritative
		// request record so execute targets keep WAL override recovery while shadow
		// targets remain strictly un-stoppable.
		var (
			targetKey string
			lookupErr error
		)
		c.withStore(func(s *store.Store) {
			var r store.Request
			r, lookupErr = s.Get(ctx, id)
			if lookupErr == nil {
				targetKey = r.TargetKey
			}
		})
		if lookupErr != nil && c.wal != nil {
			events := c.wal.Events()
			for i := len(events) - 1; i >= 0; i-- {
				ev := events[i]
				if ev.RequestID != id {
					continue
				}
				if ev.TargetKey != "" {
					targetKey = ev.TargetKey
					break
				}
				if ev.RequestMeta != nil && ev.RequestMeta.TargetKey != "" {
					targetKey = ev.RequestMeta.TargetKey
					break
				}
			}
		}
		if targetKey == "" {
			return store.Request{}, fmt.Errorf("lookup target before override stop %s: %w", id, lookupErr)
		}
		if err := c.requireExecuteMode(targetKey); err != nil {
			return store.Request{}, fmt.Errorf("override stop blocked: %w", err)
		}
		c.mu.Lock()
		ov.guardRisk = true
		c.mu.Unlock()
		if err := c.backend.Stop(ctx, id); err != nil {
			return store.Request{}, fmt.Errorf("stop before override %s: %w", id, err)
		}
	}
	if entry != nil {
		select {
		case <-entry.done:
		case <-ctx.Done():
			return store.Request{}, ctx.Err()
		}
	}

	writeCtx, cancel := c.writeContext(ctx)
	defer cancel()
	now := c.now()

	var (
		req      store.Request
		err      error
		walErr   error
		fallback bool
	)
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		req, err = s.Override(writeCtx, id, reason, out, now)
	})
	if err != nil {
		if errors.Is(err, store.ErrReconcileRequired) {
			c.markUnhealthy()
		} else if isDBFallbackEligible(err) {
			walErr = c.appendWALOverrideIfNeededLocked(ctx, id, reason, out, now)
			c.markUnhealthy()
			fallback = true
		}
	}
	c.walMu.Unlock()
	if err != nil {
		if fallback {
			c.emit(Event{
				Time:      now,
				Kind:      EventWALFallback,
				RequestID: id,
				State:     contract.StateFailed,
				Outcome:   out,
				Reason:    reason,
				Err:       errors.Join(err, walErr).Error(),
			})
			return store.Request{}, errors.Join(err, walErr)
		}
		return store.Request{}, err
	}
	committed = true
	c.emit(Event{
		Time:      now,
		Kind:      EventOverridden,
		RequestID: req.ID,
		State:     req.State,
		Outcome:   req.Outcome,
		Reason:    reason,
	})
	return req, nil
}

type mappedResult struct {
	uncertain  bool
	state      contract.RequestState
	outcome    contract.Outcome
	plans      []string
	reason     string
	detail     string
	contention contract.ContentionCode
}

func mapRunResult(req store.Request, res scope.RunResult, waitErr error) mappedResult {
	if errors.Is(waitErr, scope.ErrTeardownFailed) || errors.Is(waitErr, scope.ErrOutputTooLarge) {
		return mappedResult{uncertain: true, reason: trimReason(waitErr.Error())}
	}
	if res.ExitState != scope.ExitProven {
		reason := trimReason(res.Error)
		if reason == "" && waitErr != nil {
			reason = trimReason(waitErr.Error())
		}
		if reason == "" {
			reason = "scope exit unproven"
		}
		return mappedResult{uncertain: true, reason: reason}
	}
	if res.Response == nil {
		reason := trimReason(res.Error)
		if reason == "" && waitErr != nil {
			reason = trimReason(waitErr.Error())
		}
		if reason == "" {
			reason = "missing driver response"
		}
		return mappedResult{uncertain: true, reason: reason}
	}

	resp := res.Response
	expected := driver.Request{
		Protocol:  driver.ProtocolVersion,
		Verb:      driver.VerbRun,
		RequestID: req.ID,
		Operation: req.Operation,
	}
	if err := resp.ValidateFor(expected); err != nil {
		return mappedResult{
			uncertain:  true,
			reason:     "invalid driver response: " + trimReason(err.Error()),
			contention: resp.Contention,
		}
	}

	detail := trimReason(resp.Summary)
	if resp.ContentionOwner != "" {
		owner := "owner=" + resp.ContentionOwner
		if detail == "" {
			detail = owner
		} else {
			detail = detail + " (" + owner + ")"
		}
	}

	plans := canonicalPlans(resp.UnresolvedPlans)
	if plansExceedLimit(plans) {
		return mappedResult{
			uncertain:  true,
			reason:     fmt.Sprintf("unresolved_plans exceeds %d-byte limit (%d plans)", maxPlansJSONBytes, len(plans)),
			detail:     detail,
			contention: resp.Contention,
		}
	}

	switch resp.Outcome {
	case contract.OutcomeUncertain:
		reason := trimReason(resp.Summary)
		if reason == "" {
			reason = "driver reported uncertain outcome"
		}
		return mappedResult{uncertain: true, reason: reason, detail: detail, contention: resp.Contention}
	case contract.OutcomeCanceled:
		if resp.State == contract.StatePartial && len(plans) > 0 {
			return mappedResult{
				state:      contract.StatePartial,
				outcome:    contract.OutcomeCanceled,
				plans:      plans,
				reason:     trimReason(resp.Summary),
				detail:     detail,
				contention: resp.Contention,
			}
		}
		return mappedResult{
			state:      contract.StateFailed,
			outcome:    contract.OutcomeCanceled,
			plans:      plans,
			reason:     trimReason(resp.Summary),
			detail:     detail,
			contention: resp.Contention,
		}
	case contract.OutcomeRefused, contract.OutcomeInvalidRequest:
		return mappedResult{
			state:      contract.StateFailed,
			outcome:    resp.Outcome,
			plans:      plans,
			reason:     trimReason(resp.Summary),
			detail:     detail,
			contention: resp.Contention,
		}
	case contract.OutcomeOK:
		switch resp.State {
		case contract.StateSucceeded:
			if len(plans) > 0 {
				reason := trimReason(resp.Summary)
				if reason == "" {
					reason = "downgraded succeeded with unresolved plans"
				}
				return mappedResult{
					state:      contract.StatePartial,
					outcome:    contract.OutcomeOK,
					plans:      plans,
					reason:     reason,
					detail:     detail,
					contention: resp.Contention,
				}
			}
			return mappedResult{
				state:      contract.StateSucceeded,
				outcome:    contract.OutcomeOK,
				reason:     trimReason(resp.Summary),
				detail:     detail,
				contention: resp.Contention,
			}
		case contract.StatePartial:
			if len(plans) == 0 {
				return mappedResult{uncertain: true, reason: "partial response missing unresolved plans", detail: detail, contention: resp.Contention}
			}
			return mappedResult{
				state:      contract.StatePartial,
				outcome:    contract.OutcomeOK,
				plans:      plans,
				reason:     trimReason(resp.Summary),
				detail:     detail,
				contention: resp.Contention,
			}
		case contract.StateFailed:
			return mappedResult{
				state:      contract.StateFailed,
				outcome:    contract.OutcomeOK,
				plans:      plans,
				reason:     trimReason(resp.Summary),
				detail:     detail,
				contention: resp.Contention,
			}
		default:
			return mappedResult{uncertain: true, reason: fmt.Sprintf("unsupported run state %q", resp.State), detail: detail, contention: resp.Contention}
		}
	default:
		return mappedResult{uncertain: true, reason: fmt.Sprintf("unsupported outcome %q", resp.Outcome), detail: detail, contention: resp.Contention}
	}
}

// withWALWrite executes a WAL-first Store write under walMu -> storeMu.RLock -> mu,
// marking the coordinator unhealthy if the WAL advances or ErrReconcileRequired
// is returned so subsequent reads never observe a stale database snapshot.
func (c *Coordinator) withWALWrite(fn func(*store.Store) error) error {
	var err error
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		err = fn(s)
	})
	if err != nil && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return err
}

// SavePlan persists a canonical plan through the active Store under
// walMu -> storeMu.RLock -> mu, failing closed until reconciled.
func (c *Coordinator) SavePlan(ctx context.Context, p store.SavedPlan) error {
	return c.withWALWrite(func(s *store.Store) error {
		return s.SavePlan(ctx, p)
	})
}

// StoreEpoch returns the monotonically increasing store-swap generation.
func (c *Coordinator) StoreEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.storeEpoch
}

func (c *Coordinator) withHealthyStore(fn func(*store.Store) error) error {
	var err error
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		c.mu.Unlock()
		err = fn(s)
	})
	c.walMu.Unlock()
	return err
}

// GetPlan reads a saved plan from the active reconciled Store.
func (c *Coordinator) GetPlan(ctx context.Context, targetKey, ref string) (store.SavedPlan, bool, error) {
	var (
		p     store.SavedPlan
		found bool
	)
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		p, found, qErr = s.GetPlan(ctx, targetKey, ref)
		return qErr
	})
	return p, found, err
}

// GetSettleOrigin reads the durable truncated-bootstrap settle origin for targetKey.
func (c *Coordinator) GetSettleOrigin(ctx context.Context, targetKey string) (store.SettleOrigin, bool, error) {
	var (
		o     store.SettleOrigin
		found bool
	)
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		o, found, qErr = s.GetSettleOrigin(ctx, targetKey)
		return qErr
	})
	return o, found, err
}

// SaveSettleOrigin persists a daemon-observed settle origin in the bounded
// sidecar next to the WAL under the state lock, without WAL events or DB rows.
func (c *Coordinator) SaveSettleOrigin(ctx context.Context, o store.SettleOrigin) error {
	return c.withWALWrite(func(s *store.Store) error {
		return s.SaveSettleOrigin(ctx, o)
	})
}

// ClearSettleOrigin clears any persisted settle origin from the bounded sidecar
// next to the WAL under the state lock, without WAL events or DB rows.
func (c *Coordinator) ClearSettleOrigin(ctx context.Context, targetKey string) error {
	return c.withWALWrite(func(s *store.Store) error {
		return s.ClearSettleOrigin(ctx, targetKey)
	})
}

// PruneSettleOrigins removes sidecar entries for targets no longer configured.
func (c *Coordinator) PruneSettleOrigins(ctx context.Context, activeTargets []string) error {
	return c.withWALWrite(func(s *store.Store) error {
		return s.PruneSettleOrigins(ctx, activeTargets)
	})
}

// RecordDecision persists one trigger or shadow decision record through the
// bounded decision journal and decision_records table, marking the coordinator
// unhealthy on any non-stale error so a journal/DB divergence reconciles cleanly.
func (c *Coordinator) RecordDecision(ctx context.Context, rec store.DecisionRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := c.withWALWrite(func(s *store.Store) error {
		return s.RecordDecision(ctx, rec)
	})
	if err != nil &&
		!errors.Is(err, errReconcileStale) &&
		!errors.Is(err, store.ErrInvalidRequest) &&
		!errors.Is(err, store.ErrWALRequired) {
		c.markUnhealthy()
	}
	return err
}

// ListDecisions returns the most recent persisted decision records (newest first).
func (c *Coordinator) ListDecisions(ctx context.Context, targetKey string, limit int) ([]store.DecisionRecord, error) {
	var out []store.DecisionRecord
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		out, qErr = s.ListDecisions(ctx, targetKey, limit)
		return qErr
	})
	return out, err
}

// GetByCallerKey reads a caller-keyed request from the active reconciled Store.
func (c *Coordinator) GetByCallerKey(ctx context.Context, callerID, idempotencyKey string) (store.Request, bool, error) {
	var (
		req   store.Request
		found bool
	)
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		req, found, qErr = s.GetByCallerKey(ctx, callerID, idempotencyKey)
		return qErr
	})
	return req, found, err
}

// IsFailedDeployHeld checks rollback-refusal holds on the active reconciled Store.
func (c *Coordinator) IsFailedDeployHeld(ctx context.Context, targetKey, ref string) (bool, error) {
	var held bool
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		held, qErr = s.IsFailedDeployHeld(ctx, targetKey, ref)
		return qErr
	})
	return held, err
}

// ErrBoundaryChanged reports that the settle boundary or store epoch changed
// between admission evaluation and enqueue.
var ErrBoundaryChanged = errors.New("settle boundary changed")

// EnqueueWithBoundary atomically verifies storeEpoch and LastSucceededRef under
// walMu before enqueuing in, preventing stale forge admission across Complete or
// SwapStore.
func (c *Coordinator) EnqueueWithBoundary(ctx context.Context, in store.EnqueueInput, expectedBoundary string, expectedEpoch uint64) (store.EnqueueResult, error) {
	if v, ok := c.resolver.(interface{ HasTarget(string) bool }); ok && !v.HasTarget(in.TargetKey) {
		return store.EnqueueResult{}, fmt.Errorf("%w: %q", ErrUnknownTarget, in.TargetKey)
	}
	if err := c.requireExecuteMode(in.TargetKey); err != nil {
		return store.EnqueueResult{}, err
	}
	if in.Now.IsZero() {
		in.Now = c.now()
	}
	var (
		res store.EnqueueResult
		err error
	)
	c.walMu.Lock()
	beforeSeq := c.wal.LastSeq()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		if c.needsReconcile || !c.healthy {
			c.mu.Unlock()
			err = errReconcileStale
			return
		}
		if c.storeEpoch != expectedEpoch {
			c.mu.Unlock()
			err = ErrBoundaryChanged
			return
		}
		c.mu.Unlock()
		cur, bErr := s.LastSucceededRef(ctx, in.TargetKey)
		if bErr != nil {
			err = bErr
			return
		}
		if cur != expectedBoundary {
			err = ErrBoundaryChanged
			return
		}
		res, err = s.Enqueue(ctx, in)
	})
	if err != nil && !errors.Is(err, ErrBoundaryChanged) && (c.wal.LastSeq() != beforeSeq || (errors.Is(err, store.ErrReconcileRequired) && !errors.Is(err, errReconcileStale))) {
		c.markUnhealthy()
	}
	c.walMu.Unlock()
	return res, err
}

// LastSucceededRef reads the latest succeeded deploy_ref from the active reconciled Store.
func (c *Coordinator) LastSucceededRef(ctx context.Context, targetKey string) (string, error) {
	var ref string
	err := c.withHealthyStore(func(s *store.Store) error {
		var qErr error
		ref, qErr = s.LastSucceededRef(ctx, targetKey)
		return qErr
	})
	return ref, err
}

func (c *Coordinator) requireExecuteMode(targetKey string) error {
	mc, ok := c.resolver.(interface{ TargetMode(string) (string, bool) })
	if !ok {
		return fmt.Errorf("%w: target %q mode unavailable (resolver lacks TargetMode)", ErrShadowTarget, targetKey)
	}
	mode, found := mc.TargetMode(targetKey)
	if !found {
		return fmt.Errorf("%w: %q mode unavailable", ErrUnknownTarget, targetKey)
	}
	if mode == config.TargetModeShadow {
		return fmt.Errorf("%w: %q", ErrShadowTarget, targetKey)
	}
	if mode != config.TargetModeExecute {
		return fmt.Errorf("%w: %q mode %q is not execute", ErrShadowTarget, targetKey, mode)
	}
	return nil
}

func (c *Coordinator) finalizeRunResult(ctx context.Context, req store.Request, res scope.RunResult, waitErr error, viaReconcile, insideReconcile bool) (store.Request, error) {
	mapped := mapRunResult(req, res, waitErr)
	if !mapped.uncertain && mapped.outcome == contract.OutcomeOK && isPlannedTriggerCaller(req.CallerID) {
		verifyState := mapped.state
		if res.Response != nil && res.Response.State == contract.StateSucceeded {
			verifyState = contract.StateSucceeded
		}
		mismatch, vErr := c.verifyPlannedStages(ctx, req, res.Response, verifyState, insideReconcile)
		if vErr != nil {
			return store.Request{}, vErr
		}
		if mismatch != "" {
			mapped = mappedResult{
				uncertain:  true,
				reason:     mismatch,
				detail:     mapped.detail,
				contention: mapped.contention,
			}
		}
	}
	if mapped.uncertain {
		outReq, err := c.markUncertainOrWAL(ctx, req, mapped.reason)
		if err == nil && mapped.contention != "" {
			c.emit(Event{
				Time:       c.now(),
				Kind:       EventContention,
				RequestID:  req.ID,
				State:      contract.StateUncertain,
				Outcome:    contract.OutcomeUncertain,
				Contention: mapped.contention,
				Reason:     mapped.reason,
				Detail:     mapped.detail,
			})
		}
		return outReq, err
	}
	recordFailedDeploy := mapped.outcome != contract.OutcomeRefused && mapped.outcome != contract.OutcomeInvalidRequest
	return c.completeOrWAL(ctx, req, mapped.state, mapped.outcome, mapped.reason, mapped.plans, mapped.contention, mapped.detail, viaReconcile, recordFailedDeploy)
}

func (c *Coordinator) verifyPlannedStages(ctx context.Context, req store.Request, resp *driver.Response, state contract.RequestState, insideReconcile bool) (string, error) {
	var (
		plan  store.SavedPlan
		found bool
		err   error
	)
	// Synchronize with SwapStore/Reconcile so completion never reads a
	// pre-replay standby snapshot and falsely marks a valid run uncertain.
	// Only synchronous callers inside Reconcile (after Pass 5) skip the
	// healthy check; asynchronous reattached watchers still enforce it.
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		if !insideReconcile {
			c.mu.Lock()
			if c.needsReconcile || !c.healthy {
				c.mu.Unlock()
				err = errReconcileStale
				return
			}
			c.mu.Unlock()
		}
		plan, found, err = s.GetPlan(ctx, req.TargetKey, req.DeployRef)
	})
	c.walMu.Unlock()
	if err != nil {
		return "", err
	}
	if !found {
		return "planned stage verification failed: saved plan missing", nil
	}
	want := make(map[string]bool, len(plan.Stages))
	required := make(map[string]bool, len(plan.Stages))
	for _, st := range plan.Stages {
		want[st.ID] = false
		required[st.ID] = !st.Optional
	}
	if resp == nil {
		return "planned stage verification failed: missing driver response", nil
	}
	nonPass := make(map[string]contract.Verdict, len(resp.Steps))
	for _, step := range resp.Steps {
		if _, ok := want[step.StageID]; !ok {
			return fmt.Sprintf("driver executed unplanned stage %q", step.StageID), nil
		}
		want[step.StageID] = true
		if step.Verdict != contract.VerdictPass {
			if _, already := nonPass[step.StageID]; !already {
				nonPass[step.StageID] = step.Verdict
			}
		}
	}
	if state == contract.StateSucceeded {
		for id, seen := range want {
			if !seen {
				return fmt.Sprintf("driver succeeded without reporting planned stage %q", id), nil
			}
			if v, failed := nonPass[id]; failed && required[id] {
				return fmt.Sprintf("driver succeeded with non-passing required stage %q (%s)", id, v), nil
			}
		}
	}
	return "", nil
}

func (c *Coordinator) markStartedOrWAL(ctx context.Context, req store.Request, hEpoch, stEpoch uint64) error {
	writeCtx, cancel := c.writeContext(ctx)
	defer cancel()

	var (
		err      error
		walErr   error
		fallback bool
	)
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		c.mu.Lock()
		ok := c.launchAuthorizedLocked(hEpoch, stEpoch)
		c.mu.Unlock()
		if !ok {
			err = errReconcileStale
			return
		}
		_, err = s.MarkStarted(writeCtx, req.ID, c.now())
	})
	if err != nil && !errors.Is(err, errReconcileStale) {
		if errors.Is(err, store.ErrReconcileRequired) {
			c.markUnhealthy()
		} else if isDBFallbackEligible(err) {
			walErr = c.appendWALStartIfNeededLocked(writeCtx, req)
			c.markUnhealthy()
			fallback = true
		}
	}
	c.walMu.Unlock()
	if err == nil {
		return nil
	}
	if fallback {
		c.emit(Event{
			Time:      c.now(),
			Kind:      EventWALFallback,
			RequestID: req.ID,
			State:     contract.StateRunning,
			Err:       errors.Join(err, walErr).Error(),
		})
		return errors.Join(err, walErr)
	}
	return err
}

func (c *Coordinator) markUncertainOrWAL(ctx context.Context, req store.Request, reason string) (store.Request, error) {
	writeCtx, cancel := c.writeContext(ctx)
	defer cancel()
	reason = trimReason(reason)
	now := c.now()
	if req.State == contract.StateUncertain {
		c.emit(Event{
			Time:      now,
			Kind:      EventUncertain,
			RequestID: req.ID,
			State:     req.State,
			Outcome:   req.Outcome,
			Reason:    req.Reason,
			Detail:    reason,
		})
		return req, nil
	}

	var (
		updated  store.Request
		cur      store.Request
		already  bool
		err      error
		walErr   error
		fallback bool
	)
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		updated, err = s.MarkUncertain(writeCtx, req.ID, reason, now)
	})
	if err != nil {
		if errors.Is(err, contract.ErrInvalidTransition) {
			var getErr error
			c.withStore(func(s *store.Store) {
				cur, getErr = s.Get(writeCtx, req.ID)
			})
			if getErr == nil && cur.State == contract.StateUncertain {
				already = true
			}
		}
		if !already {
			if errors.Is(err, store.ErrReconcileRequired) {
				c.markUnhealthy()
			} else if isDBFallbackEligible(err) {
				walErr = c.appendWALUncertainIfNeededLocked(writeCtx, req, reason, now)
				c.markUnhealthy()
				fallback = true
			}
		}
	}
	c.walMu.Unlock()
	if err == nil {
		c.emit(Event{
			Time:      now,
			Kind:      EventUncertain,
			RequestID: updated.ID,
			State:     updated.State,
			Outcome:   updated.Outcome,
			Reason:    reason,
		})
		return updated, nil
	}
	if already {
		c.emit(Event{
			Time:      now,
			Kind:      EventUncertain,
			RequestID: cur.ID,
			State:     cur.State,
			Outcome:   cur.Outcome,
			Reason:    cur.Reason,
			Detail:    reason,
		})
		return cur, nil
	}
	if fallback {
		c.emit(Event{
			Time:      now,
			Kind:      EventWALFallback,
			RequestID: req.ID,
			State:     contract.StateUncertain,
			Outcome:   contract.OutcomeUncertain,
			Reason:    reason,
			Err:       errors.Join(err, walErr).Error(),
		})
		return store.Request{}, errors.Join(err, walErr)
	}
	return store.Request{}, err
}

func (c *Coordinator) completeOrWAL(
	ctx context.Context,
	req store.Request,
	state contract.RequestState,
	outcome contract.Outcome,
	reason string,
	plans []string,
	contention contract.ContentionCode,
	detail string,
	viaReconcile bool,
	recordFailedDeploy bool,
) (store.Request, error) {
	writeCtx, cancel := c.writeContext(ctx)
	defer cancel()
	reason = trimReason(reason)
	canonPlans := canonicalPlans(plans)
	if plansExceedLimit(canonPlans) {
		err := fmt.Errorf("%w: unresolved_plans exceeds %d-byte limit", wal.ErrInvalidEvent, maxPlansJSONBytes)
		c.markUnhealthy()
		return store.Request{}, err
	}
	now := c.now()
	latch := recordFailedDeploy &&
		req.Class == contract.ClassDeploy &&
		req.DeployRef != "" &&
		state == contract.StateFailed &&
		outcome != contract.OutcomeRefused &&
		outcome != contract.OutcomeInvalidRequest

	var (
		done     store.Request
		err      error
		walErr   error
		fallback bool
	)
	c.walMu.Lock()
	c.withStore(func(s *store.Store) {
		done, err = s.Complete(writeCtx, store.CompleteInput{
			RequestID:          req.ID,
			State:              state,
			Outcome:            outcome,
			Reason:             reason,
			UnresolvedPlans:    canonPlans,
			ViaReconcile:       viaReconcile,
			RecordFailedDeploy: latch,
			Now:                now,
		})
	})
	if err != nil {
		if errors.Is(err, store.ErrReconcileRequired) {
			c.markUnhealthy()
		} else if isDBFallbackEligible(err) {
			walErr = c.appendWALTerminalIfNeededLocked(writeCtx, req.ID, state, outcome, reason, canonPlans, latch, req.TargetKey, req.DeployRef, now)
			c.markUnhealthy()
			fallback = true
		}
	}
	c.walMu.Unlock()
	if err == nil {
		kind := EventCompleted
		if outcome == contract.OutcomeRefused {
			kind = EventRefused
		}
		c.emit(Event{
			Time:       now,
			Kind:       kind,
			RequestID:  done.ID,
			State:      done.State,
			Outcome:    done.Outcome,
			Contention: contention,
			Reason:     reason,
			Detail:     detail,
		})
		return done, nil
	}
	if fallback {
		c.emit(Event{
			Time:       now,
			Kind:       EventWALFallback,
			RequestID:  req.ID,
			State:      state,
			Outcome:    outcome,
			Contention: contention,
			Reason:     reason,
			Detail:     detail,
			Err:        errors.Join(err, walErr).Error(),
		})
		return store.Request{}, errors.Join(err, walErr)
	}
	return store.Request{}, err
}

type walRequestSummary struct {
	claimed   bool
	started   bool
	uncertain bool
	terminal  bool
	resources []string
}

func (c *Coordinator) summarizeWAL(id string) walRequestSummary {
	var sum walRequestSummary
	for _, ev := range c.wal.Events() {
		if ev.RequestID != id {
			continue
		}
		switch ev.Kind {
		case wal.EventClaim:
			sum.claimed = true
		case wal.EventReserve:
			sum.resources = append(sum.resources, ev.Resources...)
		case wal.EventStart:
			sum.started = true
		case wal.EventUncertain:
			sum.uncertain = true
			sum.resources = append(sum.resources, ev.Resources...)
		case wal.EventCancelCaller:
			if ev.State == contract.StateCanceled {
				sum.terminal = true
			}
		case wal.EventTerminal, wal.EventOverride:
			sum.terminal = true
		}
	}
	return sum
}

func (c *Coordinator) appendWALStartIfNeededLocked(ctx context.Context, req store.Request) error {
	walCtx, cancel := c.writeContext(ctx)
	defer cancel()
	sum := c.summarizeWAL(req.ID)
	if !sum.claimed || sum.started || sum.uncertain || sum.terminal {
		return nil
	}
	ev := wal.Event{
		Time:      c.now(),
		Kind:      wal.EventStart,
		RequestID: req.ID,
	}
	if req.DeployRef != "" {
		ev.TargetKey = req.TargetKey
		ev.DeployRef = req.DeployRef
	}
	_, err := c.wal.Append(walCtx, ev)
	return err
}

func (c *Coordinator) appendWALUncertainIfNeededLocked(ctx context.Context, req store.Request, reason string, now time.Time) error {
	walCtx, cancel := c.writeContext(ctx)
	defer cancel()
	sum := c.summarizeWAL(req.ID)
	if sum.uncertain || sum.terminal {
		return nil
	}
	var merged []string
	merged = append(merged, sum.resources...)
	merged = append(merged, req.Resources...)
	var res []string
	if len(merged) > 0 {
		if canon, err := contract.CanonicalResources(merged...); err == nil {
			res = canon
		}
	}
	ev := wal.Event{
		Time:      now,
		Kind:      wal.EventUncertain,
		RequestID: req.ID,
		State:     contract.StateUncertain,
		Outcome:   contract.OutcomeUncertain,
		Resources: res,
		Reason:    reason,
	}
	if req.TargetKey != "" && req.DeployRef != "" {
		ev.TargetKey = req.TargetKey
		ev.DeployRef = req.DeployRef
	}
	_, err := c.wal.Append(walCtx, ev)
	return err
}

func (c *Coordinator) appendWALTerminalIfNeededLocked(ctx context.Context, id string, state contract.RequestState, outcome contract.Outcome, reason string, plans []string, latch bool, targetKey, deployRef string, now time.Time) error {
	walCtx, cancel := c.writeContext(ctx)
	defer cancel()
	sum := c.summarizeWAL(id)
	if sum.terminal {
		return nil
	}
	ev := wal.Event{
		Time:            now,
		Kind:            wal.EventTerminal,
		RequestID:       id,
		State:           state,
		Outcome:         outcome,
		Reason:          reason,
		UnresolvedPlans: plans,
	}
	if targetKey != "" && deployRef != "" {
		ev.TargetKey = targetKey
		ev.DeployRef = deployRef
		if latch {
			ev.LatchFailedDeploy = true
		}
	}
	_, err := c.wal.Append(walCtx, ev)
	return err
}

func (c *Coordinator) appendWALOverrideIfNeededLocked(ctx context.Context, id, reason string, out contract.Outcome, now time.Time) error {
	walCtx, cancel := c.writeContext(ctx)
	defer cancel()
	sum := c.summarizeWAL(id)
	if sum.terminal {
		return nil
	}
	_, err := c.wal.Append(walCtx, wal.Event{
		Time:      now,
		Kind:      wal.EventOverride,
		RequestID: id,
		State:     contract.StateFailed,
		Outcome:   out,
		Reason:    reason,
	})
	return err
}

func (c *Coordinator) writeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() != nil {
		return context.WithTimeout(context.WithoutCancel(ctx), walFallbackTimeout)
	}
	return ctx, func() {}
}

func isDBFallbackEligible(err error) bool {
	return err != nil &&
		!errors.Is(err, contract.ErrInvalidTransition) &&
		!errors.Is(err, store.ErrInvalidRequest) &&
		!errors.Is(err, store.ErrNotFound) &&
		!errors.Is(err, store.ErrWALRequired) &&
		!errors.Is(err, store.ErrReconcileRequired) &&
		!errors.Is(err, wal.ErrInvalidEvent)
}

func isPreLaunchStartError(err error) bool {
	return errors.Is(err, scope.ErrInvalidConfig) ||
		errors.Is(err, scope.ErrInvalidRequestID) ||
		errors.Is(err, scope.ErrBackendUnavailable) ||
		errors.Is(err, driver.ErrInvalidProtocol) ||
		errors.Is(err, driver.ErrInvalidVerb) ||
		errors.Is(err, driver.ErrInvalidRequest) ||
		errors.Is(err, driver.ErrInvalidStage) ||
		errors.Is(err, driver.ErrStageCycle) ||
		errors.Is(err, driver.ErrMessageTooLarge)
}

func isValidationError(err error) bool {
	return isPreLaunchStartError(err) ||
		errors.Is(err, store.ErrInvalidRequest) ||
		errors.Is(err, contract.ErrInvalidState) ||
		errors.Is(err, contract.ErrInvalidClass) ||
		errors.Is(err, contract.ErrInvalidResource) ||
		errors.Is(err, contract.ErrEmptyResources)
}

func canonicalPlans(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, p := range in {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Clip(slices.Compact(out))
}

func plansExceedLimit(plans []string) bool {
	if len(plans) == 0 {
		return false
	}
	b, err := jsonv2.Marshal(plans, jsonv2.Deterministic(true))
	return err != nil || len(b) > maxPlansJSONBytes
}

func contentionDetail(ct *store.Contention) string {
	return fmt.Sprintf("resources=%s holders=%s",
		strings.Join(ct.ConflictingResources, ","),
		strings.Join(ct.HolderRequestIDs, ","),
	)
}

func trimReason(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxReasonBytes {
		return s
	}
	cut := maxReasonBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.TrimSpace(s[:cut])
}

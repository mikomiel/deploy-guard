package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/forge"
	"github.com/mikomiel/deploy-guard/internal/policy"
	"github.com/mikomiel/deploy-guard/internal/secrets"
	"github.com/mikomiel/deploy-guard/internal/store"
)

const (
	maxRetryAttempts    = 100
	settleCommitPageLen = 50
	maxSettlePages      = 20
)

// DecisionKind classifies one trigger or pre-run admission decision.
type DecisionKind string

const (
	DecisionEnqueue DecisionKind = "enqueue"
	DecisionSkip    DecisionKind = "skip"
	DecisionDefer   DecisionKind = "defer"
	DecisionRefuse  DecisionKind = "refuse"
)

// DecisionRecord captures the outcome of evaluating one target trigger cycle.
type DecisionRecord struct {
	Time     time.Time         `json:"time"`
	Target   string            `json:"target"`
	Ref      string            `json:"ref,omitzero"`
	Pins     map[string]string `json:"pins,omitzero"`
	Decision DecisionKind      `json:"decision"`
	Reason   string            `json:"reason"`
}

// Enqueuer accepts deduplicated trigger requests.
type Enqueuer interface {
	Enqueue(ctx context.Context, in store.EnqueueInput) (store.EnqueueResult, error)
}

// TriggerStateStore provides read-only state queries used by TriggerRunner for
// settle caps, hold checks, and retry-safe deduplication.
type TriggerStateStore interface {
	GetByCallerKey(ctx context.Context, callerID, idempotencyKey string) (store.Request, bool, error)
	IsFailedDeployHeld(ctx context.Context, targetKey, ref string) (bool, error)
	LastSucceededRef(ctx context.Context, targetKey string) (string, error)
}

// TriggerPlanStore persists canonical evaluated plans so execution uses the
// exact pins, stages, and resource union that were planned.
type TriggerPlanStore interface {
	SavePlan(ctx context.Context, p store.SavedPlan) error
}

// TriggerConfig configures TriggerRunner.
type TriggerConfig struct {
	Targets       []config.TargetConfig
	Enqueuer      Enqueuer
	StateStore    TriggerStateStore
	PlanStore     TriggerPlanStore
	PlanDriverFor func(target string) (driver.Driver, error)
	ForgeFactory  func(config.ForgeConfig) (forge.Client, error)
	OnDecision    func(DecisionRecord)
	Logger        *slog.Logger
	Now           func() time.Time
}

// TriggerRunner polls forge_poll and periodic_plan targets and enqueues work
// deterministically without stopping the daemon on transient target errors.
type TriggerRunner struct {
	targets         []config.TargetConfig
	enqueuer        Enqueuer
	stateStore      TriggerStateStore
	planStore       TriggerPlanStore
	planDriver      func(string) (driver.Driver, error)
	forgeFactory    func(config.ForgeConfig) (forge.Client, error)
	onDecision      func(DecisionRecord)
	logger          *slog.Logger
	nowFn           func() time.Time
	mu              sync.Mutex
	forgeClients    map[string]forge.Client
	firstUndeployed map[string]time.Time
}

// NewTriggerRunner constructs a TriggerRunner for targets declaring a trigger.
func NewTriggerRunner(cfg TriggerConfig) (*TriggerRunner, error) {
	if cfg.Enqueuer == nil {
		return nil, fmt.Errorf("%w: trigger enqueuer is required", ErrInvalidConfig)
	}
	ff := cfg.ForgeFactory
	if ff == nil {
		ff = defaultForgeClient
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	var active []config.TargetConfig
	for _, t := range cfg.Targets {
		if t.Trigger == nil {
			continue
		}
		if t.Trigger.Kind == config.TriggerKindPeriodicPlan && cfg.PlanDriverFor == nil {
			return nil, fmt.Errorf("%w: plan driver factory required for %q", ErrInvalidConfig, t.Name)
		}
		cp := t
		cp.DriverArgs = slices.Clone(t.DriverArgs)
		cp.AllowedEnv = slices.Clone(t.AllowedEnv)
		cp.Resources = slices.Clone(t.Resources)
		active = append(active, cp)
	}
	stateStore := cfg.StateStore
	if stateStore == nil {
		if ss, ok := cfg.Enqueuer.(TriggerStateStore); ok {
			stateStore = ss
		}
	}
	planStore := cfg.PlanStore
	if planStore == nil {
		if ps, ok := cfg.Enqueuer.(TriggerPlanStore); ok {
			planStore = ps
		}
	}
	return &TriggerRunner{
		targets:         active,
		enqueuer:        cfg.Enqueuer,
		stateStore:      stateStore,
		planStore:       planStore,
		planDriver:      cfg.PlanDriverFor,
		forgeFactory:    ff,
		onDecision:      cfg.OnDecision,
		logger:          logger,
		nowFn:           nowFn,
		forgeClients:    make(map[string]forge.Client),
		firstUndeployed: make(map[string]time.Time),
	}, nil
}

func defaultForgeClient(fcfg config.ForgeConfig) (forge.Client, error) {
	cfg := forge.Config{
		BaseURL: fcfg.BaseURL,
		Owner:   fcfg.Owner,
		Repo:    fcfg.Repo,
	}
	if fcfg.TokenFile != "" {
		ts, err := secrets.NewFileTokenSource(fcfg.TokenFile)
		if err != nil {
			return nil, err
		}
		cfg.TokenFunc = ts.Token
	}
	if fcfg.Provider == config.ForgeProviderGitHub {
		return forge.NewGitHubClient(cfg)
	}
	return forge.NewForgejoClient(cfg)
}

func (tr *TriggerRunner) record(rec DecisionRecord) {
	if rec.Time.IsZero() {
		rec.Time = tr.nowFn().UTC()
	}
	rec.Pins = maps.Clone(rec.Pins)
	if tr.onDecision != nil {
		tr.onDecision(rec)
	}
}

func (tr *TriggerRunner) forgeFor(target config.TargetConfig) (forge.Client, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if c, ok := tr.forgeClients[target.Name]; ok {
		return c, nil
	}
	c, err := tr.forgeFactory(*target.Trigger.Forge)
	if err != nil {
		return nil, err
	}
	tr.forgeClients[target.Name] = c
	return c, nil
}

// Run polls each triggered target on its configured interval until ctx is canceled.
func (tr *TriggerRunner) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, target := range tr.targets {
		interval, err := time.ParseDuration(target.Trigger.Interval)
		if err != nil || interval <= 0 {
			return fmt.Errorf("%w: invalid interval for %q", ErrInvalidConfig, target.Name)
		}
		t := target
		wg.Go(func() {
			tr.pollLogged(ctx, t)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					tr.pollLogged(ctx, t)
				}
			}
		})
	}
	<-ctx.Done()
	wg.Wait()
	return nil
}

func (tr *TriggerRunner) pollLogged(ctx context.Context, target config.TargetConfig) {
	if ctx.Err() != nil {
		return
	}
	if _, err := tr.PollOnce(ctx, target); err != nil && ctx.Err() == nil {
		tr.logger.Warn("trigger_poll_failed", "target", target.Name, "kind", target.Trigger.Kind, "error", err.Error())
	}
}

// PollOnce executes one deterministic trigger evaluation for target.
func (tr *TriggerRunner) PollOnce(ctx context.Context, target config.TargetConfig) (DecisionRecord, error) {
	if target.Trigger == nil {
		return DecisionRecord{}, fmt.Errorf("%w: target %q has no trigger", ErrInvalidConfig, target.Name)
	}
	switch target.Trigger.Kind {
	case config.TriggerKindForgePoll:
		return tr.pollForge(ctx, target)
	case config.TriggerKindPeriodicPlan:
		return tr.pollPeriodicPlan(ctx, target)
	default:
		return DecisionRecord{}, fmt.Errorf("%w: unsupported trigger kind %q", ErrInvalidConfig, target.Trigger.Kind)
	}
}

func verifyRequiredChecks(required []string, summary forge.CheckSummary) (DecisionKind, string, bool) {
	if len(required) == 0 {
		return "", "", true
	}
	byName := make(map[string]forge.CheckContext, len(summary.Checks))
	for _, c := range summary.Checks {
		byName[c.Name] = c
	}
	for _, reqName := range required {
		c, ok := byName[reqName]
		if !ok {
			return DecisionDefer, fmt.Sprintf("required check %q missing", reqName), false
		}
		if c.Running {
			return DecisionDefer, fmt.Sprintf("required check %q still running", reqName), false
		}
		if c.Verdict != contract.VerdictPass {
			kind := DecisionDefer
			if c.Verdict == contract.VerdictFail {
				kind = DecisionRefuse
			}
			return kind, fmt.Sprintf("required check %q verdict is %s", reqName, c.Verdict), false
		}
	}
	return "", "", true
}

func (tr *TriggerRunner) pollForge(ctx context.Context, target config.TargetConfig) (DecisionRecord, error) {
	now := tr.nowFn().UTC()
	fc, err := tr.forgeFor(target)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Decision: DecisionDefer, Reason: "forge client init failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	fcfg := *target.Trigger.Forge
	head, err := fc.BranchHead(ctx, fcfg.Branch)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Decision: DecisionDefer, Reason: "branch head unavailable: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	pins := map[string]string{"branch": fcfg.Branch, "ref": head.SHA}
	summary, err := fc.CheckVerdict(ctx, head.SHA)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "check verdict unavailable: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if summary.Running {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "checks still running"}
		tr.record(rec)
		return rec, nil
	}
	if summary.Verdict != contract.VerdictPass {
		kind := DecisionDefer
		if summary.Verdict == contract.VerdictFail {
			kind = DecisionRefuse
		}
		rec := DecisionRecord{
			Time: now, Target: target.Name, Ref: head.SHA, Pins: pins,
			Decision: kind, Reason: fmt.Sprintf("check verdict is %s", summary.Verdict),
		}
		tr.record(rec)
		return rec, nil
	}
	if kind, reason, ok := verifyRequiredChecks(head.RequiredChecks, summary); !ok {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: kind, Reason: reason}
		tr.record(rec)
		return rec, nil
	}

	var (
		repos        []policy.RepoChange
		hasBoundary  bool
		lastDeployed string
		epochBefore  uint64
	)
	if ep, ok := tr.enqueuer.(interface{ StoreEpoch() uint64 }); ok {
		epochBefore = ep.StoreEpoch()
	}
	if fcfg.SettleSeconds > 0 {
		hasBoundary = true
		if tr.stateStore != nil {
			lastDeployed, err = tr.stateStore.LastSucceededRef(ctx, target.Name)
			if err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "last deployed ref unavailable: " + err.Error()}
				tr.record(rec)
				return rec, err
			}
		}
		if lastDeployed == head.SHA {
			tr.mu.Lock()
			delete(tr.firstUndeployed, target.Name)
			tr.mu.Unlock()
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionSkip, Reason: "already deployed"}
			tr.record(rec)
			return rec, nil
		}
		newest, oldest, truncated, err := walkSettleSpan(ctx, fc, head.SHA, lastDeployed, fcfg.MaxDelaySeconds > 0)
		if err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: err.Error()}
			tr.record(rec)
			return rec, err
		}
		tr.mu.Lock()
		if truncated {
			// Retain earliest observed timestamp when history exceeds the walk cap
			// so continuous merges cannot move the cap forward, and set newest = now
			// so ordinary settle readiness cannot fire while parents remain unfetched.
			if prev, ok := tr.firstUndeployed[target.Name]; ok && prev.Before(oldest) {
				oldest = prev
			} else {
				tr.firstUndeployed[target.Name] = oldest
			}
			newest = now
		} else {
			delete(tr.firstUndeployed, target.Name)
		}
		tr.mu.Unlock()
		repos = []policy.RepoChange{{
			Name:            fcfg.Owner + "/" + fcfg.Repo,
			LastDeployedSHA: lastDeployed,
			HeadSHA:         head.SHA,
			OldestCommitAt:  oldest,
			NewestCommitAt:  newest,
		}}
	}

	adm, err := policy.EvaluateAdmission(policy.AdmissionInput{
		Role:   policy.RoleAgent,
		Settle: policy.SettlePolicy{SettleSeconds: fcfg.SettleSeconds, MaxDelaySeconds: fcfg.MaxDelaySeconds},
		Repos:  repos,
		Window: policy.WindowPolicy{Mode: policy.WindowModeAlwaysOpen},
		Target: policy.AncestorInput{
			Head: policy.CommitCheck{SHA: head.SHA, Verdict: summary.Verdict, Running: summary.Running},
			Now:  now,
		},
		Now: now,
	})
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionRefuse, Reason: "admission error: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if adm.Defer {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: adm.Reason}
		tr.record(rec)
		return rec, nil
	}
	if adm.Refuse || !adm.Admitted || adm.SelectedSHA == "" {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionRefuse, Reason: adm.Reason}
		tr.record(rec)
		return rec, nil
	}

	pins["ref"] = adm.SelectedSHA
	return tr.enqueueWithRetryCheck(ctx, now, target, "trigger:forge:"+target.Name, "forge:"+target.Name+":"+adm.SelectedSHA, "deploy:"+target.Name+":"+adm.SelectedSHA, adm.SelectedSHA, target.Resources, pins, hasBoundary, lastDeployed, epochBefore)
}

func (tr *TriggerRunner) pollPeriodicPlan(ctx context.Context, target config.TargetConfig) (DecisionRecord, error) {
	now := tr.nowFn().UTC()
	d, err := tr.planDriver(target.Name)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Decision: DecisionDefer, Reason: "plan driver init failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	resp, err := d.Plan(ctx, driver.Request{
		Protocol:  driver.ProtocolVersion,
		Verb:      driver.VerbPlan,
		RequestID: "plan-" + target.Name,
		Operation: "deploy",
		Target:    target.Name,
		Resources: slices.Clone(target.Resources),
	})
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Decision: DecisionDefer, Reason: "plan failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if resp.Outcome != contract.OutcomeOK || resp.Stages == nil {
		reason := fmt.Sprintf("plan outcome %q without explicit stages", resp.Outcome)
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: reason}
		tr.record(rec)
		return rec, fmt.Errorf("%s", reason)
	}
	if len(resp.UnresolvedPlans) > 0 {
		reason := fmt.Sprintf("plan reported unresolved entries (%d)", len(resp.UnresolvedPlans))
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: reason}
		tr.record(rec)
		return rec, fmt.Errorf("%s", reason)
	}
	// Only outcome: ok with explicit stages: [] means no work.
	if len(resp.Stages) == 0 {
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionSkip, Reason: "plan returned empty stages"}
		tr.record(rec)
		return rec, nil
	}

	extraRes := append(slices.Clone(target.Resources), resp.Resources...)
	planResources, err := driver.PlanResources(resp.Stages, extraRes...)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: "plan resources invalid: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if _, reserved := resp.Pins["plan_digest"]; reserved {
		err := fmt.Errorf("plan pin key %q is reserved", "plan_digest")
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: err.Error()}
		tr.record(rec)
		return rec, err
	}
	cp, err := store.CanonicalPlan(resp.Pins, resp.Stages, planResources)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: "plan canonicalization failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	digest := cp.Digest
	if tr.planStore != nil {
		if err := tr.planStore.SavePlan(ctx, store.SavedPlan{
			TargetKey:  target.Name,
			Ref:        digest,
			Pins:       cp.Pins,
			Stages:     cp.Stages,
			Resources:  cp.Resources,
			RecordedAt: now,
		}); err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: digest, Pins: cp.Pins, Decision: DecisionDefer, Reason: "save plan failed: " + err.Error()}
			tr.record(rec)
			return rec, err
		}
	}
	return tr.enqueueWithRetryCheck(ctx, now, target, "trigger:plan:"+target.Name, "plan:"+target.Name+":"+digest, "plan:"+target.Name+":"+digest, digest, cp.Resources, cp.Pins, false, "", 0)
}

func (tr *TriggerRunner) enqueueWithRetryCheck(
	ctx context.Context,
	now time.Time,
	target config.TargetConfig,
	callerID, baseKey, joinKey, ref string,
	resources []string,
	pins map[string]string,
	checkBoundary bool,
	expectedBoundary string,
	expectedEpoch uint64,
) (DecisionRecord, error) {
	idemKey := baseKey
	canonResources, err := contract.CanonicalResources(resources...)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "invalid resources: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if tr.stateStore != nil {
		held, err := tr.stateStore.IsFailedDeployHeld(ctx, target.Name, ref)
		if err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "hold check failed: " + err.Error()}
			tr.record(rec)
			return rec, err
		}
		if held {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: "deploy ref held"}
			tr.record(rec)
			return rec, nil
		}

		exhausted := true
		for range maxRetryAttempts {
			existing, found, err := tr.stateStore.GetByCallerKey(ctx, callerID, idemKey)
			if err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "dedup lookup failed: " + err.Error()}
				tr.record(rec)
				return rec, err
			}
			if !found {
				exhausted = false
				break
			}
			if existing.TargetKey != target.Name || existing.DeployRef != ref || !slices.Equal(existing.Resources, canonResources) {
				err := fmt.Errorf("%w: trigger payload changed for %s (%s)", store.ErrIdempotencyConflict, target.Name, ref)
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: err.Error()}
				tr.record(rec)
				return rec, err
			}
			switch existing.State {
			case contract.StateWaitingApproval, contract.StateQueued, contract.StateRunning, contract.StateUncertain:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already active: " + existing.ID}
				tr.record(rec)
				return rec, nil
			case contract.StateSucceeded:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already succeeded: " + existing.ID}
				tr.record(rec)
				return rec, nil
			case contract.StateFailed:
				if existing.Outcome == contract.OutcomeInvalidRequest || existing.Outcome == contract.OutcomeRefused {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: "previous request refused/invalid: " + existing.ID}
					tr.record(rec)
					return rec, nil
				}
				idemKey = baseKey + ":after:" + existing.ID
			case contract.StatePartial, contract.StateCanceled:
				idemKey = baseKey + ":after:" + existing.ID
			default:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "existing request state: " + string(existing.State)}
				tr.record(rec)
				return rec, nil
			}
		}
		if exhausted {
			err := fmt.Errorf("retry limit exhausted after %d attempts for %s (%s)", maxRetryAttempts, target.Name, ref)
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: err.Error()}
			tr.record(rec)
			return rec, err
		}
	}

	enqIn := store.EnqueueInput{
		CallerID:       callerID,
		IdempotencyKey: idemKey,
		Operation:      "deploy",
		TargetKey:      target.Name,
		JoinKey:        joinKey,
		DeployRef:      ref,
		Class:          contract.ClassDeploy,
		Resources:      slices.Clone(resources),
		Now:            now,
	}
	var res store.EnqueueResult
	if checkBoundary {
		if atomicEnq, ok := tr.enqueuer.(interface {
			EnqueueWithBoundary(context.Context, store.EnqueueInput, string, uint64) (store.EnqueueResult, error)
		}); ok {
			res, err = atomicEnq.EnqueueWithBoundary(ctx, enqIn, expectedBoundary, expectedEpoch)
			if errors.Is(err, ErrBoundaryChanged) {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "settle boundary changed during admission; retrying"}
				tr.record(rec)
				return rec, nil
			}
		} else {
			if ep, ok := tr.enqueuer.(interface{ StoreEpoch() uint64 }); ok && ep.StoreEpoch() != expectedEpoch {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "store epoch changed during admission; retrying"}
				tr.record(rec)
				return rec, nil
			}
			if tr.stateStore != nil {
				curBoundary, bErr := tr.stateStore.LastSucceededRef(ctx, target.Name)
				if bErr != nil {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "boundary recheck failed: " + bErr.Error()}
					tr.record(rec)
					return rec, bErr
				}
				if curBoundary != expectedBoundary {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "settle boundary changed during admission; retrying"}
					tr.record(rec)
					return rec, nil
				}
			}
			res, err = tr.enqueuer.Enqueue(ctx, enqIn)
		}
	} else {
		res, err = tr.enqueuer.Enqueue(ctx, enqIn)
	}
	if err != nil {
		// Never swallow ErrIdempotencyConflict as a successful skip.
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "enqueue failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if res.Reused || res.Joined {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already enqueued: " + res.Request.ID}
		tr.record(rec)
		return rec, nil
	}
	rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionEnqueue, Reason: "enqueued request " + res.Request.ID}
	tr.record(rec)
	return rec, nil
}

func walkSettleSpan(ctx context.Context, fc forge.Client, headSHA, lastDeployed string, allowCappedBootstrap bool) (newest, oldest time.Time, truncated bool, err error) {
	bySHA := make(map[string]forge.CommitInfo)
	pagesUsed := 0
	fetch := func(start string) error {
		if pagesUsed >= maxSettlePages {
			return errSettleLimit
		}
		pagesUsed++
		commits, cerr := fc.Commits(ctx, start, settleCommitPageLen)
		if cerr != nil {
			return fmt.Errorf("commits unavailable: %w", cerr)
		}
		for _, c := range commits {
			if _, ok := bySHA[c.SHA]; !ok {
				bySHA[c.SHA] = c
			}
		}
		return nil
	}

	if err := fetch(headSHA); err != nil {
		return time.Time{}, time.Time{}, false, err
	}
	if _, ok := bySHA[headSHA]; !ok {
		return time.Time{}, time.Time{}, false, fmt.Errorf("settle commit timestamp unavailable for %s", headSHA)
	}

	queue := []string{headSHA}
	queued := map[string]bool{headSHA: true}
	cand := make(map[string]forge.CommitInfo)
	foundBoundary := lastDeployed == ""
	limitHit := false

	for len(queue) > 0 {
		sha := queue[0]
		queue = queue[1:]
		if lastDeployed != "" && sha == lastDeployed {
			foundBoundary = true
			continue
		}
		c, ok := bySHA[sha]
		if !ok {
			if limitHit {
				continue
			}
			if ferr := fetch(sha); ferr != nil {
				if errors.Is(ferr, errSettleLimit) && lastDeployed == "" && allowCappedBootstrap && len(cand) > 0 {
					limitHit = true
					continue
				}
				return time.Time{}, time.Time{}, false, fmt.Errorf("settle boundary incomplete for %s (last deployed %q not reached): %w", headSHA, lastDeployed, ferr)
			}
			c, ok = bySHA[sha]
			if !ok {
				return time.Time{}, time.Time{}, false, fmt.Errorf("settle boundary incomplete: commit %s unavailable", sha)
			}
		}
		cand[sha] = c
		for _, parent := range c.ParentSHAs {
			if parent == "" || queued[parent] {
				continue
			}
			if lastDeployed != "" && parent == lastDeployed {
				foundBoundary = true
				continue
			}
			queued[parent] = true
			queue = append(queue, parent)
		}
	}
	if !limitHit && !foundBoundary {
		return time.Time{}, time.Time{}, false, fmt.Errorf("settle boundary incomplete for %s (last deployed %q not reached)", headSHA, lastDeployed)
	}

	// Exclude Ancestors(lastDeployed) so shared ancestors reached via a side
	// branch cannot distort oldest (premature max_delay cap) or newest.
	// Only run the deployed walk while candidate boundary nodes (nodes in cand
	// with no path strictly through cand to lastDeployed) remain unresolved, so
	// linear repos with deep history below lastDeployed never walk to root.
	deployed := make(map[string]bool)
	if lastDeployed != "" && !limitHit {
		reachesL := make(map[string]bool, len(cand))
		// Mark nodes in cand that have at least one parent == lastDeployed, or
		// whose parents all stay inside cand reaching lastDeployed.
		// A node needs deployed-ancestry proof only if it is a candidate leaf
		// (a node in cand with a missing/root parent other than lastDeployed).
		unresolved := make(map[string]bool)
		for sha, c := range cand {
			if len(c.ParentSHAs) == 0 {
				unresolved[sha] = true
				continue
			}
			for _, p := range c.ParentSHAs {
				if p == "" || p == lastDeployed {
					continue
				}
				if _, inCand := cand[p]; !inCand {
					unresolved[sha] = true
					break
				}
			}
		}
		// Any cand node with no direct edge outside cand (aside from L) could
		// still be an ancestor of L if a side-branch exited through a child of L
		// or merged past L; if cand has no non-L parent leaves and no node in
		// cand has a path to a root bypassing L, no ancestor of L can be in cand.
		_ = reachesL
		if len(unresolved) > 0 {
			depQ := []string{lastDeployed}
			deployed[lastDeployed] = true
			for len(depQ) > 0 && len(unresolved) > 0 {
				sha := depQ[0]
				depQ = depQ[1:]
				c, ok := bySHA[sha]
				if !ok {
					if ferr := fetch(sha); ferr != nil {
						return time.Time{}, time.Time{}, false, fmt.Errorf("deployed ancestry incomplete for %s: %w", lastDeployed, ferr)
					}
					c, ok = bySHA[sha]
					if !ok {
						return time.Time{}, time.Time{}, false, fmt.Errorf("deployed ancestry incomplete: commit %s unavailable", sha)
					}
				}
				for _, parent := range c.ParentSHAs {
					if parent == "" || deployed[parent] {
						continue
					}
					deployed[parent] = true
					delete(unresolved, parent)
					depQ = append(depQ, parent)
				}
			}
			// If depQ exhausted normally, any node still in unresolved is a
			// genuinely undeployed orphan root (e.g. an unrelated merged history),
			// so only fetch/limit failures above fail closed.
		}
	}

	for sha, c := range cand {
		if deployed[sha] {
			continue
		}
		if c.CommittedAt.IsZero() {
			return time.Time{}, time.Time{}, false, fmt.Errorf("undeployed commit timestamp missing for %s", c.SHA)
		}
		ts := c.CommittedAt.UTC()
		if newest.IsZero() {
			newest = ts
			oldest = ts
		} else {
			if ts.After(newest) {
				newest = ts
			}
			if ts.Before(oldest) {
				oldest = ts
			}
		}
	}
	if newest.IsZero() {
		return time.Time{}, time.Time{}, false, fmt.Errorf("settle commit timestamp unavailable for %s", headSHA)
	}
	if limitHit {
		return newest, oldest, true, nil
	}
	return newest, oldest, false, nil
}

var errSettleLimit = errors.New("settle walk page limit reached")

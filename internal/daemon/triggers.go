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
	maxRetryAttempts = 100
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
	Mode     string            `json:"mode,omitzero"`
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

// TriggerDecisionStore persists readable trigger and shadow decision records.
type TriggerDecisionStore interface {
	RecordDecision(ctx context.Context, rec store.DecisionRecord) error
}

// TriggerConfig configures TriggerRunner.
type TriggerConfig struct {
	Targets       []config.TargetConfig
	Enqueuer      Enqueuer
	StateStore    TriggerStateStore
	PlanStore     TriggerPlanStore
	DecisionStore TriggerDecisionStore
	PlanDriverFor func(target string) (driver.Driver, error)
	ForgeFactory  func(config.ForgeConfig) (forge.Client, error)
	OnDecision    func(DecisionRecord)
	Logger        *slog.Logger
	Now           func() time.Time
}

// TriggerRunner polls forge_poll and periodic_plan targets and enqueues work
// deterministically without stopping the daemon on transient target errors.
type settleOriginStore interface {
	GetSettleOrigin(ctx context.Context, targetKey string) (store.SettleOrigin, bool, error)
	SaveSettleOrigin(ctx context.Context, o store.SettleOrigin) error
	ClearSettleOrigin(ctx context.Context, targetKey string) error
}

type settleOriginPruner interface {
	PruneSettleOrigins(ctx context.Context, activeTargets []string) error
}

type compareStatusReader interface {
	CompareStatus(ctx context.Context, base, head string) (string, error)
}

type TriggerRunner struct {
	targets       []config.TargetConfig
	enqueuer      Enqueuer
	stateStore    TriggerStateStore
	planStore     TriggerPlanStore
	decisionStore TriggerDecisionStore
	planDriver    func(string) (driver.Driver, error)
	forgeFactory  func(config.ForgeConfig) (forge.Client, error)
	onDecision    func(DecisionRecord)
	logger        *slog.Logger
	nowFn         func() time.Time
	mu            sync.Mutex
	forgeClients  map[string]forge.Client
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
		if cfg.PlanDriverFor == nil {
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
	decisionStore := cfg.DecisionStore
	if decisionStore == nil {
		if ds, ok := stateStore.(TriggerDecisionStore); ok {
			decisionStore = ds
		} else if ds, ok := cfg.Enqueuer.(TriggerDecisionStore); ok {
			decisionStore = ds
		}
	}
	return &TriggerRunner{
		targets:       active,
		enqueuer:      cfg.Enqueuer,
		stateStore:    stateStore,
		planStore:     planStore,
		decisionStore: decisionStore,
		planDriver:    cfg.PlanDriverFor,
		forgeFactory:  ff,
		onDecision:    cfg.OnDecision,
		logger:        logger,
		nowFn:         nowFn,
		forgeClients:  make(map[string]forge.Client),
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

func (tr *TriggerRunner) record(rec DecisionRecord) error {
	if rec.Time.IsZero() {
		rec.Time = tr.nowFn().UTC()
	}
	rec.Pins = maps.Clone(rec.Pins)
	var persistErr error
	if tr.decisionStore != nil && rec.Mode != "" {
		pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		persistErr = tr.decisionStore.RecordDecision(pctx, store.DecisionRecord{
			Time:     rec.Time,
			Target:   rec.Target,
			Mode:     rec.Mode,
			Ref:      rec.Ref,
			Pins:     rec.Pins,
			Decision: string(rec.Decision),
			Reason:   rec.Reason,
		})
		cancel()
		if persistErr != nil {
			tr.logger.Error("decision_record_persist_failed", "target", rec.Target, "mode", rec.Mode, "error", persistErr.Error())
		}
	}
	if tr.onDecision != nil {
		tr.onDecision(rec)
	}
	return persistErr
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

func (tr *TriggerRunner) recordFor(target config.TargetConfig, rec *DecisionRecord) error {
	if rec.Mode == "" {
		rec.Mode = target.EffectiveMode()
	}
	return tr.record(*rec)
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
		rErr := tr.recordFor(target, &rec)

		return rec, errors.Join(err, rErr)
	}
	fcfg := *target.Trigger.Forge
	head, err := fc.BranchHead(ctx, fcfg.Branch)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Decision: DecisionDefer, Reason: "branch head unavailable: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return rec, errors.Join(err, rErr)
	}
	pins := map[string]string{"branch": fcfg.Branch, "ref": head.SHA}
	summary, err := fc.CheckVerdict(ctx, head.SHA)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "check verdict unavailable: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return rec, errors.Join(err, rErr)
	}
	if summary.Running {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "checks still running"}
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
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
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
	}
	if kind, reason, ok := verifyRequiredChecks(head.RequiredChecks, summary); !ok {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: kind, Reason: reason}
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
	}

	var (
		repos           []policy.RepoChange
		hasBoundary     bool
		lastDeployed    string
		rawLastDeployed string
		epochBefore     uint64
	)
	if ep, ok := tr.enqueuer.(interface{ StoreEpoch() uint64 }); ok {
		epochBefore = ep.StoreEpoch()
	}
	if fcfg.SettleSeconds > 0 {
		hasBoundary = true
		if err := tr.pruneSettleOrigins(ctx); err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "prune settle origins failed: " + err.Error()}
			rErr := tr.recordFor(target, &rec)

			return rec, errors.Join(err, rErr)
		}
		if tr.stateStore != nil {
			rawLastDeployed, err = tr.stateStore.LastSucceededRef(ctx, target.Name)
			if err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "last deployed ref unavailable: " + err.Error()}
				rErr := tr.recordFor(target, &rec)

				return rec, errors.Join(err, rErr)
			}
			lastDeployed = rawLastDeployed
		}
		if lastDeployed != "" && !isGitSHA(lastDeployed) {
			// Ignore non-Git deploy refs (such as a 64-hex periodic_plan digest
			// from before a target switched to forge_poll) so CompareCommits
			// never wedges permanently on an incompatible namespace.
			lastDeployed = ""
		}
		if lastDeployed == head.SHA {
			if err := tr.clearSettleOrigin(ctx, target.Name); err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "clear settle origin failed: " + err.Error()}
				rErr := tr.recordFor(target, &rec)

				return rec, errors.Join(err, rErr)
			}
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionSkip, Reason: "already deployed"}
			rErr := tr.recordFor(target, &rec)

			return rec, rErr
		}
		if lastDeployed != "" {
			empty, err := checkUndeployedSpan(ctx, fc, lastDeployed, head.SHA)
			if err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: err.Error()}
				rErr := tr.recordFor(target, &rec)

				return rec, errors.Join(err, rErr)
			}
			if empty {
				if err := tr.clearSettleOrigin(ctx, target.Name); err != nil {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "clear settle origin failed: " + err.Error()}
					rErr := tr.recordFor(target, &rec)

					return rec, errors.Join(err, rErr)
				}
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionSkip, Reason: "no undeployed commits"}
				rErr := tr.recordFor(target, &rec)

				return rec, rErr
			}
		}
		originKey := fcfg.Owner + "/" + fcfg.Repo + "#" + fcfg.Branch + "@" + lastDeployed
		oldest, newest, err := tr.resolveSettleOrigin(ctx, fc, target.Name, originKey, head.SHA, now)
		if err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: err.Error()}
			rErr := tr.recordFor(target, &rec)

			return rec, errors.Join(err, rErr)
		}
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
		rErr := tr.recordFor(target, &rec)

		return rec, errors.Join(err, rErr)
	}
	if adm.Defer {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: adm.Reason}
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
	}
	if adm.Refuse || !adm.Admitted || adm.SelectedSHA == "" {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionRefuse, Reason: adm.Reason}
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
	}

	pins["ref"] = adm.SelectedSHA
	mode := target.EffectiveMode()
	forgeCallers := []string{"trigger:forge-plan:" + target.Name, "trigger:forge:" + target.Name}
	baseKey := "forge:" + target.Name + ":" + adm.SelectedSHA
	// Run read-only hold/dedup/retry eligibility checks before planning in BOTH
	// shadow and execute modes so held/exhausted refs never persist EventSavePlan
	// and shadow mode reports the exact same skip/refuse/defer decision as execute.
	if _, blocked, eRec, eErr := tr.checkEnqueueEligibility(ctx, now, target, forgeCallers, baseKey, adm.SelectedSHA, target.Resources, pins, true); blocked {
		return eRec, eErr
	}
	cp, skip, pRec, pErr := tr.runPlan(ctx, now, target, adm.SelectedSHA, pins)
	if pErr != nil || skip {
		return pRec, pErr
	}
	if _, blocked, eRec, eErr := tr.checkEnqueueEligibility(ctx, now, target, []string{"trigger:forge-plan:" + target.Name}, baseKey, adm.SelectedSHA, cp.Resources, cp.Pins, false); blocked {
		return eRec, eErr
	}
	if mode == config.TargetModeShadow {
		if hasBoundary {
			if ep, ok := tr.enqueuer.(interface{ StoreEpoch() uint64 }); ok && ep.StoreEpoch() != epochBefore {
				rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: adm.SelectedSHA, Pins: cp.Pins, Decision: DecisionDefer, Reason: "store epoch changed during admission; retrying"}
				rErr := tr.recordFor(target, &rec)
				return rec, rErr
			}
			if tr.stateStore != nil {
				curBoundary, bErr := tr.stateStore.LastSucceededRef(ctx, target.Name)
				if bErr != nil {
					rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: adm.SelectedSHA, Pins: cp.Pins, Decision: DecisionDefer, Reason: "boundary recheck failed: " + bErr.Error()}
					rErr := tr.recordFor(target, &rec)
					return rec, errors.Join(bErr, rErr)
				}
				if curBoundary != rawLastDeployed {
					rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: adm.SelectedSHA, Pins: cp.Pins, Decision: DecisionDefer, Reason: "settle boundary changed during admission; retrying"}
					rErr := tr.recordFor(target, &rec)
					return rec, rErr
				}
			}
		}
		rec := DecisionRecord{
			Time: now, Target: target.Name, Mode: mode, Ref: adm.SelectedSHA, Pins: cp.Pins,
			Decision: DecisionEnqueue, Reason: "shadow: would enqueue " + adm.SelectedSHA,
		}
		rErr := tr.recordFor(target, &rec)
		return rec, rErr
	}
	if sErr, sRec, failed := tr.savePlan(ctx, now, target, adm.SelectedSHA, cp); failed {
		return sRec, sErr
	}
	return tr.enqueueWithRetryCheck(ctx, now, target, "trigger:forge-plan:"+target.Name, baseKey, "deploy:"+target.Name+":"+adm.SelectedSHA, adm.SelectedSHA, cp.Resources, cp.Pins, hasBoundary, rawLastDeployed, epochBefore)
}

func (tr *TriggerRunner) runPlan(
	ctx context.Context,
	now time.Time,
	target config.TargetConfig,
	planRef string,
	reqPins map[string]string,
) (store.CanonicalPlanData, bool, DecisionRecord, error) {
	mode := target.EffectiveMode()
	if tr.planDriver == nil {
		err := fmt.Errorf("plan driver required for target %q", target.Name)
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: reqPins, Decision: DecisionDefer, Reason: err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	d, err := tr.planDriver(target.Name)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: reqPins, Decision: DecisionDefer, Reason: "plan driver init failed: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	resp, err := d.Plan(ctx, driver.Request{
		Protocol:  driver.ProtocolVersion,
		Verb:      driver.VerbPlan,
		RequestID: "plan-" + target.Name,
		Operation: "deploy",
		Target:    target.Name,
		Resources: slices.Clone(target.Resources),
		Pins:      maps.Clone(reqPins),
	})
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: reqPins, Decision: DecisionDefer, Reason: "plan failed: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	if resp.Outcome != contract.OutcomeOK {
		kind := DecisionDefer
		if resp.Outcome == contract.OutcomeRefused || resp.Outcome == contract.OutcomeInvalidRequest {
			kind = DecisionRefuse
		}
		reason := fmt.Sprintf("plan outcome %q", resp.Outcome)
		if resp.Summary != "" {
			reason += ": " + resp.Summary
		} else if resp.Code != "" {
			reason += ": " + resp.Code
		}
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: kind, Reason: reason}
		return store.CanonicalPlanData{}, false, rec, errors.Join(fmt.Errorf("%s", reason), tr.recordFor(target, &rec))
	}
	if resp.Stages == nil {
		reason := "plan outcome \"ok\" without explicit stages"
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionDefer, Reason: reason}
		return store.CanonicalPlanData{}, false, rec, errors.Join(fmt.Errorf("%s", reason), tr.recordFor(target, &rec))
	}
	if len(resp.UnresolvedPlans) > 0 {
		reason := fmt.Sprintf("plan reported unresolved entries (%d)", len(resp.UnresolvedPlans))
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionDefer, Reason: reason}
		return store.CanonicalPlanData{}, false, rec, errors.Join(fmt.Errorf("%s", reason), tr.recordFor(target, &rec))
	}
	// Only outcome: ok with explicit stages: [] means no work.
	if len(resp.Stages) == 0 {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionSkip, Reason: "plan returned empty stages"}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, true, rec, rErr
	}

	extraRes := append(slices.Clone(target.Resources), resp.Resources...)
	planResources, err := driver.PlanResources(resp.Stages, extraRes...)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionDefer, Reason: "plan resources invalid: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	if _, reserved := resp.Pins["plan_digest"]; reserved {
		err := fmt.Errorf("plan pin key %q is reserved", "plan_digest")
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionDefer, Reason: err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	mergedPins := maps.Clone(resp.Pins)
	if planRef != "" {
		if mergedPins == nil {
			mergedPins = maps.Clone(reqPins)
		} else {
			for k, v := range reqPins {
				if existing, exists := mergedPins[k]; exists && existing != v {
					err := fmt.Errorf("plan pin %q=%q conflicts with admitted value %q", k, existing, v)
					rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: resp.Pins, Decision: DecisionDefer, Reason: err.Error()}
					rErr := tr.recordFor(target, &rec)

					return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
				}
				mergedPins[k] = v
			}
		}
	}
	cp, err := store.CanonicalPlan(mergedPins, resp.Stages, planResources)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: planRef, Pins: mergedPins, Decision: DecisionDefer, Reason: "plan canonicalization failed: " + err.Error()}
		rErr := tr.recordFor(target, &rec)

		return store.CanonicalPlanData{}, false, rec, errors.Join(err, rErr)
	}
	return cp, false, DecisionRecord{}, nil
}

func (tr *TriggerRunner) savePlan(ctx context.Context, now time.Time, target config.TargetConfig, saveRef string, cp store.CanonicalPlanData) (error, DecisionRecord, bool) {
	if tr.planStore == nil {
		return nil, DecisionRecord{}, false
	}
	if err := tr.planStore.SavePlan(ctx, store.SavedPlan{
		TargetKey:  target.Name,
		Ref:        saveRef,
		Pins:       cp.Pins,
		Stages:     cp.Stages,
		Resources:  cp.Resources,
		RecordedAt: now,
	}); err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: target.EffectiveMode(), Ref: saveRef, Pins: cp.Pins, Decision: DecisionDefer, Reason: "save plan failed: " + err.Error()}
		rErr := tr.recordFor(target, &rec)
		return errors.Join(err, rErr), rec, true
	}
	return nil, DecisionRecord{}, false
}

func (tr *TriggerRunner) pollPeriodicPlan(ctx context.Context, target config.TargetConfig) (DecisionRecord, error) {
	now := tr.nowFn().UTC()
	cp, skip, rec, err := tr.runPlan(ctx, now, target, "", nil)
	if err != nil || skip {
		return rec, err
	}
	digest := cp.Digest
	callerID := "trigger:plan:" + target.Name
	baseKey := "plan:" + target.Name + ":" + digest
	if _, blocked, eRec, eErr := tr.checkEnqueueEligibility(ctx, now, target, []string{callerID}, baseKey, digest, cp.Resources, cp.Pins, false); blocked {
		return eRec, eErr
	}
	mode := target.EffectiveMode()
	if mode == config.TargetModeShadow {
		sRec := DecisionRecord{
			Time: now, Target: target.Name, Mode: mode, Ref: digest, Pins: cp.Pins,
			Decision: DecisionEnqueue, Reason: "shadow: would enqueue " + digest,
		}
		rErr := tr.recordFor(target, &sRec)
		return sRec, rErr
	}
	if sErr, sRec, failed := tr.savePlan(ctx, now, target, digest, cp); failed {
		return sRec, sErr
	}
	return tr.enqueueWithRetryCheck(ctx, now, target, callerID, baseKey, baseKey, digest, cp.Resources, cp.Pins, false, "", 0)
}

func (tr *TriggerRunner) checkEnqueueEligibility(
	ctx context.Context,
	now time.Time,
	target config.TargetConfig,
	callerIDs []string,
	baseKey, ref string,
	resources []string,
	pins map[string]string,
	allowSuperset bool,
) (string, bool, DecisionRecord, error) {
	canonResources, err := contract.CanonicalResources(resources...)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "invalid resources: " + err.Error()}
		rErr := tr.recordFor(target, &rec)
		return "", true, rec, errors.Join(err, rErr)
	}
	if tr.stateStore == nil {
		return baseKey, false, DecisionRecord{}, nil
	}
	held, err := tr.stateStore.IsFailedDeployHeld(ctx, target.Name, ref)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "hold check failed: " + err.Error()}
		rErr := tr.recordFor(target, &rec)
		return "", true, rec, errors.Join(err, rErr)
	}
	if held {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: "deploy ref held"}
		rErr := tr.recordFor(target, &rec)
		return "", true, rec, rErr
	}
	primaryKey := baseKey
	for _, callerID := range callerIDs {
		idemKey := baseKey
		exhausted := true
		for range maxRetryAttempts {
			existing, found, err := tr.stateStore.GetByCallerKey(ctx, callerID, idemKey)
			if err != nil {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "dedup lookup failed: " + err.Error()}
				rErr := tr.recordFor(target, &rec)
				return "", true, rec, errors.Join(err, rErr)
			}
			if !found {
				exhausted = false
				break
			}
			mismatch := existing.TargetKey != target.Name || existing.DeployRef != ref
			if !mismatch {
				if allowSuperset {
					for _, r := range canonResources {
						if !slices.Contains(existing.Resources, r) {
							mismatch = true
							break
						}
					}
				} else if !slices.Equal(existing.Resources, canonResources) {
					mismatch = true
				}
			}
			if mismatch {
				err := fmt.Errorf("%w: trigger payload changed for %s (%s)", store.ErrIdempotencyConflict, target.Name, ref)
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: err.Error()}
				rErr := tr.recordFor(target, &rec)
				return "", true, rec, errors.Join(err, rErr)
			}
			switch existing.State {
			case contract.StateWaitingApproval, contract.StateQueued, contract.StateRunning, contract.StateUncertain:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already active: " + existing.ID}
				rErr := tr.recordFor(target, &rec)
				return "", true, rec, rErr
			case contract.StateSucceeded:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already succeeded: " + existing.ID}
				rErr := tr.recordFor(target, &rec)
				return "", true, rec, rErr
			case contract.StateFailed:
				if existing.Outcome == contract.OutcomeInvalidRequest || existing.Outcome == contract.OutcomeRefused {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: "previous request refused/invalid: " + existing.ID}
					rErr := tr.recordFor(target, &rec)
					return "", true, rec, rErr
				}
				idemKey = baseKey + ":after:" + existing.ID
			case contract.StatePartial, contract.StateCanceled:
				idemKey = baseKey + ":after:" + existing.ID
			default:
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "existing request state: " + string(existing.State)}
				rErr := tr.recordFor(target, &rec)
				return "", true, rec, rErr
			}
		}
		if exhausted {
			err := fmt.Errorf("retry limit exhausted after %d attempts for %s (%s)", maxRetryAttempts, target.Name, ref)
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: err.Error()}
			rErr := tr.recordFor(target, &rec)
			return "", true, rec, errors.Join(err, rErr)
		}
		if callerID == callerIDs[0] {
			primaryKey = idemKey
		}
	}
	return primaryKey, false, DecisionRecord{}, nil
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
	mode := target.EffectiveMode()
	if mode != config.TargetModeExecute {
		err := fmt.Errorf("refusing enqueue in target mode %q", mode)
		rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: ref, Pins: pins, Decision: DecisionRefuse, Reason: err.Error()}
		rErr := tr.recordFor(target, &rec)
		return rec, errors.Join(err, rErr)
	}
	idemKey, blocked, eRec, eErr := tr.checkEnqueueEligibility(ctx, now, target, []string{callerID}, baseKey, ref, resources, pins, false)
	if blocked {
		return eRec, eErr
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
		// Committed atomically inside store.Enqueue so a crash cannot lose the
		// enqueue audit record.
		Decision: &store.DecisionRecord{
			Time:     now,
			Target:   target.Name,
			Mode:     mode,
			Ref:      ref,
			Pins:     maps.Clone(pins),
			Decision: string(DecisionEnqueue),
		},
	}
	var (
		res store.EnqueueResult
		err error
	)
	if checkBoundary {
		if atomicEnq, ok := tr.enqueuer.(interface {
			EnqueueWithBoundary(context.Context, store.EnqueueInput, string, uint64) (store.EnqueueResult, error)
		}); ok {
			res, err = atomicEnq.EnqueueWithBoundary(ctx, enqIn, expectedBoundary, expectedEpoch)
			if errors.Is(err, ErrBoundaryChanged) {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "settle boundary changed during admission; retrying"}
				rErr := tr.recordFor(target, &rec)

				return rec, rErr
			}
		} else {
			if ep, ok := tr.enqueuer.(interface{ StoreEpoch() uint64 }); ok && ep.StoreEpoch() != expectedEpoch {
				rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "store epoch changed during admission; retrying"}
				rErr := tr.recordFor(target, &rec)

				return rec, rErr
			}
			if tr.stateStore != nil {
				curBoundary, bErr := tr.stateStore.LastSucceededRef(ctx, target.Name)
				if bErr != nil {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "boundary recheck failed: " + bErr.Error()}
					rErr := tr.recordFor(target, &rec)

					return rec, errors.Join(bErr, rErr)
				}
				if curBoundary != expectedBoundary {
					rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "settle boundary changed during admission; retrying"}
					rErr := tr.recordFor(target, &rec)

					return rec, rErr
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
		rErr := tr.recordFor(target, &rec)

		return rec, errors.Join(err, rErr)
	}
	if res.Reused || res.Joined {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already enqueued: " + res.Request.ID}
		rErr := tr.recordFor(target, &rec)

		return rec, rErr
	}
	rec := DecisionRecord{Time: now, Target: target.Name, Mode: mode, Ref: ref, Pins: maps.Clone(pins), Decision: DecisionEnqueue, Reason: "enqueued request " + res.Request.ID}
	if tr.onDecision != nil {
		tr.onDecision(rec)
	}
	return rec, nil
}

func (tr *TriggerRunner) clearSettleOrigin(ctx context.Context, target string) error {
	ost, ok := tr.stateStore.(settleOriginStore)
	if !ok {
		return nil
	}
	return ost.ClearSettleOrigin(ctx, target)
}

func (tr *TriggerRunner) pruneSettleOrigins(ctx context.Context) error {
	p, ok := tr.stateStore.(settleOriginPruner)
	if !ok {
		return nil
	}
	active := make([]string, 0, len(tr.targets))
	for _, t := range tr.targets {
		active = append(active, t.Name)
	}
	return p.PruneSettleOrigins(ctx, active)
}

func isGitSHA(ref string) bool {
	if len(ref) != 40 {
		return false
	}
	for i := 0; i < len(ref); i++ {
		ch := ref[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

func (tr *TriggerRunner) resolveSettleOrigin(ctx context.Context, fc forge.Client, target, repoKey, headSHA string, now time.Time) (originAt, headSeenAt time.Time, err error) {
	ost, ok := tr.stateStore.(settleOriginStore)
	if !ok {
		return time.Time{}, time.Time{}, errors.New("state store lacks durable settle origin persistence")
	}
	prev, exists, err := ost.GetSettleOrigin(ctx, target)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("read settle origin: %w", err)
	}
	if !exists || prev.Repo != repoKey {
		if err := ost.SaveSettleOrigin(ctx, store.SettleOrigin{TargetKey: target, Repo: repoKey, HeadSHA: headSHA, OriginAt: now, HeadSeenAt: now}); err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("save settle origin: %w", err)
		}
		return now, now, nil
	}
	if prev.HeadSHA == headSHA {
		return prev.OriginAt, prev.HeadSeenAt, nil
	}
	csr, ok := fc.(compareStatusReader)
	if !ok {
		return time.Time{}, time.Time{}, fmt.Errorf("settle origin continuity unknown for %s (previous head %s)", headSHA, prev.HeadSHA)
	}
	status, cerr := csr.CompareStatus(ctx, prev.HeadSHA, headSHA)
	if cerr != nil {
		if errors.Is(cerr, forge.ErrNotFound) {
			if err := ost.SaveSettleOrigin(ctx, store.SettleOrigin{TargetKey: target, Repo: repoKey, HeadSHA: headSHA, OriginAt: now, HeadSeenAt: now}); err != nil {
				return time.Time{}, time.Time{}, fmt.Errorf("reset settle origin: %w", err)
			}
			return now, now, nil
		}
		return time.Time{}, time.Time{}, fmt.Errorf("settle origin continuity unavailable: %w", cerr)
	}
	switch status {
	case "ahead", "identical":
		if err := ost.SaveSettleOrigin(ctx, store.SettleOrigin{TargetKey: target, Repo: repoKey, HeadSHA: headSHA, OriginAt: prev.OriginAt, HeadSeenAt: now}); err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("update settle origin: %w", err)
		}
		return prev.OriginAt, now, nil
	case "behind", "diverged":
		if err := ost.SaveSettleOrigin(ctx, store.SettleOrigin{TargetKey: target, Repo: repoKey, HeadSHA: headSHA, OriginAt: now, HeadSeenAt: now}); err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("reset settle origin: %w", err)
		}
		return now, now, nil
	default:
		return time.Time{}, time.Time{}, fmt.Errorf("settle origin continuity invalid status %q", status)
	}
}

// checkUndeployedSpan checks via CompareStatus whether headSHA has commits
// beyond lastDeployed. Using status avoids GitHub's 250-commit compare list
// cap and never trusts committer-controlled Git timestamps.
func checkUndeployedSpan(ctx context.Context, fc forge.Client, lastDeployed, headSHA string) (empty bool, err error) {
	csr, ok := fc.(compareStatusReader)
	if !ok {
		return false, fmt.Errorf("forge client lacks CompareStatus for settle boundary %s", lastDeployed)
	}
	status, err := csr.CompareStatus(ctx, lastDeployed, headSHA)
	if err != nil {
		return false, fmt.Errorf("compare status unavailable: %w", err)
	}
	switch status {
	case "identical", "behind":
		return true, nil
	case "ahead", "diverged":
		return false, nil
	default:
		return false, fmt.Errorf("compare status invalid %q", status)
	}
}

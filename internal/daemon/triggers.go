package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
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

// TriggerConfig configures TriggerRunner.
type TriggerConfig struct {
	Targets       []config.TargetConfig
	Enqueuer      Enqueuer
	PlanDriverFor func(target string) (driver.Driver, error)
	ForgeFactory  func(config.ForgeConfig) (forge.Client, error)
	OnDecision    func(DecisionRecord)
	Logger        *slog.Logger
	Now           func() time.Time
}

// TriggerRunner polls forge_poll and periodic_plan targets and enqueues work
// deterministically without stopping the daemon on transient target errors.
type TriggerRunner struct {
	targets      []config.TargetConfig
	enqueuer     Enqueuer
	planDriver   func(string) (driver.Driver, error)
	forgeFactory func(config.ForgeConfig) (forge.Client, error)
	onDecision   func(DecisionRecord)
	logger       *slog.Logger
	nowFn        func() time.Time
	mu           sync.Mutex
	forgeClients map[string]forge.Client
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
	return &TriggerRunner{
		targets:      active,
		enqueuer:     cfg.Enqueuer,
		planDriver:   cfg.PlanDriverFor,
		forgeFactory: ff,
		onDecision:   cfg.OnDecision,
		logger:       logger,
		nowFn:        nowFn,
		forgeClients: make(map[string]forge.Client),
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

	var repos []policy.RepoChange
	if fcfg.SettleSeconds > 0 {
		commits, err := fc.Commits(ctx, head.SHA, 1)
		if err != nil {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: head.SHA, Pins: pins, Decision: DecisionDefer, Reason: "commits unavailable: " + err.Error()}
			tr.record(rec)
			return rec, err
		}
		if len(commits) > 0 && !commits[0].CommittedAt.IsZero() {
			ts := commits[0].CommittedAt.UTC()
			repos = []policy.RepoChange{{
				Name:           fcfg.Owner + "/" + fcfg.Repo,
				HeadSHA:        head.SHA,
				OldestCommitAt: ts,
				NewestCommitAt: ts,
			}}
		}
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
	return tr.enqueueDedup(ctx, now, target, "trigger:forge:"+target.Name, "forge:"+target.Name+":"+adm.SelectedSHA, "deploy:"+target.Name+":"+adm.SelectedSHA, adm.SelectedSHA, pins)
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
	// Only outcome: ok with explicit stages: [] means no work.
	if len(resp.Stages) == 0 {
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionSkip, Reason: "plan returned empty stages"}
		tr.record(rec)
		return rec, nil
	}

	digest, err := planContentDigest(resp.Pins, resp.Stages)
	if err != nil {
		rec := DecisionRecord{Time: now, Target: target.Name, Pins: resp.Pins, Decision: DecisionDefer, Reason: "plan digest failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	return tr.enqueueDedup(ctx, now, target, "trigger:plan:"+target.Name, "plan:"+target.Name+":"+digest, "plan:"+target.Name+":"+digest, digest, resp.Pins)
}

func (tr *TriggerRunner) enqueueDedup(
	ctx context.Context,
	now time.Time,
	target config.TargetConfig,
	callerID, idemKey, joinKey, ref string,
	pins map[string]string,
) (DecisionRecord, error) {
	res, err := tr.enqueuer.Enqueue(ctx, store.EnqueueInput{
		CallerID:       callerID,
		IdempotencyKey: idemKey,
		Operation:      "deploy",
		TargetKey:      target.Name,
		JoinKey:        joinKey,
		DeployRef:      ref,
		Class:          contract.ClassDeploy,
		Resources:      slices.Clone(target.Resources),
		Now:            now,
	})
	if err != nil {
		if errors.Is(err, store.ErrIdempotencyConflict) {
			rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already enqueued"}
			tr.record(rec)
			return rec, nil
		}
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionDefer, Reason: "enqueue failed: " + err.Error()}
		tr.record(rec)
		return rec, err
	}
	if res.Reused || res.Joined {
		rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionSkip, Reason: "already enqueued"}
		tr.record(rec)
		return rec, nil
	}
	rec := DecisionRecord{Time: now, Target: target.Name, Ref: ref, Pins: pins, Decision: DecisionEnqueue, Reason: "enqueued request " + res.Request.ID}
	tr.record(rec)
	return rec, nil
}

// planContentDigest hashes only plan pins and stages (never time or request_id).
func planContentDigest(pins map[string]string, stages []driver.StageSpec) (string, error) {
	payload := struct {
		Pins   map[string]string  `json:"pins,omitzero"`
		Stages []driver.StageSpec `json:"stages"`
	}{
		Pins:   pins,
		Stages: stages,
	}
	raw, err := jsonv2.Marshal(payload, jsonv2.Deterministic(true))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

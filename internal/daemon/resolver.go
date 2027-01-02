package daemon

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
)

// ConfigResolver implements TargetResolver and Observer from validated TOML
// target configuration without shell interpolation or PATH lookup.
type ConfigResolver struct {
	targets   map[string]config.TargetConfig
	baseEnv   func() []string
	planStore interface {
		GetPlan(ctx context.Context, targetKey, ref string) (store.SavedPlan, bool, error)
	}
}

var (
	_ TargetResolver = (*ConfigResolver)(nil)
	_ Observer       = (*ConfigResolver)(nil)
)

// SetPlanStore attaches a persisted plan store so Resolve verifies and binds
// the exact pins, stages, and resources evaluated during periodic_plan triggering.
func (r *ConfigResolver) SetPlanStore(ps interface {
	GetPlan(ctx context.Context, targetKey, ref string) (store.SavedPlan, bool, error)
}) {
	if r != nil {
		r.planStore = ps
	}
}

// NewConfigResolver validates targets and constructs a ConfigResolver.
func NewConfigResolver(targets []config.TargetConfig) (*ConfigResolver, error) {
	m := make(map[string]config.TargetConfig, len(targets))
	for _, t := range targets {
		if t.Name == "" {
			return nil, fmt.Errorf("%w: target name is required", ErrInvalidConfig)
		}
		if _, dup := m[t.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate target %q", ErrInvalidConfig, t.Name)
		}
		if !filepath.IsAbs(t.DriverCommand) {
			return nil, fmt.Errorf("%w: target %q driver_command must be an absolute path", ErrInvalidConfig, t.Name)
		}
		for _, k := range t.AllowedEnv {
			if k == "" || strings.ContainsAny(k, "= \t\r\n") {
				return nil, fmt.Errorf("%w: target %q has invalid allowed_env entry %q", ErrInvalidConfig, t.Name, k)
			}
		}
		canon, err := contract.CanonicalResources(t.Resources...)
		if err != nil {
			return nil, fmt.Errorf("%w: target %q resources: %w", ErrInvalidConfig, t.Name, err)
		}
		cp := config.TargetConfig{
			Name:          t.Name,
			Mode:          t.EffectiveMode(),
			DriverCommand: t.DriverCommand,
			DriverArgs:    slices.Clone(t.DriverArgs),
			AllowedEnv:    slices.Clone(t.AllowedEnv),
			Resources:     canon,
		}
		m[t.Name] = cp
	}
	return &ConfigResolver{
		targets: m,
		baseEnv: os.Environ,
	}, nil
}

// HasTarget reports whether targetKey is configured.
func (r *ConfigResolver) HasTarget(targetKey string) bool {
	if r == nil {
		return false
	}
	_, ok := r.targets[targetKey]
	return ok
}

// Target returns a defensive copy of the configured target, if present.
func (r *ConfigResolver) Target(targetKey string) (config.TargetConfig, bool) {
	if r == nil {
		return config.TargetConfig{}, false
	}
	t, ok := r.targets[targetKey]
	if !ok {
		return config.TargetConfig{}, false
	}
	t.DriverArgs = slices.Clone(t.DriverArgs)
	t.AllowedEnv = slices.Clone(t.AllowedEnv)
	t.Resources = slices.Clone(t.Resources)
	return t, true
}

// TargetMode returns the effective mode ("shadow" or "execute") for targetKey.
func (r *ConfigResolver) TargetMode(targetKey string) (string, bool) {
	if r == nil {
		return "", false
	}
	t, ok := r.targets[targetKey]
	if !ok {
		return "", false
	}
	return t.EffectiveMode(), true
}

// ExecDriverFor constructs a configured ExecDriver for targetKey with an
// allowlisted environment (stripping unallowed coordinator secrets).
func (r *ConfigResolver) ExecDriverFor(targetKey string) (*driver.ExecDriver, error) {
	t, ok := r.Target(targetKey)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownTarget, targetKey)
	}
	return &driver.ExecDriver{
		Command: t.DriverCommand,
		Args:    t.DriverArgs,
		Env:     driver.BuildEnv(r.baseEnv(), t.AllowedEnv, nil),
	}, nil
}

// Resolve maps req to an absolute-path ExecSpec and driver.Request using the
// immutable reserved req.Resources and fail-closed plan binding.
func (r *ConfigResolver) Resolve(ctx context.Context, req store.Request) (TargetSpec, error) {
	t, ok := r.Target(req.TargetKey)
	if !ok {
		return TargetSpec{}, fmt.Errorf("%w: %q", ErrUnknownTarget, req.TargetKey)
	}
	if t.EffectiveMode() == config.TargetModeShadow {
		return TargetSpec{}, fmt.Errorf("%w: %q", ErrShadowTarget, req.TargetKey)
	}
	resources := t.Resources
	if len(req.Resources) > 0 {
		canon, err := contract.CanonicalResources(req.Resources...)
		if err != nil {
			return TargetSpec{}, fmt.Errorf("resolve target %q resources: %w", req.TargetKey, err)
		}
		resources = canon
	}
	var (
		pins   map[string]string
		params map[string]jsontext.Value
	)
	if req.DeployRef != "" {
		pins = map[string]string{"ref": req.DeployRef}
	}
	if isPlannedTriggerCaller(req.CallerID) {
		if r.planStore == nil || req.DeployRef == "" {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: saved plan store or ref missing", req.ID)
		}
		plan, found, err := r.planStore.GetPlan(ctx, req.TargetKey, req.DeployRef)
		if err != nil {
			return TargetSpec{}, fmt.Errorf("load saved plan for %q (%s): %w", req.TargetKey, req.DeployRef, err)
		}
		if !found {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: saved plan (%s, %s) missing", req.ID, req.TargetKey, req.DeployRef)
		}
		if !slices.Equal(plan.Resources, resources) {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: saved plan resources %v != reserved %v", req.ID, plan.Resources, resources)
		}
		ordered, err := driver.OrderStages(plan.Stages)
		if err != nil {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: invalid saved stages: %w", req.ID, err)
		}
		stagesJSON, err := jsonv2.Marshal(ordered, jsonv2.Deterministic(true))
		if err != nil {
			return TargetSpec{}, fmt.Errorf("marshal planned stages for %q: %w", req.ID, err)
		}
		pins = maps.Clone(plan.Pins)
		if pins == nil {
			pins = map[string]string{}
		}
		if existingDigest, hasDigest := pins["plan_digest"]; hasDigest && existingDigest != req.DeployRef {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: reserved pin plan_digest collides with %q", req.ID, req.DeployRef)
		}
		pins["plan_digest"] = req.DeployRef
		if existingRef, hasRef := pins["ref"]; hasRef && strings.HasPrefix(req.CallerID, "trigger:forge-plan:") && existingRef != req.DeployRef {
			return TargetSpec{}, fmt.Errorf("resolve planned request %q: saved pin ref %q conflicts with deploy_ref %q", req.ID, existingRef, req.DeployRef)
		}
		if _, hasRef := pins["ref"]; !hasRef {
			pins["ref"] = req.DeployRef
		}
		params = map[string]jsontext.Value{"planned_stages": jsontext.Value(stagesJSON)}
	}
	return TargetSpec{
		Exec: scope.ExecSpec{
			Command: t.DriverCommand,
			Args:    t.DriverArgs,
			Env:     driver.BuildEnv(r.baseEnv(), t.AllowedEnv, nil),
		},
		DriverReq: driver.Request{
			Protocol:  driver.ProtocolVersion,
			Verb:      driver.VerbRun,
			RequestID: req.ID,
			Operation: req.Operation,
			Target:    req.TargetKey,
			Resources: resources,
			Pins:      pins,
			Params:    params,
		},
		Ref: req.DeployRef,
	}, nil
}

// Observe runs the configured driver's read-only observe verb.
func (r *ConfigResolver) Observe(ctx context.Context, req driver.Request) (driver.Response, error) {
	d, err := r.ExecDriverFor(req.Target)
	if err != nil {
		return driver.Response{}, err
	}
	return d.Observe(ctx, req)
}

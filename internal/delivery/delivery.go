// Package delivery builds, marshals, and validates the delivery-status.v1 JSON
// projection, including offline Git containment queries.
package delivery

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	// SchemaVersion identifies the delivery status document schema.
	SchemaVersion = "delivery-status.v1"
	// ContainsLimit caps the number of commits allowed in one contains query.
	ContainsLimit = 300
	// DefaultContainsTimeout bounds all containment checks within one Build call.
	DefaultContainsTimeout = 10 * time.Second

	commitSHALen      = 40
	maxFutureSkew     = 30 * time.Second
	maxDocumentMaxAge = 120 * time.Second
)

var (
	// ErrInvalidContains reports an invalid contains query parameter.
	ErrInvalidContains = errors.New("invalid contains query")
	// ErrInvalidDocument reports a malformed or inconsistent delivery document.
	ErrInvalidDocument = errors.New("invalid delivery document")
)

// ReadState classifies whether a target's release state was read cleanly.
type ReadState string

const (
	ReadStateOK      ReadState = "ok"
	ReadStateUnknown ReadState = "unknown"
	ReadStateError   ReadState = "error"
)

// Valid reports whether s is a recognized ReadState.
func (s ReadState) Valid() bool {
	return s == ReadStateOK || s == ReadStateUnknown || s == ReadStateError
}

// AutomationMode classifies whether a target's automation timer is active.
type AutomationMode string

const (
	AutomationAutomatic AutomationMode = "automatic"
	AutomationManual    AutomationMode = "manual"
	AutomationUnknown   AutomationMode = "unknown"
)

// Valid reports whether m is a recognized AutomationMode.
func (m AutomationMode) Valid() bool {
	return m == AutomationAutomatic || m == AutomationManual || m == AutomationUnknown
}

// AttemptPhase classifies a pending or recorded release attempt.
type AttemptPhase string

const (
	PhaseBuild  AttemptPhase = "build"
	PhaseDeploy AttemptPhase = "deploy"
)

// Valid reports whether p is a recognized AttemptPhase.
func (p AttemptPhase) Valid() bool {
	return p == PhaseBuild || p == PhaseDeploy
}

// AttemptOutcome classifies the outcome of the last recorded attempt.
type AttemptOutcome string

const (
	AttemptSuccess AttemptOutcome = "success"
	AttemptFailure AttemptOutcome = "failure"
)

// Valid reports whether o is a recognized AttemptOutcome.
func (o AttemptOutcome) Valid() bool {
	return o == AttemptSuccess || o == AttemptFailure
}

// WaitingReason explains why a target is waiting or incomplete.
type WaitingReason string

const (
	WaitingPendingAttempt    WaitingReason = "pending_attempt"
	WaitingLastAttemptFailed WaitingReason = "last_attempt_failed"
	WaitingFailedDeploy      WaitingReason = "failed_deploy"
	WaitingNoRuntimeChange   WaitingReason = "no_runtime_change"
	WaitingIncompleteHosts   WaitingReason = "incomplete_hosts"
)

// Valid reports whether r is a recognized WaitingReason.
func (r WaitingReason) Valid() bool {
	switch r {
	case WaitingPendingAttempt, WaitingLastAttemptFailed, WaitingFailedDeploy,
		WaitingNoRuntimeChange, WaitingIncompleteHosts:
		return true
	default:
		return false
	}
}

// ContainmentAnswer is the per-commit ancestry result relative to a recorded ref.
type ContainmentAnswer string

const (
	ContainmentContained    ContainmentAnswer = "contained"
	ContainmentNotContained ContainmentAnswer = "not_contained"
	ContainmentUnavailable  ContainmentAnswer = "unavailable"
)

// Valid reports whether a is a recognized ContainmentAnswer.
func (a ContainmentAnswer) Valid() bool {
	return a == ContainmentContained || a == ContainmentNotContained || a == ContainmentUnavailable
}

// Document is the top-level delivery-status.v1 JSON payload.
type Document struct {
	Schema      string                  `json:"schema"`
	GeneratedAt string                  `json:"generated_at"`
	OK          bool                    `json:"ok"`
	Targets     map[string]TargetStatus `json:"targets"`
}

// TargetStatus summarizes release state and automation mode for one target.
// Pointer fields serialize as explicit JSON null when nil; additive fields omit
// when empty.
type TargetStatus struct {
	ReadState       ReadState                `json:"read_state"`
	Detail          *string                  `json:"detail"`
	Releases        map[string]ReleaseStatus `json:"releases"`
	Pending         *PendingAttempt          `json:"pending"`
	LastAttempt     *LastAttempt             `json:"last_attempt"`
	WaitingReason   *WaitingReason           `json:"waiting_reason"`
	Automation      AutomationState          `json:"automation"`
	ActiveRef       string                   `json:"active_ref,omitzero"`
	IncompleteHosts []string                 `json:"incomplete_hosts,omitzero"`
	OwedEffects     []string                 `json:"owed_effects,omitzero"`
}

// ReleaseStatus records one artifact's deployed ref, optional version, and
// optional containment answers.
type ReleaseStatus struct {
	Ref         *string      `json:"ref"`
	Version     *string      `json:"version"`
	Containment *Containment `json:"containment,omitzero"`
}

// Containment carries per-commit ancestry checks against a release ref.
type Containment struct {
	Contains map[string]ContainmentAnswer `json:"contains"`
}

// PendingAttempt describes an in-flight release attempt.
type PendingAttempt struct {
	Ref     string       `json:"ref"`
	Phase   AttemptPhase `json:"phase"`
	Started string       `json:"started"`
}

// LastAttempt describes the most recent completed release attempt.
type LastAttempt struct {
	Ref     string         `json:"ref"`
	Phase   AttemptPhase   `json:"phase"`
	Outcome AttemptOutcome `json:"outcome"`
	At      string         `json:"at"`
}

// AutomationState describes a target's timer/automation mode.
type AutomationState struct {
	Mode         AutomationMode `json:"mode"`
	TimerEnabled *bool          `json:"timer_enabled"`
	TimerActive  *bool          `json:"timer_active"`
}

// RetainedSource binds a (target, artifact) pair to an absolute local Git
// checkout used for offline containment queries.
type RetainedSource struct {
	Target   string
	Artifact string
	Dir      string
}

// TargetProvider supplies the current delivery status rows for Build.
type TargetProvider interface {
	Targets(ctx context.Context) (map[string]TargetStatus, error)
}

// BuilderConfig configures a delivery-status.v1 Builder.
type BuilderConfig struct {
	Provider        TargetProvider
	RetainedSources []RetainedSource
	ContainsTimeout time.Duration
	Now             func() time.Time
}

// Builder constructs delivery-status.v1 documents from a TargetProvider and
// optional retained Git sources.
type Builder struct {
	provider        TargetProvider
	retainedSources map[sourceKey]string
	containsTimeout time.Duration
	nowFn           func() time.Time
}

type sourceKey struct {
	target   string
	artifact string
}

// NewBuilder validates cfg and returns a Builder.
func NewBuilder(cfg BuilderConfig) (*Builder, error) {
	if cfg.Provider == nil {
		return nil, fmt.Errorf("%w: target provider is required", ErrInvalidDocument)
	}
	timeout := cfg.ContainsTimeout
	if timeout <= 0 {
		timeout = DefaultContainsTimeout
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	sources := make(map[sourceKey]string, len(cfg.RetainedSources))
	for _, src := range cfg.RetainedSources {
		if src.Target == "" || src.Artifact == "" || !filepath.IsAbs(src.Dir) {
			return nil, fmt.Errorf("%w: retained source requires target, artifact, and absolute dir", ErrInvalidDocument)
		}
		sources[sourceKey{target: src.Target, artifact: src.Artifact}] = src.Dir
	}
	return &Builder{
		provider:        cfg.Provider,
		retainedSources: sources,
		containsTimeout: timeout,
		nowFn:           nowFn,
	}, nil
}

// Build queries the configured provider, validates each target row fail-closed,
// populates offline containment answers within one shared deadline, and returns
// the resulting delivery-status.v1 document.
func (b *Builder) Build(ctx context.Context, contains []string) (Document, error) {
	now := b.nowFn().UTC().Truncate(time.Second)
	rawTargets, err := b.provider.Targets(ctx)
	if err != nil {
		return Document{}, err
	}

	targetNames := make([]string, 0, len(rawTargets))
	for name := range rawTargets {
		targetNames = append(targetNames, name)
	}
	slices.Sort(targetNames)

	deadline := time.Now().Add(b.containsTimeout)
	targets := make(map[string]TargetStatus, len(targetNames))
	allOK := true
	for _, name := range targetNames {
		row := normalizeTarget(name, rawTargets[name])
		if err := validateTargetStatus(name, row); err != nil {
			detail := "target status is invalid"
			row = errorTargetStatus(row.Releases, detail)
		}
		if len(b.retainedSources) > 0 && row.Releases != nil {
			artNames := make([]string, 0, len(row.Releases))
			for art := range row.Releases {
				artNames = append(artNames, art)
			}
			slices.Sort(artNames)
			for _, art := range artNames {
				rel := row.Releases[art]
				srcDir, ok := b.retainedSources[sourceKey{target: name, artifact: art}]
				if !ok || rel.Ref == nil || !validCommitSHA(*rel.Ref) {
					continue
				}
				answers := checkContainmentWithDeadline(ctx, srcDir, *rel.Ref, contains, deadline)
				rel.Containment = &Containment{Contains: answers}
				row.Releases[art] = rel
			}
		}
		if row.ReadState == ReadStateError || row.Automation.Mode == AutomationUnknown {
			allOK = false
		}
		targets[name] = row
	}

	return Document{
		Schema:      SchemaVersion,
		GeneratedAt: now.Format(time.RFC3339),
		OK:          allOK,
		Targets:     targets,
	}, nil
}

func normalizeTarget(_ string, in TargetStatus) TargetStatus {
	out := in
	if out.Releases == nil {
		out.Releases = map[string]ReleaseStatus{}
	} else {
		copied := make(map[string]ReleaseStatus, len(in.Releases))
		for k, v := range in.Releases {
			copied[k] = v
		}
		out.Releases = copied
	}
	if len(in.IncompleteHosts) > 0 {
		out.IncompleteHosts = slices.Clone(in.IncompleteHosts)
	} else {
		out.IncompleteHosts = nil
	}
	if len(in.OwedEffects) > 0 {
		out.OwedEffects = slices.Clone(in.OwedEffects)
	} else {
		out.OwedEffects = nil
	}
	if out.Automation.Mode == "" {
		out.Automation.Mode = AutomationUnknown
	}
	return out
}

func errorTargetStatus(existing map[string]ReleaseStatus, detail string) TargetStatus {
	releases := make(map[string]ReleaseStatus, len(existing))
	for k := range existing {
		releases[k] = ReleaseStatus{}
	}
	return TargetStatus{
		ReadState:  ReadStateError,
		Detail:     &detail,
		Releases:   releases,
		Automation: AutomationState{Mode: AutomationUnknown},
	}
}

// ParseContains parses the HTTP `contains` query values into sorted, distinct
// 40-character lowercase hexadecimal commit SHAs.
func ParseContains(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) != 1 {
		return nil, fmt.Errorf("%w: contains must be given once", ErrInvalidContains)
	}
	entries := strings.Split(values[0], ",")
	if len(entries) > ContainsLimit {
		return nil, fmt.Errorf("%w: at most %d commits", ErrInvalidContains, ContainsLimit)
	}
	seen := make(map[string]struct{}, len(entries))
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !validCommitSHA(entry) {
			return nil, fmt.Errorf("%w: every commit must be 40 lowercase hexadecimal digits", ErrInvalidContains)
		}
		if _, dup := seen[entry]; dup {
			continue
		}
		seen[entry] = struct{}{}
		out = append(out, entry)
	}
	slices.Sort(out)
	return out, nil
}

// CheckContainment checks whether each commit in commits is an ancestor of ref
// inside the local Git repository at repoDir without network or lazy fetches.
func CheckContainment(ctx context.Context, repoDir, ref string, commits []string, timeout time.Duration) map[string]ContainmentAnswer {
	if timeout <= 0 {
		timeout = DefaultContainsTimeout
	}
	return checkContainmentWithDeadline(ctx, repoDir, ref, commits, time.Now().Add(timeout))
}

func checkContainmentWithDeadline(ctx context.Context, repoDir, ref string, commits []string, deadline time.Time) map[string]ContainmentAnswer {
	answers := make(map[string]ContainmentAnswer, len(commits))
	if len(commits) == 0 {
		return answers
	}
	for _, commit := range commits {
		answers[commit] = ContainmentUnavailable
	}
	if !validCommitSHA(ref) || !filepath.IsAbs(repoDir) {
		return answers
	}
	shallow, ok := isShallowRepo(ctx, repoDir, deadline)
	if !ok {
		return answers
	}
	env := minimalGitEnv()
	for _, commit := range commits {
		if !validCommitSHA(commit) {
			continue
		}
		remaining := time.Until(deadline)
		if remaining <= 0 || ctx.Err() != nil {
			break
		}
		cmdCtx, cancel := context.WithTimeout(ctx, remaining)
		cmd := exec.CommandContext(cmdCtx, "git", "-c", "protocol.allow=never", "-C", repoDir, "merge-base", "--is-ancestor", commit, ref)
		cmd.Env = env
		err := cmd.Run()
		cancel()
		if err == nil {
			answers[commit] = ContainmentContained
			continue
		}
		if exitErr, isExit := errors.AsType[*exec.ExitError](err); isExit && exitErr.Exited() && exitErr.ExitCode() == 1 {
			if !shallow {
				answers[commit] = ContainmentNotContained
			}
			continue
		}
		if cmdCtx.Err() != nil {
			break
		}
	}
	return answers
}

func isShallowRepo(ctx context.Context, repoDir string, deadline time.Time) (bool, bool) {
	remaining := time.Until(deadline)
	if remaining <= 0 || ctx.Err() != nil {
		return false, false
	}
	cmdCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, "git", "-c", "protocol.allow=never", "-C", repoDir, "rev-parse", "--is-shallow-repository")
	cmd.Env = minimalGitEnv()
	out, err := cmd.Output()
	if err != nil {
		return false, false
	}
	switch strings.TrimSpace(string(out)) {
	case "true":
		return true, true
	case "false":
		return false, true
	default:
		return false, false
	}
}

func minimalGitEnv() []string {
	env := []string{"GIT_NO_LAZY_FETCH=1"}
	if path := os.Getenv("PATH"); path != "" {
		env = append(env, "PATH="+path)
	}
	return env
}

// MarshalDocument encodes doc deterministically as UTF-8 JSON.
func MarshalDocument(doc Document) ([]byte, error) {
	return jsonv2.Marshal(doc, jsonv2.Deterministic(true))
}

// ValidateDocument validates schema version, timestamps, target invariants, and
// freshness relative to now (skipped when now is zero).
func ValidateDocument(doc Document, now time.Time) error {
	if doc.Schema != SchemaVersion {
		return fmt.Errorf("%w: schema %q", ErrInvalidDocument, doc.Schema)
	}
	generated, err := parseTimestamp(doc.GeneratedAt)
	if err != nil {
		return fmt.Errorf("%w: generated_at: %v", ErrInvalidDocument, err)
	}
	if !now.IsZero() {
		age := now.UTC().Sub(generated)
		if age < -maxFutureSkew || age > maxDocumentMaxAge {
			return fmt.Errorf("%w: generated_at age %s out of range", ErrInvalidDocument, age)
		}
	}
	if doc.Targets == nil {
		return fmt.Errorf("%w: targets must be present", ErrInvalidDocument)
	}
	for name, row := range doc.Targets {
		if err := validateTargetStatus(name, row); err != nil {
			return err
		}
		if doc.OK && (row.ReadState == ReadStateError || row.Automation.Mode == AutomationUnknown) {
			return fmt.Errorf("%w: target %s unavailable evidence cannot report ok=true", ErrInvalidDocument, name)
		}
	}
	return nil
}

func validateTargetStatus(name string, row TargetStatus) error {
	if !row.ReadState.Valid() {
		return fmt.Errorf("%w: target %s invalid read_state %q", ErrInvalidDocument, name, row.ReadState)
	}
	if row.Releases == nil {
		return fmt.Errorf("%w: target %s releases must be present", ErrInvalidDocument, name)
	}
	for art, rel := range row.Releases {
		if rel.Ref != nil && !validCommitSHA(*rel.Ref) {
			return fmt.Errorf("%w: target %s artifact %s invalid ref %q", ErrInvalidDocument, name, art, *rel.Ref)
		}
		if rel.Containment != nil {
			if rel.Ref == nil {
				return fmt.Errorf("%w: target %s artifact %s containment requires ref", ErrInvalidDocument, name, art)
			}
			if len(rel.Containment.Contains) > ContainsLimit {
				return fmt.Errorf("%w: target %s artifact %s containment exceeds %d", ErrInvalidDocument, name, art, ContainsLimit)
			}
			for sha, ans := range rel.Containment.Contains {
				if !validCommitSHA(sha) || !ans.Valid() {
					return fmt.Errorf("%w: target %s artifact %s invalid containment entry", ErrInvalidDocument, name, art)
				}
			}
		}
	}
	if row.ActiveRef != "" && !validCommitSHA(row.ActiveRef) {
		return fmt.Errorf("%w: target %s invalid active_ref %q", ErrInvalidDocument, name, row.ActiveRef)
	}
	if row.Pending != nil {
		if !validCommitSHA(row.Pending.Ref) || !row.Pending.Phase.Valid() {
			return fmt.Errorf("%w: target %s invalid pending attempt", ErrInvalidDocument, name)
		}
		if _, err := parseTimestamp(row.Pending.Started); err != nil {
			return fmt.Errorf("%w: target %s pending started: %v", ErrInvalidDocument, name, err)
		}
	}
	if row.LastAttempt != nil {
		if !validCommitSHA(row.LastAttempt.Ref) || !row.LastAttempt.Phase.Valid() || !row.LastAttempt.Outcome.Valid() {
			return fmt.Errorf("%w: target %s invalid last_attempt", ErrInvalidDocument, name)
		}
		if _, err := parseTimestamp(row.LastAttempt.At); err != nil {
			return fmt.Errorf("%w: target %s last_attempt at: %v", ErrInvalidDocument, name, err)
		}
	}
	if row.WaitingReason != nil && !row.WaitingReason.Valid() {
		return fmt.Errorf("%w: target %s invalid waiting_reason %q", ErrInvalidDocument, name, *row.WaitingReason)
	}
	if !row.Automation.Mode.Valid() {
		return fmt.Errorf("%w: target %s invalid automation mode %q", ErrInvalidDocument, name, row.Automation.Mode)
	}
	if row.Automation.Mode == AutomationAutomatic {
		if row.Automation.TimerEnabled == nil || !*row.Automation.TimerEnabled ||
			row.Automation.TimerActive == nil || !*row.Automation.TimerActive {
			return fmt.Errorf("%w: target %s automatic mode requires enabled and active timer", ErrInvalidDocument, name)
		}
	}
	if row.Automation.Mode == AutomationManual {
		if row.Automation.TimerEnabled == nil || *row.Automation.TimerEnabled ||
			row.Automation.TimerActive == nil || *row.Automation.TimerActive {
			return fmt.Errorf("%w: target %s manual mode requires disabled and inactive timer", ErrInvalidDocument, name)
		}
	}
	return nil
}

func validCommitSHA(s string) bool {
	if len(s) != commitSHALen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func parseTimestamp(raw string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, err
	}
	return parsed.UTC(), nil
}

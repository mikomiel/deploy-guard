// Package policy evaluates settle bounds, delivery windows, green-ancestor
// fallback, and role-based override rules.
package policy

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

const (
	shaLen               = 40
	minutesPerDay        = 24 * 60
	maxWindowScanMinutes = 8*minutesPerDay + 120
	maxDurationSeconds   = int(math.MaxInt64 / int64(time.Second))
)

var (
	ErrInvalidPolicy     = errors.New("invalid policy")
	ErrInvalidInput      = errors.New("invalid policy input")
	ErrOverrideForbidden = errors.New("override forbidden for role")
)

type CallerRole string

const (
	RoleAgent    CallerRole = "agent"
	RoleOperator CallerRole = "operator"
)

func (r CallerRole) Valid() bool { return r == RoleAgent || r == RoleOperator }

type Overrides struct {
	BypassSettle, BypassWindow     bool
	SettleSeconds, MaxDelaySeconds *int
}

type SettlePolicy struct {
	SettleSeconds, MaxDelaySeconds int
}

type RepoChange struct {
	Name, LastDeployedSHA, HeadSHA string
	OldestCommitAt, NewestCommitAt time.Time
}

type SettleResult struct {
	Ready         bool
	NotBefore     time.Time
	CapTriggered  bool
	BlockingRepos []string
	Reason        string
}

type WindowMode string

const (
	WindowModeAlwaysOpen WindowMode = "always_open"
	WindowModeBlackout   WindowMode = "blackout"
	WindowModeAllow      WindowMode = "allow"
)

// TimeRange matches [StartMinute, EndMinute) on Days (empty = all days).
// StartMinute > EndMinute wraps past midnight to (day+1)%7.
type TimeRange struct {
	Days                   []time.Weekday
	StartMinute, EndMinute int
}

type WindowPolicy struct {
	Timezone string
	Mode     WindowMode
	Ranges   []TimeRange
}

type WindowResult struct {
	Open     bool
	NextOpen time.Time
	Reason   string
}

type AncestorPolicy struct {
	MaxSearchDepth, CIPendingLimitSeconds int
}

type CommitCheck struct {
	SHA                 string
	Verdict             contract.Verdict
	Running, HeldFailed bool
}

type AncestorInput struct {
	LastDeployedSHA         string
	Head                    CommitCheck
	FirstParentAncestors    []CommitCheck
	OldestUndeployedAt, Now time.Time
}

type AncestorDecision struct {
	SelectedSHA                  string
	AllowAncestor, Defer, Refuse bool
	Outcome                      contract.Outcome
	Reason                       string
}

type AdmissionInput struct {
	Role      CallerRole
	Overrides Overrides
	Settle    SettlePolicy
	Repos     []RepoChange
	Window    WindowPolicy
	Ancestor  AncestorPolicy
	Target    AncestorInput
	Now       time.Time
}

type AdmissionDecision struct {
	Admitted, Defer, Refuse bool
	AllowAncestor           bool
	CapTriggered            bool
	SelectedSHA             string
	NotBefore               time.Time
	Outcome                 contract.Outcome
	BlockingRepos           []string
	Reason                  string
}

func applyOverride(role CallerRole, base int, ov *int, dst *int, name string) error {
	if ov == nil {
		return nil
	}
	if *ov < 0 {
		return fmt.Errorf("%w: neg %s", ErrInvalidInput, name)
	}
	if role == RoleAgent && *ov < base {
		return fmt.Errorf("%w: lower %s", ErrOverrideForbidden, name)
	}
	*dst = *ov
	return nil
}

func ValidateOverrides(role CallerRole, base SettlePolicy, ov Overrides) (SettlePolicy, error) {
	if !role.Valid() {
		return SettlePolicy{}, fmt.Errorf("%w: role %q", ErrInvalidInput, role)
	}
	if err := validateSettle(base); err != nil {
		return SettlePolicy{}, err
	}
	if role == RoleAgent && (ov.BypassSettle || ov.BypassWindow) {
		return SettlePolicy{}, fmt.Errorf("%w: bypass", ErrOverrideForbidden)
	}
	eff := base
	if err := applyOverride(role, base.SettleSeconds, ov.SettleSeconds, &eff.SettleSeconds, "settle"); err != nil {
		return SettlePolicy{}, err
	}
	if err := applyOverride(role, base.MaxDelaySeconds, ov.MaxDelaySeconds, &eff.MaxDelaySeconds, "max_delay"); err != nil {
		return SettlePolicy{}, err
	}
	if err := validateSettle(eff); err != nil {
		return SettlePolicy{}, err
	}
	return eff, nil
}

func readySettle(capHit bool, reason string) SettleResult {
	return SettleResult{Ready: true, CapTriggered: capHit, BlockingRepos: []string{}, Reason: reason}
}

func EvaluateSettle(p SettlePolicy, repos []RepoChange, now time.Time) (SettleResult, error) {
	if err := validateSettle(p); err != nil {
		return SettleResult{}, err
	}
	if now.IsZero() {
		return SettleResult{}, fmt.Errorf("%w: zero now", ErrInvalidInput)
	}
	now = now.UTC()
	type dirtyRepo struct {
		name   string
		newest time.Time
	}
	capDur := time.Duration(p.MaxDelaySeconds) * time.Second
	var capAt time.Time
	seen := make(map[string]struct{}, len(repos))
	var dirty []dirtyRepo
	for _, r := range repos {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			return SettleResult{}, fmt.Errorf("%w: empty repo", ErrInvalidInput)
		}
		if _, dup := seen[name]; dup {
			return SettleResult{}, fmt.Errorf("%w: dup %q", ErrInvalidInput, name)
		}
		seen[name] = struct{}{}
		head := strings.TrimSpace(r.HeadSHA)
		if head == "" {
			return SettleResult{}, fmt.Errorf("%w: head %q", ErrInvalidInput, name)
		}
		if last := strings.TrimSpace(r.LastDeployedSHA); last != "" && head == last {
			continue
		}
		if r.OldestCommitAt.IsZero() || r.NewestCommitAt.IsZero() {
			return SettleResult{}, fmt.Errorf("%w: zero ts %q", ErrInvalidInput, name)
		}
		old, nw := r.OldestCommitAt.UTC(), r.NewestCommitAt.UTC()
		if nw.Before(old) {
			return SettleResult{}, fmt.Errorf("%w: order ts %q", ErrInvalidInput, name)
		}
		if old.After(now) {
			old = now
		}
		if nw.After(now) {
			nw = now
		}
		if capDur > 0 {
			if c := old.Add(capDur); capAt.IsZero() || c.Before(capAt) {
				capAt = c
			}
		}
		dirty = append(dirty, dirtyRepo{name, nw})
	}
	if p.SettleSeconds == 0 {
		return readySettle(false, "settle disabled"), nil
	}
	if len(dirty) == 0 {
		return readySettle(false, "no dirty repos"), nil
	}
	if capDur > 0 && !capAt.After(now) {
		return readySettle(true, "cap reached"), nil
	}

	settleDur := time.Duration(p.SettleSeconds) * time.Second
	var blocking []string
	var latest time.Time
	for _, d := range dirty {
		if readyAt := d.newest.Add(settleDur); readyAt.After(now) {
			blocking = append(blocking, d.name)
			if readyAt.After(latest) {
				latest = readyAt
			}
		}
	}
	if len(blocking) == 0 {
		return readySettle(false, "settled"), nil
	}
	slices.Sort(blocking)
	if capDur > 0 && capAt.Before(latest) {
		latest = capAt
	}
	return SettleResult{NotBefore: latest.UTC(), BlockingRepos: blocking, Reason: "waiting"}, nil
}

func EvaluateWindow(p WindowPolicy, now time.Time) (WindowResult, error) {
	if now.IsZero() {
		return WindowResult{}, fmt.Errorf("%w: zero now", ErrInvalidInput)
	}
	mode, loc, err := compileWindow(p)
	if err != nil {
		return WindowResult{}, err
	}
	if mode == WindowModeAlwaysOpen {
		return WindowResult{Open: true, Reason: "always open"}, nil
	}
	if isWindowOpen(mode, p.Ranges, now.In(loc)) {
		return WindowResult{Open: true, Reason: "window open"}, nil
	}
	start := now.UTC().Truncate(time.Minute).Add(time.Minute)
	for i := range maxWindowScanMinutes {
		cand := start.Add(time.Duration(i) * time.Minute)
		if isWindowOpen(mode, p.Ranges, cand.In(loc)) {
			return WindowResult{NextOpen: cand, Reason: "window closed"}, nil
		}
	}
	return WindowResult{}, fmt.Errorf("%w: always-closed window", ErrInvalidPolicy)
}

func SelectTargetCommit(p AncestorPolicy, in AncestorInput) (AncestorDecision, error) {
	if p.MaxSearchDepth < 0 || p.CIPendingLimitSeconds < 0 || p.CIPendingLimitSeconds > maxDurationSeconds {
		return AncestorDecision{}, fmt.Errorf("%w: ancestor bound", ErrInvalidPolicy)
	}
	if in.LastDeployedSHA != "" && !validSHA(in.LastDeployedSHA) {
		return AncestorDecision{}, fmt.Errorf("%w: last SHA", ErrInvalidInput)
	}
	if !validSHA(in.Head.SHA) || !in.Head.Verdict.Valid() {
		return AncestorDecision{}, fmt.Errorf("%w: head check", ErrInvalidInput)
	}
	seen := make(map[string]struct{}, len(in.FirstParentAncestors))
	for _, a := range in.FirstParentAncestors {
		if !validSHA(a.SHA) || !a.Verdict.Valid() {
			return AncestorDecision{}, fmt.Errorf("%w: ancestor check", ErrInvalidInput)
		}
		if _, dup := seen[a.SHA]; dup {
			return AncestorDecision{}, fmt.Errorf("%w: dup %s", ErrInvalidInput, a.SHA)
		}
		seen[a.SHA] = struct{}{}
	}
	ok, ref := contract.OutcomeOK, contract.OutcomeRefused
	if in.Head.SHA == in.LastDeployedSHA {
		return AncestorDecision{Outcome: ok, Reason: "at head"}, nil
	}
	if in.Head.HeldFailed {
		return AncestorDecision{Refuse: true, Outcome: ref, Reason: "held failed"}, nil
	}
	if in.Head.Verdict == contract.VerdictPass && !in.Head.Running {
		return AncestorDecision{SelectedSHA: in.Head.SHA, Outcome: ok, Reason: "head pass"}, nil
	}
	if in.Head.Running && in.Head.Verdict != contract.VerdictFail {
		for _, c := range in.FirstParentAncestors[:min(p.MaxSearchDepth, len(in.FirstParentAncestors))] {
			if in.LastDeployedSHA != "" && c.SHA == in.LastDeployedSHA {
				break
			}
			if c.SHA == in.Head.SHA || c.HeldFailed {
				continue
			}
			if c.Verdict == contract.VerdictPass && !c.Running {
				return AncestorDecision{SelectedSHA: c.SHA, AllowAncestor: true, Outcome: ok, Reason: "ancestor pass"}, nil
			}
		}
		lim := time.Duration(p.CIPendingLimitSeconds) * time.Second
		if p.CIPendingLimitSeconds == 0 || (!in.OldestUndeployedAt.IsZero() && !in.Now.IsZero() && in.Now.Sub(in.OldestUndeployedAt) <= lim) {
			return AncestorDecision{Defer: true, Outcome: ok, Reason: "ci running"}, nil
		}
		return AncestorDecision{Refuse: true, Outcome: ref, Reason: "ci limit"}, nil
	}
	return AncestorDecision{Refuse: true, Outcome: ref, Reason: "head fail"}, nil
}

func EvaluateAdmission(in AdmissionInput) (AdmissionDecision, error) {
	empty := AdmissionDecision{BlockingRepos: []string{}}
	effSettle, err := ValidateOverrides(in.Role, in.Settle, in.Overrides)
	if err != nil {
		if errors.Is(err, ErrOverrideForbidden) {
			return AdmissionDecision{Refuse: true, Outcome: contract.OutcomeRefused, BlockingRepos: []string{}, Reason: err.Error()}, err
		}
		return empty, err
	}
	if in.Now.IsZero() {
		return empty, fmt.Errorf("%w: zero now", ErrInvalidInput)
	}
	now, winRes := in.Now.UTC(), WindowResult{Open: true}
	if !in.Overrides.BypassWindow {
		if winRes, err = EvaluateWindow(in.Window, now); err != nil {
			return empty, err
		}
	}
	settleRes := readySettle(false, "")
	if !in.Overrides.BypassSettle {
		if settleRes, err = EvaluateSettle(effSettle, in.Repos, now); err != nil {
			return empty, err
		}
	}
	if !winRes.Open || !settleRes.Ready {
		var nb time.Time
		if !winRes.Open && winRes.NextOpen.After(nb) {
			nb = winRes.NextOpen
		}
		if !settleRes.Ready && settleRes.NotBefore.After(nb) {
			nb = settleRes.NotBefore
		}
		if !in.Overrides.BypassWindow {
			at, err := EvaluateWindow(in.Window, nb)
			if err != nil {
				return empty, err
			}
			if !at.Open {
				nb = at.NextOpen
			}
		}
		reason := settleRes.Reason
		if !winRes.Open && !settleRes.Ready {
			reason = "closed and unsettled"
		} else if !winRes.Open {
			reason = winRes.Reason
		}
		return AdmissionDecision{Defer: true, NotBefore: nb.UTC(), Outcome: contract.OutcomeOK, BlockingRepos: settleRes.BlockingRepos, Reason: reason}, nil
	}
	target := in.Target
	if target.Now.IsZero() {
		target.Now = now
	}
	sel, err := SelectTargetCommit(in.Ancestor, target)
	if err != nil {
		return empty, err
	}
	return AdmissionDecision{
		Admitted: sel.SelectedSHA != "", Defer: sel.Defer, Refuse: sel.Refuse,
		AllowAncestor: sel.AllowAncestor, CapTriggered: settleRes.CapTriggered,
		SelectedSHA: sel.SelectedSHA, Outcome: sel.Outcome,
		BlockingRepos: []string{}, Reason: sel.Reason,
	}, nil
}

func validateSettle(p SettlePolicy) error {
	if p.SettleSeconds < 0 || p.MaxDelaySeconds < 0 || p.SettleSeconds > maxDurationSeconds || p.MaxDelaySeconds > maxDurationSeconds {
		return fmt.Errorf("%w: settle bound out of range", ErrInvalidPolicy)
	}
	if p.MaxDelaySeconds > 0 && p.MaxDelaySeconds < p.SettleSeconds {
		return fmt.Errorf("%w: max_delay below settle", ErrInvalidPolicy)
	}
	return nil
}

func compileWindow(p WindowPolicy) (WindowMode, *time.Location, error) {
	mode := p.Mode
	if mode == "" {
		mode = WindowModeAlwaysOpen
	}
	switch mode {
	case WindowModeAlwaysOpen:
	case WindowModeBlackout, WindowModeAllow:
		if len(p.Ranges) == 0 {
			return "", nil, fmt.Errorf("%w: %s requires ranges", ErrInvalidPolicy, mode)
		}
	default:
		return "", nil, fmt.Errorf("%w: window mode %q", ErrInvalidPolicy, mode)
	}
	tz := strings.TrimSpace(p.Timezone)
	if tz == "" {
		tz = "UTC"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return "", nil, fmt.Errorf("%w: timezone %q", ErrInvalidPolicy, tz)
	}
	for _, r := range p.Ranges {
		if r.StartMinute < 0 || r.StartMinute > 1439 || r.EndMinute < 0 || r.EndMinute > 1440 || r.StartMinute == r.EndMinute {
			return "", nil, fmt.Errorf("%w: range %d..%d", ErrInvalidPolicy, r.StartMinute, r.EndMinute)
		}
		for _, d := range r.Days {
			if d < time.Sunday || d > time.Saturday {
				return "", nil, fmt.Errorf("%w: weekday %d", ErrInvalidPolicy, d)
			}
		}
	}
	return mode, loc, nil
}

func isWindowOpen(mode WindowMode, ranges []TimeRange, local time.Time) bool {
	wd, prev := local.Weekday(), (local.Weekday()+6)%7
	minOfDay := local.Hour()*60 + local.Minute()
	matched := false
	for _, r := range ranges {
		inDay := len(r.Days) == 0 || slices.Contains(r.Days, wd)
		inPrev := len(r.Days) == 0 || slices.Contains(r.Days, prev)
		if (r.StartMinute < r.EndMinute && inDay && minOfDay >= r.StartMinute && minOfDay < r.EndMinute) ||
			(r.StartMinute > r.EndMinute && ((inDay && minOfDay >= r.StartMinute) || (inPrev && minOfDay < r.EndMinute))) {
			matched = true
			break
		}
	}
	return matched == (mode == WindowModeAllow)
}

func validSHA(s string) bool {
	if len(s) != shaLen {
		return false
	}
	for i := range shaLen {
		if b := s[i]; !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}

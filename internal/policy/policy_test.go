package policy

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
)

func sha(c byte) string { return strings.Repeat(string(c), 40) }
func cc(c byte, v contract.Verdict, run, held bool) CommitCheck {
	return CommitCheck{SHA: sha(c), Verdict: v, Running: run, HeldFailed: held}
}
func rc(name string, l, h byte, old, nw time.Time) RepoChange {
	return RepoChange{name, sha(l), sha(h), old, nw}
}
func mustUTC(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return ts.UTC()
}

func TestValidateOverrides(t *testing.T) {
	var z SettlePolicy
	base := SettlePolicy{300, 900}
	low, zero, high, up, neg := 120, 0, 1200, 1500, -1
	for _, tc := range []struct {
		name    string
		role    CallerRole
		ov      Overrides
		want    SettlePolicy
		wantErr error
	}{
		{"agent none", RoleAgent, Overrides{}, base, nil},
		{"agent raise", RoleAgent, Overrides{SettleSeconds: &up, MaxDelaySeconds: &up}, SettlePolicy{1500, 1500}, nil},
		{"agent bypass settle", RoleAgent, Overrides{BypassSettle: true}, z, ErrOverrideForbidden},
		{"agent bypass window", RoleAgent, Overrides{BypassWindow: true}, z, ErrOverrideForbidden},
		{"agent shorten settle", RoleAgent, Overrides{SettleSeconds: &low}, z, ErrOverrideForbidden},
		{"agent shorten cap", RoleAgent, Overrides{MaxDelaySeconds: &low}, z, ErrOverrideForbidden},
		{"agent zero cap", RoleAgent, Overrides{MaxDelaySeconds: &zero}, z, ErrOverrideForbidden},
		{"agent settle>cap", RoleAgent, Overrides{SettleSeconds: &high}, z, ErrInvalidPolicy},
		{"op bypass+shorten", RoleOperator, Overrides{true, true, &low, &low}, SettlePolicy{120, 120}, nil},
		{"op negative", RoleOperator, Overrides{SettleSeconds: &neg}, z, ErrInvalidInput},
		{"op bad policy", RoleOperator, Overrides{SettleSeconds: &high}, z, ErrInvalidPolicy},
		{"bad role", CallerRole("bot"), Overrides{}, z, ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := ValidateOverrides(tc.role, base, tc.ov); !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && got != tc.want) {
				t.Fatalf("got (%+v, %v), want (%+v, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestEvaluateSettle(t *testing.T) {
	now, p := mustUTC(t, "2026-04-06T12:00:00Z"), SettlePolicy{300, 900}
	m := time.Minute
	got, err := EvaluateSettle(p, []RepoChange{rc("app", '0', '1', now.Add(-10*m), now.Add(-6*m)), rc("config", '2', '3', now.Add(-2*m), now.Add(-m))}, now)
	if err != nil || got.Ready || got.CapTriggered || !got.NotBefore.Equal(now.Add(4*m)) || !slices.Equal(got.BlockingRepos, []string{"config"}) {
		t.Fatalf("hold: %+v %v", got, err)
	}
	got, err = EvaluateSettle(p, []RepoChange{rc("app", '0', '1', now.Add(-15*m), now.Add(-m)), rc("config", '2', '3', now.Add(-2*m), now.Add(-10*time.Second))}, now)
	if err != nil || !got.Ready || !got.CapTriggered || got.BlockingRepos == nil || len(got.BlockingRepos) != 0 {
		t.Fatalf("cap lift: %+v %v", got, err)
	}
	if got, err = EvaluateSettle(p, []RepoChange{rc("app", '0', '1', now.Add(-14*m), now.Add(-10*time.Second))}, now); err != nil || got.Ready || !got.NotBefore.Equal(now.Add(m)) {
		t.Fatalf("cap nb: %+v %v", got, err)
	}
	if got, err = EvaluateSettle(p, []RepoChange{rc("app", '0', '1', now.Add(2*time.Hour), now.Add(3*time.Hour))}, now); err != nil || got.Ready || !got.NotBefore.Equal(now.Add(5*m)) {
		t.Fatalf("skew: %+v %v", got, err)
	}
	if got, err = EvaluateSettle(p, []RepoChange{{Name: "app", LastDeployedSHA: sha('0'), HeadSHA: sha('0')}}, now); err != nil || !got.Ready || got.BlockingRepos == nil {
		t.Fatalf("clean: %+v %v", got, err)
	}
	if _, err = EvaluateSettle(p, []RepoChange{{Name: "init", HeadSHA: sha('1')}}, now); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("init zero ts: %v", err)
	}
	if got, err = EvaluateSettle(p, []RepoChange{{Name: "init", HeadSHA: sha('1'), OldestCommitAt: now.Add(-m), NewestCommitAt: now.Add(-m)}}, now); err != nil || got.Ready || !got.NotBefore.Equal(now.Add(4*m)) || !slices.Equal(got.BlockingRepos, []string{"init"}) {
		t.Fatalf("init hold: %+v %v", got, err)
	}
	if _, err = EvaluateSettle(SettlePolicy{300, 100}, nil, now); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("bad policy: %v", err)
	}
	if _, err = EvaluateSettle(p, []RepoChange{{Name: "a", HeadSHA: sha('1')}, {Name: "a", HeadSHA: sha('2')}}, now); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("dup: %v", err)
	}
	if _, err = EvaluateSettle(p, []RepoChange{rc("a", '0', '1', now, now.Add(-m))}, now); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("reversed: %v", err)
	}
}

func TestEvaluateWindow(t *testing.T) {
	wk := []time.Weekday{time.Monday, time.Tuesday, time.Wednesday, time.Thursday, time.Friday}
	bo := WindowPolicy{"Europe/Warsaw", WindowModeBlackout, []TimeRange{{wk, 540, 1020}}}
	dst := WindowPolicy{"Europe/Warsaw", WindowModeBlackout, []TimeRange{{StartMinute: 60, EndMinute: 240}}}
	allow := WindowPolicy{"UTC", WindowModeAllow, []TimeRange{{[]time.Weekday{time.Monday}, 1320, 360}}}
	for _, tc := range []struct {
		name string
		p    WindowPolicy
		now  string
		open bool
		next string
	}{
		{"weekday bo", bo, "2026-04-06T08:30:00Z", false, "2026-04-06T15:00:00Z"},
		{"weekend open", bo, "2026-04-04T10:00:00Z", true, ""},
		{"dst spring", dst, "2026-03-29T00:30:00Z", false, "2026-03-29T02:00:00Z"},
		{"dst fall", dst, "2026-10-25T00:30:00Z", false, "2026-10-25T03:00:00Z"},
		{"overnight open", allow, "2026-04-07T02:00:00Z", true, ""},
		{"overnight next", allow, "2026-04-07T06:00:00Z", false, "2026-04-13T22:00:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EvaluateWindow(tc.p, mustUTC(t, tc.now))
			if err != nil || got.Open != tc.open || (tc.next != "" && !got.NextOpen.Equal(mustUTC(t, tc.next))) {
				t.Fatalf("got %+v %v", got, err)
			}
		})
	}
	if _, err := EvaluateWindow(WindowPolicy{Timezone: "Invalid/Zone"}, mustUTC(t, "2026-04-06T12:00:00Z")); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("bad tz: %v", err)
	}
	if _, err := EvaluateWindow(WindowPolicy{Mode: WindowModeBlackout, Ranges: []TimeRange{{EndMinute: 1440}}}, mustUTC(t, "2026-04-06T12:00:00Z")); !errors.Is(err, ErrInvalidPolicy) {
		t.Fatalf("closed: %v", err)
	}
}

func TestSelectTargetCommit(t *testing.T) {
	var z time.Time
	pass, nr, fail := contract.VerdictPass, contract.VerdictNotRun, contract.VerdictFail
	now, p := mustUTC(t, "2026-04-06T12:00:00Z"), AncestorPolicy{2, 600}
	run := cc('9', nr, true, false)
	got, err := SelectTargetCommit(p, AncestorInput{sha('1'), run, []CommitCheck{cc('8', pass, false, true), cc('7', pass, false, false)}, z, now})
	if err != nil || !got.AllowAncestor || got.SelectedSHA != sha('7') || got.Outcome != contract.OutcomeOK {
		t.Fatalf("ancestor: %+v %v", got, err)
	}
	got, err = SelectTargetCommit(p, AncestorInput{sha('1'), run, []CommitCheck{cc('8', nr, true, false), cc('7', fail, false, false), cc('6', pass, false, false)}, now.Add(-5 * time.Minute), now})
	if err != nil || !got.Defer || got.SelectedSHA != "" || got.Outcome != contract.OutcomeOK {
		t.Fatalf("defer: %+v %v", got, err)
	}
	if got, err = SelectTargetCommit(p, AncestorInput{sha('1'), run, nil, now.Add(-11 * time.Minute), now}); err != nil || !got.Refuse || got.Outcome != contract.OutcomeRefused {
		t.Fatalf("limit: %+v %v", got, err)
	}
	green := []CommitCheck{cc('7', pass, false, false)}
	for _, h := range []CommitCheck{cc('9', pass, false, true), cc('9', fail, false, false), cc('9', fail, true, false)} {
		if got, err = SelectTargetCommit(p, AncestorInput{sha('1'), h, green, z, now}); err != nil || !got.Refuse || got.Outcome != contract.OutcomeRefused {
			t.Fatalf("refuse %+v: %+v %v", h, got, err)
		}
	}
	if got, err = SelectTargetCommit(p, AncestorInput{sha('9'), cc('9', pass, false, false), nil, z, z}); err != nil || got.SelectedSHA != "" || got.Refuse || got.Defer || got.Outcome != contract.OutcomeOK {
		t.Fatalf("at head: %+v %v", got, err)
	}
	if _, err = SelectTargetCommit(p, AncestorInput{sha('1'), run, []CommitCheck{cc('7', pass, false, false), cc('7', pass, false, false)}, z, z}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("dup: %v", err)
	}
	bd := []CommitCheck{cc('8', nr, true, false), cc('5', pass, false, false), cc('4', pass, false, false)}
	bp := AncestorPolicy{5, 600}
	if got, err = SelectTargetCommit(bp, AncestorInput{sha('5'), run, bd, now.Add(-5 * time.Minute), now}); err != nil || !got.Defer || got.SelectedSHA != "" || got.Outcome != contract.OutcomeOK {
		t.Fatalf("boundary defer: %+v %v", got, err)
	}
	if got, err = SelectTargetCommit(bp, AncestorInput{sha('5'), run, bd, now.Add(-11 * time.Minute), now}); err != nil || !got.Refuse || got.SelectedSHA != "" || got.Outcome != contract.OutcomeRefused {
		t.Fatalf("boundary refuse: %+v %v", got, err)
	}
}

func TestEvaluateAdmission(t *testing.T) {
	wk := []time.Weekday{time.Monday, time.Tuesday, time.Wednesday, time.Thursday, time.Friday}
	bo := WindowPolicy{"Europe/Warsaw", WindowModeBlackout, []TimeRange{{wk, 540, 1020}}}
	settle, anc, pass := SettlePolicy{1800, 3600}, AncestorPolicy{2, 600}, contract.VerdictPass
	adm := func(now time.Time, ov Overrides, repos []RepoChange, head CommitCheck, hist []CommitCheck) (AdmissionDecision, error) {
		return EvaluateAdmission(AdmissionInput{RoleAgent, ov, settle, repos, bo, anc, AncestorInput{sha('1'), head, hist, time.Time{}, time.Time{}}, now})
	}

	now := mustUTC(t, "2026-04-06T06:50:00Z")
	got, err := adm(now, Overrides{}, []RepoChange{rc("app", '1', '2', now, now)}, cc('2', pass, false, false), nil)
	if err != nil || !got.Defer || got.Admitted || !got.NotBefore.Equal(mustUTC(t, "2026-04-06T15:00:00Z")) || got.Outcome != contract.OutcomeOK || !slices.Equal(got.BlockingRepos, []string{"app"}) {
		t.Fatalf("advance: %+v %v", got, err)
	}
	now = mustUTC(t, "2026-04-06T18:00:00Z")
	if got, err = adm(now, Overrides{BypassWindow: true}, nil, cc('2', pass, false, false), nil); !errors.Is(err, ErrOverrideForbidden) || !got.Refuse || got.Outcome != contract.OutcomeRefused {
		t.Fatalf("forbidden: %+v %v", got, err)
	}
	settled := []RepoChange{rc("app", '1', '3', now.Add(-time.Hour), now.Add(-time.Hour))}
	if got, err = adm(now, Overrides{}, settled, cc('3', pass, false, false), nil); err != nil || !got.Admitted || got.AllowAncestor || !got.CapTriggered || got.SelectedSHA != sha('3') || got.BlockingRepos == nil {
		t.Fatalf("head: %+v %v", got, err)
	}
	if got, err = adm(now, Overrides{}, settled, cc('3', contract.VerdictNotRun, true, false), []CommitCheck{cc('2', pass, false, false)}); err != nil || !got.Admitted || !got.AllowAncestor || got.SelectedSHA != sha('2') {
		t.Fatalf("ancestor: %+v %v", got, err)
	}
}

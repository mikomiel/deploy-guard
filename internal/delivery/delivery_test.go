package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/delivery"
)

type staticProvider struct {
	targets map[string]delivery.TargetStatus
	err     error
}

func (p staticProvider) Targets(context.Context) (map[string]delivery.TargetStatus, error) {
	if p.err != nil {
		return nil, p.err
	}
	return p.targets, nil
}

func boolPtr(v bool) *bool { return &v }
func strPtr(v string) *string {
	return &v
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(
		os.Environ(),
		"GIT_AUTHOR_NAME=Test Author",
		"GIT_AUTHOR_EMAIL=test@example.test",
		"GIT_COMMITTER_NAME=Test Author",
		"GIT_COMMITTER_EMAIL=test@example.test",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func initTestRepo(t *testing.T) (repoDir, baseSHA, headSHA, sideSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	runGit(t, repoDir, "init", "-b", "main")

	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(repoDir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("file.txt", "one\n")
	runGit(t, repoDir, "add", "file.txt")
	runGit(t, repoDir, "-c", "commit.gpgsign=false", "commit", "-m", "base")
	baseSHA = runGit(t, repoDir, "rev-parse", "HEAD")

	write("file.txt", "two\n")
	runGit(t, repoDir, "add", "file.txt")
	runGit(t, repoDir, "-c", "commit.gpgsign=false", "commit", "-m", "head")
	headSHA = runGit(t, repoDir, "rev-parse", "HEAD")

	runGit(t, repoDir, "checkout", "-b", "side", baseSHA)
	write("side.txt", "side\n")
	runGit(t, repoDir, "add", "side.txt")
	runGit(t, repoDir, "-c", "commit.gpgsign=false", "commit", "-m", "side")
	sideSHA = runGit(t, repoDir, "rev-parse", "HEAD")

	runGit(t, repoDir, "checkout", "main")
	return repoDir, baseSHA, headSHA, sideSHA
}

func TestParseContains(t *testing.T) {
	shaA := strings.Repeat("a", 40)
	shaB := strings.Repeat("b", 40)
	many := make([]string, delivery.ContainsLimit+1)
	for i := range many {
		many[i] = shaA
	}
	tests := []struct {
		name    string
		values  []string
		want    []string
		wantErr bool
	}{
		{name: "absent", values: nil, want: nil},
		{name: "single", values: []string{shaA}, want: []string{shaA}},
		{name: "dedup_and_sort", values: []string{shaB + "," + shaA + "," + shaB}, want: []string{shaA, shaB}},
		{name: "duplicate_query_param", values: []string{shaA, shaB}, wantErr: true},
		{name: "empty_element", values: []string{shaA + ","}, wantErr: true},
		{name: "uppercase_hex", values: []string{strings.Repeat("A", 40)}, wantErr: true},
		{name: "short_hex", values: []string{strings.Repeat("a", 39)}, wantErr: true},
		{name: "over_limit", values: []string{strings.Join(many, ",")}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := delivery.ParseContains(tc.values)
			if tc.wantErr {
				if !errors.Is(err, delivery.ErrInvalidContains) {
					t.Fatalf("ParseContains(%v) err = %v, want ErrInvalidContains", tc.values, err)
				}
				return
			}
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("ParseContains(%v) = (%v, %v), want (%v, nil)", tc.values, got, err, tc.want)
			}
		})
	}
}

func TestCheckContainment(t *testing.T) {
	repoDir, baseSHA, headSHA, sideSHA := initTestRepo(t)
	missingSHA := strings.Repeat("f", 40)
	ctx := context.Background()

	t.Run("full_repo", func(t *testing.T) {
		got := delivery.CheckContainment(ctx, repoDir, headSHA, []string{baseSHA, headSHA, sideSHA, missingSHA}, 5*time.Second)
		want := map[string]delivery.ContainmentAnswer{
			baseSHA:    delivery.ContainmentContained,
			headSHA:    delivery.ContainmentContained,
			sideSHA:    delivery.ContainmentNotContained,
			missingSHA: delivery.ContainmentUnavailable,
		}
		for sha, wantAns := range want {
			if got[sha] != wantAns {
				t.Fatalf("commit %s = %q, want %q", sha, got[sha], wantAns)
			}
		}
	})

	t.Run("shallow_clone_marks_exit_1_unavailable", func(t *testing.T) {
		shallowDir := filepath.Join(t.TempDir(), "shallow")
		runGit(t, t.TempDir(), "-c", "protocol.file.allow=always", "clone", "--depth", "1", "file://"+repoDir, shallowDir)
		got := delivery.CheckContainment(ctx, shallowDir, headSHA, []string{headSHA, baseSHA, sideSHA}, 5*time.Second)
		if got[headSHA] != delivery.ContainmentContained {
			t.Fatalf("shallow head = %q, want contained", got[headSHA])
		}
		if got[baseSHA] != delivery.ContainmentUnavailable || got[sideSHA] != delivery.ContainmentUnavailable {
			t.Fatalf("shallow non-head answers = (%q, %q), want unavailable", got[baseSHA], got[sideSHA])
		}
	})

	t.Run("invalid_inputs_and_canceled_ctx", func(t *testing.T) {
		if got := delivery.CheckContainment(ctx, repoDir, headSHA, nil, time.Second); got == nil || len(got) != 0 {
			t.Fatalf("empty commits = %#v, want empty non-nil map", got)
		}
		got := delivery.CheckContainment(ctx, "relative/path", headSHA, []string{baseSHA}, time.Second)
		if got[baseSHA] != delivery.ContainmentUnavailable {
			t.Fatalf("relative path = %q, want unavailable", got[baseSHA])
		}
		got = delivery.CheckContainment(ctx, filepath.Join(t.TempDir(), "missing"), headSHA, []string{baseSHA}, time.Second)
		if got[baseSHA] != delivery.ContainmentUnavailable {
			t.Fatalf("missing dir = %q, want unavailable", got[baseSHA])
		}
		got = delivery.CheckContainment(ctx, repoDir, "not-a-sha", []string{baseSHA}, time.Second)
		if got[baseSHA] != delivery.ContainmentUnavailable {
			t.Fatalf("invalid ref = %q, want unavailable", got[baseSHA])
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		got = delivery.CheckContainment(canceled, repoDir, headSHA, []string{baseSHA}, time.Second)
		if got[baseSHA] != delivery.ContainmentUnavailable {
			t.Fatalf("canceled ctx = %q, want unavailable", got[baseSHA])
		}
	})
}

func TestBuilderMarshalAndValidate(t *testing.T) {
	repoDir, baseSHA, headSHA, sideSHA := initTestRepo(t)
	now := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	waiting := delivery.WaitingIncompleteHosts

	builder, err := delivery.NewBuilder(delivery.BuilderConfig{
		Provider: staticProvider{
			targets: map[string]delivery.TargetStatus{
				"service-a": {
					ReadState: delivery.ReadStateOK,
					Releases: map[string]delivery.ReleaseStatus{
						"app": {Ref: strPtr(headSHA)},
					},
					WaitingReason: &waiting,
					Automation: delivery.AutomationState{
						Mode:         delivery.AutomationAutomatic,
						TimerEnabled: boolPtr(true),
						TimerActive:  boolPtr(true),
					},
					ActiveRef:       headSHA,
					IncompleteHosts: []string{"host-2.example.test"},
					OwedEffects:     []string{"effect-reindex"},
				},
				"service-b": {
					ReadState: delivery.ReadStateUnknown,
					Releases: map[string]delivery.ReleaseStatus{
						"service-b": {},
					},
					Automation: delivery.AutomationState{
						Mode:         delivery.AutomationManual,
						TimerEnabled: boolPtr(false),
						TimerActive:  boolPtr(false),
					},
				},
			},
		},
		RetainedSources: []delivery.RetainedSource{
			{Target: "service-a", Artifact: "app", Dir: repoDir},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	// Empty contains still attaches {"contains":{}} on retained sources.
	emptyDoc, err := builder.Build(context.Background(), nil)
	if err != nil {
		t.Fatalf("Build(nil): %v", err)
	}
	if !emptyDoc.OK {
		t.Fatalf("expected ok=true, got false: %+v", emptyDoc)
	}
	if err := delivery.ValidateDocument(emptyDoc, now); err != nil {
		t.Fatalf("ValidateDocument(empty): %v", err)
	}
	raw, err := delivery.MarshalDocument(emptyDoc)
	if err != nil {
		t.Fatalf("MarshalDocument: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	targets := decoded["targets"].(map[string]any)
	svcA := targets["service-a"].(map[string]any)
	for _, key := range []string{"detail", "pending", "last_attempt"} {
		v, ok := svcA[key]
		if !ok || v != nil {
			t.Fatalf("service-a.%s = (%v, %t), want explicit JSON null", key, v, ok)
		}
	}
	if svcA["active_ref"] != headSHA {
		t.Fatalf("service-a.active_ref = %v, want %s", svcA["active_ref"], headSHA)
	}
	svcB := targets["service-b"].(map[string]any)
	for _, key := range []string{"active_ref", "incomplete_hosts", "owed_effects"} {
		if _, present := svcB[key]; present {
			t.Fatalf("service-b.%s should be omitted when empty", key)
		}
	}
	appRel := svcA["releases"].(map[string]any)["app"].(map[string]any)
	if _, ok := appRel["containment"]; !ok {
		t.Fatalf("expected containment object for retained source with empty contains")
	}

	// Non-empty contains answers accurately.
	doc, err := builder.Build(context.Background(), []string{baseSHA, sideSHA})
	if err != nil {
		t.Fatalf("Build(contains): %v", err)
	}
	got := doc.Targets["service-a"].Releases["app"].Containment.Contains
	if got[baseSHA] != delivery.ContainmentContained || got[sideSHA] != delivery.ContainmentNotContained {
		t.Fatalf("containment = %+v", got)
	}

	// Invalid provider target row fails closed to read_state=error and ok=false.
	badBuilder, err := delivery.NewBuilder(delivery.BuilderConfig{
		Provider: staticProvider{
			targets: map[string]delivery.TargetStatus{
				"service-a": {
					ReadState: delivery.ReadStateOK,
					Releases:  map[string]delivery.ReleaseStatus{"app": {}},
					Automation: delivery.AutomationState{
						Mode:         delivery.AutomationAutomatic,
						TimerEnabled: boolPtr(false),
						TimerActive:  boolPtr(true),
					},
				},
			},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewBuilder(bad): %v", err)
	}
	badDoc, err := badBuilder.Build(context.Background(), nil)
	if err != nil {
		t.Fatalf("Build(bad): %v", err)
	}
	if badDoc.OK || badDoc.Targets["service-a"].ReadState != delivery.ReadStateError {
		t.Fatalf("badDoc = %+v, want ok=false and read_state=error", badDoc)
	}
	if err := delivery.ValidateDocument(badDoc, now); err != nil {
		t.Fatalf("ValidateDocument(badDoc): %v", err)
	}

	// ValidateDocument rejects stale timestamps and ok=true with unknown automation.
	stale := emptyDoc
	if err := delivery.ValidateDocument(stale, now.Add(3*time.Minute)); !errors.Is(err, delivery.ErrInvalidDocument) {
		t.Fatalf("stale ValidateDocument err = %v, want ErrInvalidDocument", err)
	}
	inconsistent := delivery.Document{
		Schema:      delivery.SchemaVersion,
		GeneratedAt: now.Format(time.RFC3339),
		OK:          true,
		Targets: map[string]delivery.TargetStatus{
			"service-a": {
				ReadState:  delivery.ReadStateOK,
				Releases:   map[string]delivery.ReleaseStatus{},
				Automation: delivery.AutomationState{Mode: delivery.AutomationUnknown},
			},
		},
	}
	if err := delivery.ValidateDocument(inconsistent, now); !errors.Is(err, delivery.ErrInvalidDocument) {
		t.Fatalf("inconsistent ValidateDocument err = %v, want ErrInvalidDocument", err)
	}
}

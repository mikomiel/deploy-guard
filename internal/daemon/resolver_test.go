package daemon_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/driver"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/synthetic"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestSyntheticDriverHelper(t *testing.T) {
	if os.Getenv("DEPLOY_GUARD_SYNTH_HELPER") != "1" {
		return
	}
	os.Exit(synthetic.Run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func testSynthResolver(t *testing.T, extraAllowed ...string) (*daemon.ConfigResolver, string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	allowed := append([]string{"DEPLOY_GUARD_SYNTH_HELPER", "SYNTH_MODE", "SYNTH_ENV_ECHO", "SYNTH_LOG_FILE"}, extraAllowed...)
	r, err := daemon.NewConfigResolver([]config.TargetConfig{{
		Name:          "svc-synth",
		Mode:          config.TargetModeExecute,
		DriverCommand: exe,
		DriverArgs:    []string{"-test.run=^TestSyntheticDriverHelper$"},
		AllowedEnv:    allowed,
		Resources:     []string{"host:app-01.example.test"},
	}})
	if err != nil {
		t.Fatalf("NewConfigResolver: %v", err)
	}
	return r, exe
}

func TestConfigResolverValidationAndUnknownTargetEnqueue(t *testing.T) {
	if _, err := daemon.NewConfigResolver([]config.TargetConfig{{
		Name:          "bad",
		DriverCommand: "relative/driver",
		Resources:     []string{"host:a.example.test"},
	}}); !errors.Is(err, daemon.ErrInvalidConfig) {
		t.Fatalf("relative DriverCommand err = %v, want ErrInvalidConfig", err)
	}

	resolver, _ := testSynthResolver(t)
	ctx := context.Background()
	dir := t.TempDir()
	w, err := wal.Open(filepath.Join(dir, "q.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	st, err := store.OpenSQLite(ctx, filepath.Join(dir, "q.sqlite"), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	coord, err := daemon.New(daemon.Config{
		Store:    st,
		WAL:      w,
		Backend:  newFakeBackend(),
		Resolver: resolver,
		Observer: resolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := coord.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "k1", Operation: "deploy", TargetKey: "svc-missing",
		Class: contract.ClassDeploy, Resources: []string{"host:x.example.test"}, Now: time.Now().UTC(),
	}); !errors.Is(err, daemon.ErrUnknownTarget) {
		t.Fatalf("Enqueue unknown target err = %v, want ErrUnknownTarget", err)
	}
	if q, err := st.ListQueue(ctx); err != nil || len(q) != 0 {
		t.Fatalf("queue after refused enqueue = (%+v, %v), want empty", q, err)
	}
	if got := w.Events(); len(got) != 0 {
		t.Fatalf("wal events after refused enqueue = %d, want 0", len(got))
	}
}

func TestConfigResolverEnvIsolationAndSyntheticVerbs(t *testing.T) {
	t.Setenv("DEPLOY_GUARD_SYNTH_HELPER", "1")
	t.Setenv("DAEMON_SECRET_TOKEN", "do-not-leak")
	t.Setenv("ALLOWED_APP_FLAG", "visible")
	t.Setenv("SYNTH_LOG_FILE", filepath.Join(t.TempDir(), "calls.jsonl"))

	resolver, _ := testSynthResolver(t, "ALLOWED_APP_FLAG")
	ctx := context.Background()

	// Resolve sets absolute command, canonical resources, ref pin, and allowlisted env only.
	spec, err := resolver.Resolve(ctx, store.Request{
		ID: "req-1", Operation: "deploy", TargetKey: "svc-synth", DeployRef: "sha-123",
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !slices.Equal(spec.DriverReq.Resources, []string{"host:app-01.example.test"}) {
		t.Fatalf("Resources = %v", spec.DriverReq.Resources)
	}
	if spec.DriverReq.Pins["ref"] != "sha-123" {
		t.Fatalf("Pins = %v, want ref=sha-123", spec.DriverReq.Pins)
	}
	for _, entry := range spec.Exec.Env {
		if strings.HasPrefix(entry, "DAEMON_SECRET_TOKEN=") {
			t.Fatalf("secret env leaked into ExecSpec.Env: %s", entry)
		}
	}

	d, err := resolver.ExecDriverFor("svc-synth")
	if err != nil {
		t.Fatal(err)
	}
	baseReq := driver.Request{
		Protocol: driver.ProtocolVersion, RequestID: "req-1", Operation: "deploy",
		Target: "svc-synth", Resources: []string{"host:app-01.example.test"},
	}

	t.Run("strips secret and passes allowed env", func(t *testing.T) {
		t.Setenv("SYNTH_MODE", "ok")
		t.Setenv("SYNTH_ENV_ECHO", "DAEMON_SECRET_TOKEN")
		d2, err := resolver.ExecDriverFor("svc-synth")
		if err != nil {
			t.Fatal(err)
		}
		resp, err := d2.Plan(ctx, baseReq)
		if err != nil || !strings.Contains(resp.Summary, "set=false") || strings.Contains(resp.Summary, "do-not-leak") {
			t.Fatalf("Plan secret check = (%+v, %v)", resp, err)
		}
		t.Setenv("SYNTH_ENV_ECHO", "ALLOWED_APP_FLAG")
		d3, err := resolver.ExecDriverFor("svc-synth")
		if err != nil {
			t.Fatal(err)
		}
		resp, err = d3.Plan(ctx, baseReq)
		if err != nil || !strings.Contains(resp.Summary, "ALLOWED_APP_FLAG=visible(set=true)") || len(resp.Stages) != 1 {
			t.Fatalf("Plan allowed check = (%+v, %v)", resp, err)
		}
	})

	t.Run("refusal and failure", func(t *testing.T) {
		t.Setenv("SYNTH_ENV_ECHO", "")
		t.Setenv("SYNTH_MODE", "refuse_busy")
		dr, _ := resolver.ExecDriverFor("svc-synth")
		resp, err := dr.Run(ctx, baseReq)
		if err != nil || resp.Outcome != contract.OutcomeRefused || resp.Contention != contract.ContentionBusyRetryable {
			t.Fatalf("refuse_busy = (%+v, %v)", resp, err)
		}
		t.Setenv("SYNTH_MODE", "fail")
		df, _ := resolver.ExecDriverFor("svc-synth")
		resp, err = df.Run(ctx, baseReq)
		if err != nil || resp.Outcome != contract.OutcomeOK || resp.State != contract.StateFailed {
			t.Fatalf("fail = (%+v, %v)", resp, err)
		}
	})

	t.Run("observe verbs and unknown target", func(t *testing.T) {
		t.Setenv("SYNTH_MODE", "observed_running")
		resp, err := resolver.Observe(ctx, baseReq)
		if err != nil || resp.Observed == nil || !resp.Observed.Alive || resp.Observed.State != contract.StateRunning {
			t.Fatalf("Observe(running) = (%+v, %v)", resp, err)
		}
		bad := baseReq
		bad.Target = "unknown"
		if _, err := resolver.Observe(ctx, bad); !errors.Is(err, daemon.ErrUnknownTarget) {
			t.Fatalf("Observe(unknown) err = %v, want ErrUnknownTarget", err)
		}
	})

	t.Run("interrupted driver", func(t *testing.T) {
		t.Setenv("SYNTH_MODE", "hang")
		dh, _ := resolver.ExecDriverFor("svc-synth")
		hangCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		if _, err := dh.Run(hangCtx, baseReq); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("hang err = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("empty plan and stop", func(t *testing.T) {
		t.Setenv("SYNTH_MODE", "empty_plan")
		de, _ := resolver.ExecDriverFor("svc-synth")
		resp, err := de.Plan(ctx, baseReq)
		if err != nil || len(resp.Stages) != 0 {
			t.Fatalf("empty_plan = (%+v, %v)", resp, err)
		}
		if stopResp, err := d.Stop(ctx, baseReq); err != nil || stopResp.State != contract.StateCanceled {
			t.Fatalf("stop = (%+v, %v)", stopResp, err)
		}
	})
}

var _ = scope.ExecSpec{}

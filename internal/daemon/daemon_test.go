package daemon_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/scope"
	"github.com/mikomiel/deploy-guard/internal/store"
	"github.com/mikomiel/deploy-guard/internal/wal"
)

func TestDaemonSupervisorHelper(t *testing.T) {
	if os.Getenv("DEPLOY_GUARD_SUP_HELPER") != "1" {
		return
	}
	if err := scope.RunSupervisor(os.Args[len(os.Args)-1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func writeDaemonConfig(t *testing.T, dir, exe, targetCmd string, targetArgs, allowedEnv []string) string {
	t.Helper()
	cfgPath := filepath.Join(dir, "deploy-guard.toml")
	stateDir := filepath.Join(dir, "state")
	walPath := filepath.Join(stateDir, "wal", "events.jsonl")
	dbPath := filepath.Join(stateDir, "state.db")
	formatSlice := func(items []string) string {
		parts := make([]string, len(items))
		for i, s := range items {
			parts[i] = fmt.Sprintf("%q", s)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	raw := fmt.Sprintf(`
version = 1
state_dir = %q
wal_path = %q

[store]
driver = "sqlite"
sqlite_path = %q

[[targets]]
name = "svc-synth"
driver_command = %q
driver_args = %s
allowed_env = %s
resources = ["host:app-01.example.test"]
`, stateDir, walPath, dbPath, targetCmd, formatSlice(targetArgs), formatSlice(allowedEnv))
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = exe
	return cfgPath
}

func TestRunDaemonInvalidConfigCreatesNoState(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "must-not-exist")
	cfgPath := filepath.Join(dir, "bad.toml")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf("version = 99\nstate_dir = %q\n", stateDir)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := daemon.RunDaemon(context.Background(), daemon.RunOptions{ConfigPath: cfgPath}); err == nil {
		t.Fatal("expected error for invalid config")
	}
	if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state_dir created on invalid config: err=%v", err)
	}
}

func TestRunDaemonLockAndReattachOnRestart(t *testing.T) {
	t.Setenv("DEPLOY_GUARD_SUP_HELPER", "1")
	t.Setenv("DEPLOY_GUARD_SYNTH_HELPER", "1")
	t.Setenv("SYNTH_MODE", "ok")
	t.Setenv("SYNTH_DELAY_MS", "800")

	dir := t.TempDir()
	logFile := filepath.Join(dir, "calls.jsonl")
	t.Setenv("SYNTH_LOG_FILE", logFile)

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := writeDaemonConfig(
		t, dir, exe, exe,
		[]string{"-test.run=^TestSyntheticDriverHelper$"},
		[]string{"DEPLOY_GUARD_SYNTH_HELPER", "SYNTH_MODE", "SYNTH_DELAY_MS", "SYNTH_LOG_FILE"},
	)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	startedCh := make(chan string, 1)
	done1 := make(chan error, 1)
	go func() {
		done1 <- daemon.RunDaemon(ctx1, daemon.RunOptions{
			ConfigPath:        cfgPath,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
			SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
			Backend:           scope.BackendProcessGroup,
			PollInterval:      25 * time.Millisecond,
			Logger:            logger,
			OnReady: func(_ context.Context, _ config.Config, coord *daemon.Coordinator, _ *store.Store, _ *wal.Log, _ *daemon.ConfigResolver) error {
				// Second daemon on the same state_dir must fail with ErrDaemonLocked.
				if err := daemon.RunDaemon(context.Background(), daemon.RunOptions{
					ConfigPath:        cfgPath,
					SupervisorCommand: exe,
					SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
					SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
					Backend:           scope.BackendProcessGroup,
				}); !errors.Is(err, daemon.ErrDaemonLocked) {
					return fmt.Errorf("second daemon err = %v, want ErrDaemonLocked", err)
				}
				res, err := coord.Enqueue(context.Background(), store.EnqueueInput{
					CallerID:       "c1",
					IdempotencyKey: "k1",
					Operation:      "deploy",
					TargetKey:      "svc-synth",
					DeployRef:      "ref-1",
					Class:          contract.ClassDeploy,
					Resources:      []string{"host:app-01.example.test"},
					Now:            time.Now().UTC(),
				})
				if err != nil {
					return err
				}
				ch, unsub := coord.Subscribe(res.Request.ID)
				go func() {
					defer unsub()
					for ev := range ch {
						if ev.Kind == daemon.EventStarted {
							startedCh <- res.Request.ID
							return
						}
					}
				}()
				return nil
			},
		})
	}()

	var reqID string
	select {
	case reqID = <-startedCh:
	case err := <-done1:
		t.Fatalf("first daemon exited before start: %v\nlogs:\n%s", err, logBuf.String())
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for EventStarted\nlogs:\n%s", logBuf.String())
	}

	// Stop the first daemon while the detached scope is still running.
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first daemon shutdown err = %v, want nil", err)
	}

	// Restart daemon: it must reattach and finish reqID without launching a second run.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	finishedCh := make(chan struct{}, 1)
	done2 := make(chan error, 1)
	go func() {
		done2 <- daemon.RunDaemon(ctx2, daemon.RunOptions{
			ConfigPath:        cfgPath,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
			SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
			Backend:           scope.BackendProcessGroup,
			PollInterval:      25 * time.Millisecond,
			Logger:            logger,
			OnReady: func(_ context.Context, _ config.Config, coord *daemon.Coordinator, st *store.Store, _ *wal.Log, _ *daemon.ConfigResolver) error {
				ch, unsub := coord.Subscribe(reqID)
				go func() {
					defer unsub()
					for ev := range ch {
						if ev.Kind == daemon.EventCompleted && ev.State == contract.StateSucceeded {
							finishedCh <- struct{}{}
							return
						}
					}
					if got, err := st.Get(context.Background(), reqID); err == nil && got.State == contract.StateSucceeded {
						finishedCh <- struct{}{}
					}
				}()
				return nil
			},
		})
	}()

	select {
	case <-finishedCh:
	case err := <-done2:
		t.Fatalf("second daemon exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for reattached completion")
	}
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("second daemon shutdown err = %v, want nil", err)
	}

	rawLog, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read synth log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
	runCount := 0
	for _, line := range lines {
		if strings.Contains(line, `"verb":"run"`) {
			runCount++
		}
	}
	if runCount != 1 {
		t.Fatalf("synthetic driver run count = %d, want 1 (log: %s)", runCount, string(rawLog))
	}
	if !strings.Contains(logBuf.String(), `"event":"reattached"`) {
		t.Fatalf("expected structured reattached event in logs, got:\n%s", logBuf.String())
	}
}

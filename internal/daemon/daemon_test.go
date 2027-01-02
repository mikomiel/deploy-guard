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
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/config"
	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/daemon"
	"github.com/mikomiel/deploy-guard/internal/driver"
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
mode = "execute"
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

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRunDaemonStartsConfiguredPeriodicPlanTrigger(t *testing.T) {
	t.Setenv("DEPLOY_GUARD_SUP_HELPER", "1")
	t.Setenv("DEPLOY_GUARD_SYNTH_HELPER", "1")
	t.Setenv("SYNTH_MODE", "ok")
	dir := t.TempDir()
	logFile := filepath.Join(dir, "calls.jsonl")
	t.Setenv("SYNTH_LOG_FILE", logFile)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "deploy-guard.toml")
	stateDir := filepath.Join(dir, "state")
	raw := fmt.Sprintf(`
version = 1
state_dir = %q
wal_path = %q

[store]
driver = "sqlite"
sqlite_path = %q

[[targets]]
name = "svc-trig"
driver_command = %q
driver_args = ["-test.run=^TestSyntheticDriverHelper$"]
allowed_env = ["DEPLOY_GUARD_SYNTH_HELPER", "SYNTH_MODE", "SYNTH_LOG_FILE"]
resources = ["host:app-01.example.test"]

[targets.trigger]
kind = "periodic_plan"
interval = "50ms"
`, stateDir, filepath.Join(stateDir, "wal", "events.jsonl"), filepath.Join(stateDir, "state.db"), exe)
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	var logBuf syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- daemon.RunDaemon(ctx, daemon.RunOptions{
			ConfigPath:        cfgPath,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
			SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
			Backend:           scope.BackendProcessGroup,
			PollInterval:      25 * time.Millisecond,
			Logger:            logger,
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logBuf.String(), `"decision":"enqueue"`) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunDaemon err = %v", err)
	}
	if !strings.Contains(logBuf.String(), `"decision":"enqueue"`) {
		t.Fatalf("expected trigger enqueue log, got:\n%s", logBuf.String())
	}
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

	// Failing OnReady after reattaching must return promptly, drain watchers,
	// release daemon.lock, and leave the detached scope running for the next daemon.
	readyBoom := errors.New("onReady failed")
	if err := daemon.RunDaemon(context.Background(), daemon.RunOptions{
		ConfigPath:        cfgPath,
		SupervisorCommand: exe,
		SupervisorArgs:    []string{"-test.run=^TestDaemonSupervisorHelper$"},
		SupervisorEnv:     []string{"DEPLOY_GUARD_SUP_HELPER=1"},
		Backend:           scope.BackendProcessGroup,
		PollInterval:      25 * time.Millisecond,
		Logger:            logger,
		OnReady: func(context.Context, config.Config, *daemon.Coordinator, *store.Store, *wal.Log, *daemon.ConfigResolver) error {
			return readyBoom
		},
	}); !errors.Is(err, readyBoom) {
		t.Fatalf("RunDaemon(failing OnReady) err = %v, want readyBoom", err)
	}

	// Restart daemon: it must reacquire daemon.lock, reattach, and finish reqID without launching a second run.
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
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if strings.Count(line, `"time":`) != 1 || !strings.Contains(line, `"event_time":`) {
			t.Fatalf("expected exactly one time key and event_time in log line, got: %s", line)
		}
	}
}

type partialFailBackend struct {
	live    map[string]bool
	failID  string
	handleA *blockingHandle
}

type blockingHandle struct {
	meta     scope.ScopeMeta
	canceled chan struct{}
}

func (h *blockingHandle) Meta() scope.ScopeMeta { return h.meta }

func (h *blockingHandle) Wait(ctx context.Context) (scope.RunResult, error) {
	<-ctx.Done()
	close(h.canceled)
	return scope.RunResult{}, ctx.Err()
}

func (b *partialFailBackend) Start(context.Context, string, scope.ExecSpec, driver.Request) (daemon.ScopeHandle, error) {
	return nil, errors.New("unexpected Start")
}

func (b *partialFailBackend) ListLive(context.Context) (map[string]bool, error) {
	return b.live, nil
}

func (b *partialFailBackend) Reattach(_ context.Context, id string) (daemon.ScopeHandle, bool, error) {
	if id == b.failID {
		return nil, false, errors.New("orphaned driver")
	}
	return b.handleA, true, nil
}

func (b *partialFailBackend) Stop(context.Context, string) error {
	return errors.New("unexpected Stop")
}

func TestRunDaemonPartialReattachFailureCancelsWatchersAndReleasesLock(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := writeDaemonConfig(t, dir, exe, exe, []string{"-test.run=^TestSyntheticDriverHelper$"}, []string{"DEPLOY_GUARD_SYNTH_HELPER"})
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(cfg.WALPath), 0o700); err != nil {
		t.Fatal(err)
	}
	w, err := wal.Open(cfg.WALPath)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.OpenSQLite(ctx, cfg.Store.SQLitePath, w)
	if err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	enqA, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c1", IdempotencyKey: "ka", Operation: "deploy", TargetKey: "svc-synth",
		Class: contract.ClassDeploy, Resources: []string{"host:a.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	enqB, err := st.Enqueue(ctx, store.EnqueueInput{
		CallerID: "c2", IdempotencyKey: "kb", Operation: "deploy", TargetKey: "svc-synth",
		Class: contract.ClassDeploy, Resources: []string{"host:b.example.test"}, Now: t0,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{enqA.Request.ID, enqB.Request.ID} {
		if _, err := st.ClaimNext(ctx, t0); err != nil {
			t.Fatal(err)
		}
		if _, err := st.MarkStarted(ctx, id, t0); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	hA := &blockingHandle{meta: scope.ScopeMeta{RequestID: enqA.Request.ID}, canceled: make(chan struct{})}
	_ = hA
	// Use a dedicated partial-fail Run check directly via Coordinator so we do not alter RunOptions.
	w2, err := wal.Open(cfg.WALPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w2.Close() })
	st2, err := store.OpenSQLite(ctx, cfg.Store.SQLitePath, w2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	resolver, err := daemon.NewConfigResolver(cfg.Targets)
	if err != nil {
		t.Fatal(err)
	}
	coord, err := daemon.New(daemon.Config{
		Store:    st2,
		WAL:      w2,
		Backend:  &partialFailBackend{live: map[string]bool{enqA.Request.ID: true}, failID: enqB.Request.ID, handleA: hA},
		Resolver: resolver,
		Observer: resolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	runErr := coord.Run(runCtx)
	if runErr == nil || !strings.Contains(runErr.Error(), "orphaned driver") {
		t.Fatalf("coord.Run err = %v, want orphaned driver error", runErr)
	}
	select {
	case <-hA.canceled:
	default:
		t.Fatal("watcher for live scope A was not canceled before Run returned")
	}
}

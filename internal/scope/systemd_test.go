package scope

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

type fakeCmdCall struct {
	name string
	args []string
}

type fakeUnit struct {
	name        string
	pgid        int
	pidFile     string
	cmdDone     chan struct{}
	activeState string
	loadState   string
	synthetic   bool
	showOutput  string
}

type fakeSystemdRunner struct {
	t          *testing.T
	unitPrefix string

	mu      sync.Mutex
	calls   []fakeCmdCall
	units   map[string]*fakeUnit
	runErr  error
	runHook func(ctx context.Context, unit string, args []string) error
	showErr error
	listErr error
	listOut string
	stopErr error
}

func newFakeSystemdRunner(t *testing.T) *fakeSystemdRunner {
	t.Helper()
	f := &fakeSystemdRunner{
		t:          t,
		unitPrefix: defaultUnitPrefix,
		units:      map[string]*fakeUnit{},
	}
	t.Cleanup(f.cleanup)
	return f
}

func (f *fakeSystemdRunner) cleanup() {
	f.mu.Lock()
	var units []*fakeUnit
	for _, u := range f.units {
		units = append(units, u)
	}
	f.mu.Unlock()
	for _, u := range units {
		if u.synthetic {
			continue
		}
		if u.pgid > 0 {
			_ = terminateDriverGroup(u.pgid, 50*time.Millisecond, 10*time.Millisecond)
		}
		if pid := readPIDFile(u.pidFile); pid > 0 {
			_ = terminateDriverGroup(pid, 50*time.Millisecond, 10*time.Millisecond)
		}
		if u.cmdDone != nil {
			select {
			case <-u.cmdDone:
			case <-time.After(time.Second):
			}
		}
	}
}

func (f *fakeSystemdRunner) setSyntheticUnit(unit, activeState string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.units[unit] = &fakeUnit{
		name:        unit,
		activeState: activeState,
		loadState:   "loaded",
		synthetic:   true,
	}
}

func (f *fakeSystemdRunner) setShowOutput(unit, out string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.units[unit] = &fakeUnit{
		name:       unit,
		synthetic:  true,
		showOutput: out,
	}
}

func (f *fakeSystemdRunner) snapshotCalls() []fakeCmdCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeCmdCall, len(f.calls))
	for i, c := range f.calls {
		out[i] = fakeCmdCall{name: c.name, args: slices.Clone(c.args)}
	}
	return out
}

func (f *fakeSystemdRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fakeCmdCall{name: name, args: slices.Clone(args)})
	f.mu.Unlock()

	if base := filepath.Base(name); base == "systemd-run" {
		return f.handleRun(ctx, args)
	}
	if len(args) > 0 && args[0] == "--user" {
		args = args[1:]
	}
	if len(args) == 0 {
		return nil, []byte("missing subcommand"), errors.New("missing subcommand")
	}
	switch args[0] {
	case "show":
		return f.handleShow(ctx, args)
	case "list-units":
		return f.handleListUnits(ctx, args)
	case "stop":
		return f.handleStop(ctx, args)
	default:
		return nil, []byte("unknown subcommand"), fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func (f *fakeSystemdRunner) handleRun(ctx context.Context, args []string) ([]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var (
		unit   string
		env    []string
		cmdIdx = -1
	)
	for i, a := range args {
		if a == "--" {
			cmdIdx = i + 1
			break
		}
		if v, ok := strings.CutPrefix(a, "--unit="); ok {
			unit = v
		}
		if v, ok := strings.CutPrefix(a, "--setenv="); ok {
			env = append(env, v)
		}
	}
	f.mu.Lock()
	runErr := f.runErr
	runHook := f.runHook
	f.mu.Unlock()
	if runHook != nil {
		if err := runHook(ctx, unit, slices.Clone(args)); err != nil {
			return nil, []byte("run hook failed"), err
		}
	}
	if runErr != nil {
		return nil, []byte("run failed"), runErr
	}
	if unit == "" || cmdIdx < 0 || cmdIdx >= len(args) {
		return nil, []byte("bad systemd-run args"), errors.New("bad systemd-run args")
	}
	var pidFile string
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "DG_PID_FILE="); ok {
			pidFile = v
		}
	}
	if env == nil {
		env = []string{}
	}
	cmd := exec.Command(args[cmdIdx], args[cmdIdx+1:]...)
	cmd.Env = env
	configureDriver(cmd)
	if err := cmd.Start(); err != nil {
		return nil, []byte(err.Error()), err
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	f.mu.Lock()
	f.units[unit] = &fakeUnit{
		name:        unit,
		pgid:        cmd.Process.Pid,
		pidFile:     pidFile,
		cmdDone:     done,
		activeState: "active",
		loadState:   "loaded",
	}
	f.mu.Unlock()
	return nil, nil, nil
}

func unitLiveLocked(u *fakeUnit) bool {
	if u == nil {
		return false
	}
	if u.synthetic {
		return isLiveActiveState(u.activeState)
	}
	if u.activeState != "active" {
		return false
	}
	if u.pgid > 0 && !isDriverGroupDead(probeGroup(u.pgid), u.pgid) {
		return true
	}
	if pid := readPIDFile(u.pidFile); pid > 0 && !isDriverGroupDead(probeGroup(pid), pid) {
		return true
	}
	return false
}

func unitAfterDashDash(args []string) string {
	for i, a := range args {
		if a == "--" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func (f *fakeSystemdRunner) handleShow(ctx context.Context, args []string) ([]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.showErr != nil {
		return nil, []byte("show failed"), f.showErr
	}
	unit := unitAfterDashDash(args)
	u := f.units[unit]
	if u == nil {
		return []byte("LoadState=not-found\nActiveState=inactive\nSubState=dead\n"), nil, nil
	}
	if u.showOutput != "" {
		return []byte(u.showOutput), nil, nil
	}
	if unitLiveLocked(u) {
		state := u.activeState
		if state == "" {
			state = "active"
		}
		return []byte("LoadState=loaded\nActiveState=" + state + "\nSubState=running\n"), nil, nil
	}
	return []byte("LoadState=loaded\nActiveState=inactive\nSubState=dead\n"), nil, nil
}

func (f *fakeSystemdRunner) handleListUnits(ctx context.Context, args []string) ([]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, []byte("list failed"), f.listErr
	}
	if f.listOut != "" {
		return []byte(f.listOut), nil, nil
	}
	var b strings.Builder
	for _, u := range f.units {
		if !strings.HasPrefix(u.name, f.unitPrefix) || !strings.HasSuffix(u.name, ".service") {
			continue
		}
		if unitLiveLocked(u) {
			state := u.activeState
			if state == "" {
				state = "active"
			}
			fmt.Fprintf(&b, "%s loaded %s running deploy-guard scope %s\n", u.name, state, u.name)
		}
	}
	return []byte(b.String()), nil, nil
}

func (f *fakeSystemdRunner) handleStop(ctx context.Context, args []string) ([]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	unit := unitAfterDashDash(args)
	f.mu.Lock()
	if f.stopErr != nil {
		err := f.stopErr
		f.mu.Unlock()
		return nil, []byte("stop failed"), err
	}
	u := f.units[unit]
	f.mu.Unlock()
	if u == nil {
		return nil, nil, nil
	}
	if !u.synthetic {
		if u.pgid > 0 {
			_ = terminateDriverGroup(u.pgid, 100*time.Millisecond, 10*time.Millisecond)
		}
		if pid := readPIDFile(u.pidFile); pid > 0 {
			_ = terminateDriverGroup(pid, 100*time.Millisecond, 10*time.Millisecond)
		}
		if u.cmdDone != nil {
			select {
			case <-u.cmdDone:
			case <-time.After(2 * time.Second):
			}
		}
	}
	f.mu.Lock()
	u.activeState = "inactive"
	f.mu.Unlock()
	return nil, nil, nil
}

func readPIDFile(path string) int {
	if path == "" {
		return 0
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return 0
	}
	return pid
}

func TestSystemdBackend(t *testing.T) {
	if !pgSupported {
		t.Skip("unix process groups required for fake systemd runner")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	newMgr := func(t *testing.T, stateDir string, runner *fakeSystemdRunner, user bool, supEnv []string) *Manager {
		t.Helper()
		if supEnv == nil {
			supEnv = []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=run"}
		}
		m, err := NewManager(Config{
			StateDir:          stateDir,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:     supEnv,
			Backend:           BackendSystemd,
			SystemdUser:       user,
			Runner:            runner,
			PollInterval:      15 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	mkSpec := func(id, mode, marker string) ExecSpec {
		env := []string{"GO_WANT_SCOPE_DRIVER=1", "DG_MODE=" + mode, "DG_REQ_ID=" + id}
		if marker != "" {
			env = append(env, "DG_MARKER="+marker)
		}
		return ExecSpec{
			Command:       exe,
			Args:          []string{"-test.run=^TestScopeDriverHelper$"},
			Env:           env,
			TeardownGrace: 150 * time.Millisecond,
		}
	}

	t.Run("happy-path-with-limits", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-happy"
		s := mkSpec(id, "ok", "")
		s.Limits = Limits{MemoryHigh: "128M", MemoryMax: "256M", ProtectSystem: "true"}

		h, err := m.Start(ctx, id, s, testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		if h.Meta().Backend != BackendSystemd {
			t.Fatalf("meta.Backend=%q, want %q", h.Meta().Backend, BackendSystemd)
		}
		r, err := h.Wait(ctx)
		if err != nil || r.ExitCode != 0 || r.ExitState != ExitProven || r.Response == nil || r.Response.State != contract.StateSucceeded {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
		calls := fake.snapshotCalls()
		if len(calls) == 0 || filepath.Base(calls[0].name) != "systemd-run" {
			t.Fatalf("expected systemd-run call first, got %+v", calls)
		}
		args := calls[0].args
		unit := defaultUnitPrefix + id + ".service"
		scopeDir := m.scopeDir(id)
		for _, want := range []string{
			"--quiet",
			"--collect",
			"--unit=" + unit,
			"--description=deploy-guard scope " + unit,
			"--property=Type=exec",
			"--property=KillMode=control-group",
			"--property=SendSIGKILL=yes",
			"--property=TimeoutStopSec=15s",
			"--property=MemoryAccounting=yes",
			"--property=MemoryHigh=128M",
			"--property=MemoryMax=256M",
			"--property=ProtectSystem=true",
			"--property=ReadWritePaths=" + scopeDir,
			"--setenv=GO_WANT_SCOPE_SUPERVISOR=1",
			"--setenv=DG_SUP_MODE=run",
			"--",
		} {
			if !slices.Contains(args, want) {
				t.Errorf("systemd-run args missing %q: %v", want, args)
			}
		}
		if slices.Contains(args, "--user") {
			t.Errorf("unexpected --user flag in %v", args)
		}
	})

	t.Run("user-bus-flag", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, true, nil)
		id, marker := "req-sys-user", filepath.Join(t.TempDir(), "ready")
		if _, err := m.Start(ctx, id, mkSpec(id, "no-term", marker), testReq(id)); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, 2*time.Second, func() bool { _, e := os.Stat(marker); return e == nil }, "ready marker timeout")
		if live, err := m.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v)", live, err)
		}
		if err := m.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		var sawRun, sawShow, sawList, sawStop bool
		for _, c := range fake.snapshotCalls() {
			if len(c.args) == 0 || c.args[0] != "--user" {
				t.Errorf("call %s missing leading --user: %v", c.name, c.args)
				continue
			}
			switch filepath.Base(c.name) {
			case "systemd-run":
				sawRun = true
			case "systemctl":
				switch c.args[1] {
				case "show":
					sawShow = true
				case "list-units":
					sawList = true
				case "stop":
					sawStop = true
				}
			}
		}
		// Force a stop call on an active synthetic unit to verify stop also receives --user.
		if !sawStop {
			sid := "req-sys-user-stop"
			sunit := defaultUnitPrefix + sid + ".service"
			fake.setSyntheticUnit(sunit, "active")
			scopeDir := m.scopeDir(sid)
			if err := os.MkdirAll(scopeDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := writeJ(filepath.Join(scopeDir, metaFile), ScopeMeta{
				RequestID: sid, Backend: BackendSystemd, UnitName: sunit,
				StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
				TeardownGraceNs: int64(50 * time.Millisecond),
			}); err != nil {
				t.Fatal(err)
			}
			if err := m.Stop(ctx, sid); err != nil {
				t.Fatal(err)
			}
			for _, c := range fake.snapshotCalls() {
				if filepath.Base(c.name) == "systemctl" && len(c.args) >= 2 && c.args[0] == "--user" && c.args[1] == "stop" {
					sawStop = true
				}
			}
		}
		if !sawRun || !sawShow || !sawList || !sawStop {
			t.Fatalf("missing expected --user calls: run=%t show=%t list=%t stop=%t", sawRun, sawShow, sawList, sawStop)
		}
	})

	t.Run("detached-survival-and-reattach", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m1 := newMgr(t, stateDir, fake, false, nil)
		m2 := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-survive"
		h, err := m1.Start(ctx, id, mkSpec(id, "slow", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		if _, err := h.Wait(wctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait(short)=%v", err)
		}
		if live, err := m2.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v)", live, err)
		}
		rh, live, err := m2.Reattach(ctx, id)
		if err != nil || !live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v)", rh, live, err)
		}
		r, err := rh.Wait(ctx)
		if err != nil || r.ExitCode != 0 || r.ExitState != ExitProven || r.Response == nil || r.Response.State != contract.StateSucceeded {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("graceful-stop-via-supervisor", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m1 := newMgr(t, stateDir, fake, false, nil)
		m2 := newMgr(t, stateDir, fake, false, nil)
		id, marker := "req-sys-stop", filepath.Join(t.TempDir(), "ready")
		h, err := m1.Start(ctx, id, mkSpec(id, "no-term", marker), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitUntil(t, 2*time.Second, func() bool { _, e := os.Stat(marker); return e == nil }, "ready marker timeout")
		if err := m2.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := m2.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if r, err := h.Wait(ctx); err != nil || !r.Stopped || r.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", r, err)
		}
	})

	t.Run("stop-escalates-to-systemctl-on-crashed-supervisor-without-driver-json", func(t *testing.T) {
		stateDir := t.TempDir()
		tmpDir := t.TempDir()
		pidFile := filepath.Join(tmpDir, "driver.pid")
		waitFile := filepath.Join(tmpDir, "release")
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, false, []string{
			"GO_WANT_SCOPE_SUPERVISOR=1",
			"DG_SUP_MODE=crash-sup-before-driver-json",
			"DG_PID_FILE=" + pidFile,
			"DG_SUP_WAIT_FILE=" + waitFile,
		})
		id := "req-sys-crash-nodrv"
		if _, err := m.Start(ctx, id, mkSpec(id, "ok", ""), testReq(id)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(waitFile, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		supLockP := filepath.Join(m.scopeDir(id), supervisorLockFile)
		waitUntil(t, 3*time.Second, func() bool {
			held, _, err := isFileLocked(supLockP)
			return err == nil && !held
		}, "supervisor did not release lock after exit")
		if live, err := m.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v)", live, err)
		}
		if err := m.Stop(ctx, id); err != nil {
			t.Fatalf("Stop=%v", err)
		}
		var sawStop bool
		for _, c := range fake.snapshotCalls() {
			if filepath.Base(c.name) == "systemctl" && slices.Contains(c.args, "stop") {
				sawStop = true
			}
		}
		if !sawStop {
			t.Fatal("expected Stop to escalate to systemctl stop")
		}
		if held, _, err := isFileLocked(filepath.Join(m.scopeDir(id), driverLockFile)); err != nil || held {
			t.Fatalf("driver.lock after Stop: held=%t err=%v", held, err)
		}
		r, ok, err := readJ[RunResult](filepath.Join(m.scopeDir(id), resultFile))
		if err != nil || !ok || !r.Stopped || r.ExitState != ExitProven {
			t.Fatalf("result.json=(%+v, %t, %v)", r, ok, err)
		}
		if live, err := m.ListLive(ctx); err != nil || len(live) != 0 {
			t.Fatalf("ListLive after Stop=(%v, %v)", live, err)
		}
	})

	t.Run("stop-fails-closed-when-systemctl-stop-fails", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		fake.stopErr = errors.New("permission denied")
		m := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-stop-fail"
		unit := defaultUnitPrefix + id + ".service"
		fake.setSyntheticUnit(unit, "active")
		scopeDir := m.scopeDir(id)
		if err := os.MkdirAll(scopeDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(scopeDir, metaFile), ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
			TeardownGraceNs: int64(50 * time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
		if err := m.Stop(ctx, id); !errors.Is(err, ErrTeardownFailed) {
			t.Fatalf("Stop=%v, want ErrTeardownFailed", err)
		}
		if _, ok, err := readJ[RunResult](filepath.Join(scopeDir, resultFile)); err != nil || ok {
			t.Fatalf("result.json should not be written: ok=%t err=%v", ok, err)
		}
	})

	t.Run("stop-fails-closed-on-unproven-result-and-sweeps-live-unit", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-unproven"
		unit := defaultUnitPrefix + id + ".service"
		fake.setSyntheticUnit(unit, "active")
		scopeDir := m.scopeDir(id)
		if err := os.MkdirAll(scopeDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(scopeDir, metaFile), ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
		}); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(scopeDir, resultFile), RunResult{
			RequestID: id, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: ExitUnproven, StdoutPath: filepath.Join(scopeDir, stdoutFile),
			StderrPath: filepath.Join(scopeDir, stderrFile), Error: ErrTeardownFailed.Error(),
		}); err != nil {
			t.Fatal(err)
		}
		if live, err := m.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v), want %s live", live, err, id)
		}
		if rh, live, err := m.Reattach(ctx, id); err != nil || !live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v), want live handle", rh, live, err)
		}
		fake.showErr = errors.New("bus unavailable")
		if _, _, err := m.Reattach(ctx, id); err == nil {
			t.Fatal("expected Reattach error when show fails on unproven result")
		}
		fake.showErr = nil
		if err := m.Stop(ctx, id); !errors.Is(err, ErrTeardownFailed) {
			t.Fatalf("Stop=%v, want ErrTeardownFailed", err)
		}
		var sawStop bool
		for _, c := range fake.snapshotCalls() {
			if filepath.Base(c.name) == "systemctl" && slices.Contains(c.args, "stop") {
				sawStop = true
			}
		}
		if !sawStop {
			t.Fatal("expected systemctl stop sweep on live unproven unit")
		}
	})

	t.Run("list-live-includes-diskless-live-unit", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-diskless"
		fake.setSyntheticUnit(defaultUnitPrefix+id+".service", "active")
		live, err := m.ListLive(ctx)
		if err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v), want %s", live, err, id)
		}
	})

	t.Run("list-live-and-status-fail-closed-on-systemctl-errors", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		m := newMgr(t, stateDir, fake, false, nil)
		id := "req-sys-err"
		unit := defaultUnitPrefix + id + ".service"
		scopeDir := m.scopeDir(id)
		if err := os.MkdirAll(scopeDir, 0o700); err != nil {
			t.Fatal(err)
		}
		meta := ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
		}
		if err := writeJ(filepath.Join(scopeDir, metaFile), meta); err != nil {
			t.Fatal(err)
		}

		fake.listErr = errors.New("bus unavailable")
		if _, err := m.ListLive(ctx); err == nil {
			t.Fatal("expected ListLive error on list-units failure")
		}
		fake.listErr = nil

		fake.showErr = errors.New("bus unavailable")
		if _, _, err := m.Reattach(ctx, id); err == nil {
			t.Fatal("expected Reattach error on show failure")
		}
		fake.showErr = nil

		fake.setShowOutput(unit, "LoadState=loaded\nActiveState=mystery\nSubState=weird\n")
		if _, _, err := m.Reattach(ctx, id); err == nil {
			t.Fatal("expected Reattach error on unknown ActiveState")
		}

		fake.listOut = unit + " loaded mystery running deploy-guard scope " + unit + "\n"
		if _, err := m.ListLive(ctx); err == nil {
			t.Fatal("expected ListLive error on unknown ActiveState")
		}
		fake.listOut = ""
		var sawFull bool
		for _, c := range fake.snapshotCalls() {
			if filepath.Base(c.name) == "systemctl" && slices.Contains(c.args, "list-units") && slices.Contains(c.args, "--full") {
				sawFull = true
			}
		}
		if !sawFull {
			t.Fatal("expected systemctl list-units to pass --full")
		}
	})

	t.Run("mixed-backend-state-dir", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		mSys := newMgr(t, stateDir, fake, false, nil)
		mPG, err := NewManager(Config{
			StateDir:          stateDir,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:     []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=run"},
			Backend:           BackendProcessGroup,
			PollInterval:      15 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		pgID := "req-mixed-pg"
		hPG, err := mPG.Start(ctx, pgID, mkSpec(pgID, "slow", ""), testReq(pgID))
		if err != nil {
			t.Fatal(err)
		}
		if live, err := mSys.ListLive(ctx); err != nil || !live[pgID] {
			t.Fatalf("mSys.ListLive=(%v, %v), want %s", live, err, pgID)
		}
		if rh, live, err := mSys.Reattach(ctx, pgID); err != nil || !live || rh == nil {
			t.Fatalf("mSys.Reattach=(%v, %t, %v)", rh, live, err)
		}
		if r, err := hPG.Wait(ctx); err != nil || r.ExitState != ExitProven {
			t.Fatalf("pg Wait=(%+v, %v)", r, err)
		}

		sysID := "req-mixed-sys"
		hSys, err := mSys.Start(ctx, sysID, mkSpec(sysID, "ok", ""), testReq(sysID))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hSys.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, _, err := mPG.Reattach(ctx, sysID); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mPG.Reattach(systemd)=%v, want ErrBackendUnavailable", err)
		}
		if err := mPG.Stop(ctx, sysID); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mPG.Stop(systemd)=%v, want ErrBackendUnavailable", err)
		}
		if _, err := mPG.ListLive(ctx); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mPG.ListLive(systemd proven)=%v, want ErrBackendUnavailable", err)
		}
		// Unproven result on a systemd scope must also fail closed on a process-group manager.
		if err := writeJ(filepath.Join(mSys.scopeDir(sysID), resultFile), RunResult{
			RequestID: sysID, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: ExitUnproven, StdoutPath: filepath.Join(mSys.scopeDir(sysID), stdoutFile),
			StderrPath: filepath.Join(mSys.scopeDir(sysID), stderrFile), Error: ErrTeardownFailed.Error(),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mPG.ListLive(ctx); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mPG.ListLive(systemd unproven)=%v, want ErrBackendUnavailable", err)
		}
		// Removing result.json also keeps the !hasRes meta.Backend check fail closed.
		if err := os.Remove(filepath.Join(mSys.scopeDir(sysID), resultFile)); err != nil {
			t.Fatal(err)
		}
		if _, err := mPG.ListLive(ctx); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mPG.ListLive(systemd no result)=%v, want ErrBackendUnavailable", err)
		}
	})

	t.Run("validation-and-start-rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		fake := newFakeSystemdRunner(t)
		for _, tc := range []Config{
			{StateDir: stateDir, SupervisorCommand: exe, SystemdRunPath: "systemd-run", Runner: fake},
			{StateDir: stateDir, SupervisorCommand: exe, SystemctlPath: "/usr/bin/systemctl\nbad", Runner: fake},
		} {
			if _, err := NewManager(tc); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("NewManager(%+v)=%v, want ErrInvalidConfig", tc, err)
			}
		}

		// BackendAuto + Runner != nil selects BackendSystemd.
		mAuto, err := NewManager(Config{
			StateDir:          stateDir,
			SupervisorCommand: exe,
			SupervisorArgs:    []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:     []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=run"},
			Backend:           BackendAuto,
			Runner:            fake,
			PollInterval:      15 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		if mAuto.backend != BackendSystemd {
			t.Fatalf("BackendAuto with Runner selected %q, want %q", mAuto.backend, BackendSystemd)
		}

		// Unsafe StateDir with space or '%' + ProtectSystem fails closed before touching disk.
		for _, badDir := range []string{filepath.Join(t.TempDir(), "has space"), filepath.Join(t.TempDir(), "has%pct")} {
			mBad := newMgr(t, badDir, fake, false, nil)
			s := mkSpec("req-bad-dir", "ok", "")
			s.Limits = Limits{ProtectSystem: "strict"}
			if _, err := mBad.Start(ctx, "req-bad-dir", s, testReq("req-bad-dir")); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("ProtectSystem with %q: %v want ErrInvalidConfig", badDir, err)
			}
			if _, err := os.Stat(mBad.scopeDir("req-bad-dir")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("dir created for invalid ProtectSystem path %q", badDir)
			}
		}

		// Bad SupervisorEnv fails closed before touching disk.
		mBadEnv := newMgr(t, stateDir, fake, false, []string{"NO_EQUALS"})
		if _, err := mBadEnv.Start(ctx, "req-bad-env", mkSpec("req-bad-env", "ok", ""), testReq("req-bad-env")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("bad SupervisorEnv=%v, want ErrInvalidConfig", err)
		}
		if _, err := os.Stat(mBadEnv.scopeDir("req-bad-env")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("dir created for bad SupervisorEnv")
		}

		// systemd-run failure cleans up dir allowing retry.
		m := newMgr(t, stateDir, fake, false, nil)
		retryID := "req-sys-retry"
		fake.runErr = errors.New("boom")
		if _, err := m.Start(ctx, retryID, mkSpec(retryID, "ok", ""), testReq(retryID)); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("runErr Start=%v, want ErrScopeNotLive", err)
		}
		if _, err := os.Stat(m.scopeDir(retryID)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("dir not cleaned up after systemd-run failure")
		}
		fake.runErr = nil
		if h, err := m.Start(ctx, retryID, mkSpec(retryID, "ok", ""), testReq(retryID)); err != nil {
			t.Fatalf("retry Start=%v", err)
		} else if r, err := h.Wait(ctx); err != nil || r.ExitCode != 0 {
			t.Fatalf("retry Wait=(%+v, %v)", r, err)
		}

		// Unit exits before supervisor ready returns ErrScopeNotLive and cleans up dir.
		mEarly := newMgr(t, stateDir, fake, false, []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=exit-early"})
		earlyID := "req-sys-early"
		if _, err := mEarly.Start(ctx, earlyID, mkSpec(earlyID, "ok", ""), testReq(earlyID)); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("exit-early Start=%v, want ErrScopeNotLive", err)
		}
		if _, err := os.Stat(mEarly.scopeDir(earlyID)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("dir not cleaned up after exit-early")
		}

		// Start(ctx) cancel mid-launch writes stop.requested and invokes systemctl stop.
		cancelFake := newFakeSystemdRunner(t)
		mCancel := newMgr(t, t.TempDir(), cancelFake, false, nil)
		cancelID := "req-sys-cancel"
		cctx, cancel := context.WithCancel(ctx)
		cancelFake.runHook = func(_ context.Context, unit string, _ []string) error {
			cancelFake.setSyntheticUnit(unit, "active")
			cancel()
			return context.Canceled
		}
		if _, err := mCancel.Start(cctx, cancelID, mkSpec(cancelID, "ok", ""), testReq(cancelID)); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel Start=%v, want context.Canceled", err)
		}
		if _, err := os.Stat(filepath.Join(mCancel.scopeDir(cancelID), stopRequestedFile)); err != nil {
			t.Fatalf("expected stop.requested after cancel: %v", err)
		}
		var sawStop bool
		for _, c := range cancelFake.snapshotCalls() {
			if filepath.Base(c.name) == "systemctl" && slices.Contains(c.args, "stop") {
				sawStop = true
			}
		}
		if !sawStop {
			t.Fatal("expected systemctl stop after Start cancel mid-launch")
		}
	})
}

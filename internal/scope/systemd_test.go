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

type fakeUnit struct {
	desc        string
	live        bool
	loadState   string
	activeState string
	subState    string
	pid         int
}

type fakeCall struct {
	name string
	args []string
}

type fakeSystemdRunner struct {
	mu         sync.Mutex
	wg         sync.WaitGroup
	units      map[string]*fakeUnit
	calls      []fakeCall
	stopCalls  []string
	runErr     error
	listErr    error
	listOut    string
	showErr    error
	showHook   func(unit string) (string, error, bool)
	stopErr    error
	cgroupLive func(unit string) bool
	onRun      func(unit, desc, cmdPath string, cmdArgs, env []string) (handled bool, err error)
	onStop     func(unit string) error
}

func newFakeSystemdRunner() *fakeSystemdRunner {
	return &fakeSystemdRunner{units: map[string]*fakeUnit{}}
}

func (f *fakeSystemdRunner) close() {
	f.mu.Lock()
	var pids []int
	for _, u := range f.units {
		if u.live && u.pid > 0 {
			pids = append(pids, u.pid)
			u.live = false
		}
	}
	f.mu.Unlock()
	for _, pid := range pids {
		_ = terminateDriverGroup(pid, 100*time.Millisecond, 10*time.Millisecond)
	}
	f.wg.Wait()
}

func (f *fakeSystemdRunner) hasCall(substr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.Contains(c.name+" "+strings.Join(c.args, " "), substr) {
			return true
		}
	}
	return false
}

func (f *fakeSystemdRunner) lastRunArgs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.calls) - 1; i >= 0; i-- {
		if strings.HasSuffix(f.calls[i].name, "systemd-run") {
			return slices.Clone(f.calls[i].args)
		}
	}
	return nil
}

func (f *fakeSystemdRunner) stopCount(unit string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, u := range f.stopCalls {
		if u == unit {
			n++
		}
	}
	return n
}

func (f *fakeSystemdRunner) allCallsUseUser() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return false
	}
	for _, c := range f.calls {
		if len(c.args) == 0 || c.args[0] != "--user" {
			return false
		}
	}
	return true
}

func (f *fakeSystemdRunner) Run(_ context.Context, name string, args ...string) ([]byte, []byte, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fakeCall{name: name, args: slices.Clone(args)})
	f.mu.Unlock()

	if strings.HasSuffix(name, "systemd-run") {
		return f.handleRun(args)
	}
	if len(args) > 0 && args[0] == "--user" {
		args = args[1:]
	}
	if len(args) == 0 {
		return nil, []byte("missing systemctl subcommand"), errors.New("exit status 1")
	}
	switch args[0] {
	case "show":
		return f.handleShow(args)
	case "list-units":
		return f.handleListUnits(args)
	case "stop":
		return f.handleStop(args)
	default:
		return nil, []byte("unsupported subcommand"), errors.New("exit status 1")
	}
}

func parseRunArgs(args []string) (unit, desc string, env []string, cmdPath string, cmdArgs []string, err error) {
	i := 0
	for i < len(args) {
		a := args[i]
		i++
		if a == "--" {
			if i >= len(args) {
				return "", "", nil, "", nil, errors.New("missing command")
			}
			return unit, desc, env, args[i], slices.Clone(args[i+1:]), nil
		}
		switch {
		case strings.HasPrefix(a, "--unit="):
			unit = strings.TrimPrefix(a, "--unit=")
		case strings.HasPrefix(a, "--description="):
			desc = strings.TrimPrefix(a, "--description=")
		case strings.HasPrefix(a, "--setenv="):
			env = append(env, strings.TrimPrefix(a, "--setenv="))
		}
	}
	return "", "", nil, "", nil, errors.New("missing separator")
}

func (f *fakeSystemdRunner) handleRun(args []string) ([]byte, []byte, error) {
	unit, desc, env, cmdPath, cmdArgs, err := parseRunArgs(args)
	if err != nil {
		return nil, []byte(err.Error()), err
	}
	f.mu.Lock()
	runErr, onRun := f.runErr, f.onRun
	if existing, ok := f.units[unit]; ok && existing.live {
		f.mu.Unlock()
		return nil, []byte("unit already exists"), errors.New("exit status 1")
	}
	f.mu.Unlock()

	if onRun != nil {
		if handled, oerr := onRun(unit, desc, cmdPath, cmdArgs, env); handled {
			if oerr != nil {
				return nil, []byte(oerr.Error()), oerr
			}
			return nil, nil, nil
		}
	}
	if runErr != nil {
		return nil, []byte(runErr.Error()), runErr
	}
	return f.spawnUnit(unit, desc, cmdPath, cmdArgs, env)
}

func (f *fakeSystemdRunner) spawnUnit(unit, desc, cmdPath string, cmdArgs, env []string) ([]byte, []byte, error) {
	cmd := exec.Command(cmdPath, cmdArgs...)
	cmd.Env = env
	configureDriver(cmd)
	if err := cmd.Start(); err != nil {
		return nil, []byte(err.Error()), err
	}
	u := &fakeUnit{
		desc: desc, live: true, loadState: "loaded",
		activeState: "active", subState: "running", pid: cmd.Process.Pid,
	}
	f.mu.Lock()
	f.units[unit] = u
	f.mu.Unlock()
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		_ = cmd.Wait()
		f.mu.Lock()
		if f.units[unit] == u {
			u.live = false
			u.activeState = "inactive"
			u.subState = "dead"
		}
		f.mu.Unlock()
	}()
	return nil, nil, nil
}

func (f *fakeSystemdRunner) handleShow(args []string) ([]byte, []byte, error) {
	unit := args[len(args)-1]
	f.mu.Lock()
	showErr, showHook, cgroupLive := f.showErr, f.showHook, f.cgroupLive
	u, ok := f.units[unit]
	var snap fakeUnit
	if ok {
		snap = *u
	}
	f.mu.Unlock()

	if showHook != nil {
		if out, err, handled := showHook(unit); handled {
			return []byte(out), nil, err
		}
	}
	if showErr != nil {
		return nil, []byte(showErr.Error()), showErr
	}
	if !ok {
		return []byte("LoadState=not-found\nActiveState=inactive\nSubState=dead\nDescription=\n"), nil, nil
	}
	if !snap.live && cgroupLive != nil && cgroupLive(unit) {
		snap.live, snap.loadState, snap.activeState, snap.subState = true, "loaded", "active", "running"
	}
	return fmt.Appendf(nil, "LoadState=%s\nActiveState=%s\nSubState=%s\nDescription=%s\n",
		snap.loadState, snap.activeState, snap.subState, snap.desc), nil, nil
}

func (f *fakeSystemdRunner) handleListUnits(args []string) ([]byte, []byte, error) {
	pattern := args[len(args)-1]
	prefix := strings.TrimSuffix(pattern, "*.service")
	f.mu.Lock()
	listErr, listOut := f.listErr, f.listOut
	var b strings.Builder
	for name, u := range f.units {
		if !u.live || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".service") {
			continue
		}
		fmt.Fprintf(&b, "%s %s %s %s %s\n", name, u.loadState, u.activeState, u.subState, u.desc)
	}
	f.mu.Unlock()

	if listErr != nil {
		return nil, []byte(listErr.Error()), listErr
	}
	if listOut != "" {
		return []byte(listOut), nil, nil
	}
	return []byte(b.String()), nil, nil
}

func (f *fakeSystemdRunner) handleStop(args []string) ([]byte, []byte, error) {
	unit := args[len(args)-1]
	f.mu.Lock()
	f.stopCalls = append(f.stopCalls, unit)
	stopErr, onStop := f.stopErr, f.onStop
	u, ok := f.units[unit]
	pid := 0
	if ok && u.live {
		pid = u.pid
	}
	f.mu.Unlock()

	if stopErr != nil {
		return nil, []byte(stopErr.Error()), stopErr
	}
	if !ok {
		return nil, nil, nil
	}
	if pid > 0 {
		if err := terminateDriverGroup(pid, 150*time.Millisecond, 10*time.Millisecond); err != nil {
			return nil, []byte(err.Error()), err
		}
	}
	if onStop != nil {
		if err := onStop(unit); err != nil {
			return nil, []byte(err.Error()), err
		}
	}
	f.mu.Lock()
	if f.units[unit] == u {
		u.live = false
		u.activeState = "inactive"
		u.subState = "dead"
	}
	f.mu.Unlock()
	return nil, nil, nil
}

func TestSystemdScope(t *testing.T) {
	if !pgSupported {
		t.Skip("unix locking unavailable")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	mkMgr := func(t *testing.T, stateDir string, runner *fakeSystemdRunner, supMode string, user bool, extraEnv ...string) *Manager {
		t.Helper()
		env := append([]string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=" + supMode}, extraEnv...)
		m, err := NewManager(Config{
			StateDir: stateDir, SupervisorCommand: exe,
			SupervisorArgs: []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:  env, Backend: BackendSystemd, SystemdUser: user,
			Runner: runner, PollInterval: 15 * time.Millisecond,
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
			Command: exe, Args: []string{"-test.run=^TestScopeDriverHelper$"},
			Env: env, TeardownGrace: 150 * time.Millisecond,
		}
	}
	waitFile := func(t *testing.T, p string) {
		t.Helper()
		waitUntil(t, 3*time.Second, func() bool { _, e := os.Stat(p); return e == nil }, "timeout waiting for "+p)
	}

	t.Run("happy-path-with-limits", func(t *testing.T) {
		r := newFakeSystemdRunner()
		defer r.close()
		m := mkMgr(t, t.TempDir(), r, "run", false)
		id := "req-sd-limits"
		s := mkSpec(id, "ok", "")
		s.Limits = Limits{MemoryHigh: "128M", MemoryMax: "256M", ProtectSystem: "true"}
		h, err := m.Start(ctx, id, s, testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		res, err := h.Wait(ctx)
		if err != nil || res.ExitCode != 0 || res.ExitState != ExitProven || res.Response == nil || res.Response.State != contract.StateSucceeded {
			t.Fatalf("Wait=(%+v, %v)", res, err)
		}
		unit, err := m.UnitName(id)
		if err != nil {
			t.Fatal(err)
		}
		wantUnit := m.unitPrefix + m.stateHash + "-" + id + ".service"
		if unit != wantUnit || h.Meta().UnitName != wantUnit || h.Meta().OwnerToken == "" {
			t.Fatalf("meta=%+v wantUnit=%q", h.Meta(), wantUnit)
		}
		args := r.lastRunArgs()
		for _, want := range []string{
			"--quiet", "--collect",
			"--unit=" + wantUnit,
			"--description=" + m.unitDescription(h.Meta().OwnerToken),
			"--property=Type=exec",
			"--property=KillMode=control-group",
			"--property=SendSIGKILL=yes",
			"--property=TimeoutStopSec=15s",
			"--property=MemoryAccounting=yes",
			"--property=MemoryHigh=128M",
			"--property=MemoryMax=256M",
			"--property=ProtectSystem=true",
			"--property=ReadWritePaths=" + m.scopeDir(id),
			"--setenv=GO_WANT_SCOPE_SUPERVISOR=1",
			"--",
		} {
			if !slices.Contains(args, want) {
				t.Errorf("missing systemd-run arg %q in %v", want, args)
			}
		}
	})

	t.Run("user-bus-flag", func(t *testing.T) {
		r := newFakeSystemdRunner()
		defer r.close()
		m := mkMgr(t, t.TempDir(), r, "run", true)
		id := "req-sd-user"
		h, err := m.Start(ctx, id, mkSpec(id, "ok", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := m.ListLive(ctx); err != nil {
			t.Fatal(err)
		}
		if !r.allCallsUseUser() {
			t.Fatalf("expected --user on all systemd calls: %+v", r.calls)
		}
	})

	t.Run("detached-survival-and-reattach", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m1, m2 := mkMgr(t, stateDir, r, "run", false), mkMgr(t, stateDir, r, "run", false)
		id := "req-sd-survive"
		h, err := m1.Start(ctx, id, mkSpec(id, "slow", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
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
		if res, err := rh.Wait(ctx); err != nil || res.ExitCode != 0 || res.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", res, err)
		}
	})

	t.Run("graceful-stop-via-supervisor", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m := mkMgr(t, stateDir, r, "run", false)
		id, marker := "req-sd-stop", filepath.Join(t.TempDir(), "ready")
		// Any post-exit stop call (e.g. while -race finalizes os.Exit) may only occur after supervisor wrote result.json.
		resP := filepath.Join(m.scopeDir(id), resultFile)
		r.mu.Lock()
		r.onStop = func(string) error {
			res, ok, err := readJ[RunResult](resP)
			if err != nil || !ok || !res.Stopped || res.ExitState != ExitProven {
				return fmt.Errorf("systemctl stop called before graceful result.json: res=%+v ok=%t err=%v", res, ok, err)
			}
			return nil
		}
		r.mu.Unlock()
		h, err := m.Start(ctx, id, mkSpec(id, "no-term", marker), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitFile(t, marker)
		if err := m.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := m.Stop(ctx, id); err != nil {
			t.Fatalf("double Stop=%v", err)
		}
		if res, err := h.Wait(ctx); err != nil || !res.Stopped || res.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", res, err)
		}
	})

	t.Run("stop-escalates-to-systemctl-on-crashed-supervisor-without-driver-json", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		pidFile := filepath.Join(t.TempDir(), "driver.pid")
		waitGate := filepath.Join(t.TempDir(), "release-sup")
		driverPID := func() int {
			b, err := os.ReadFile(pidFile)
			if err != nil {
				return 0
			}
			pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
			if err != nil || pid <= 0 {
				return 0
			}
			return pid
		}
		stopDriver := func() error {
			pid := driverPID()
			if pid == 0 {
				return errors.New("missing driver pid")
			}
			return terminateDriverGroup(pid, 150*time.Millisecond, 10*time.Millisecond)
		}
		defer func() {
			if driverPID() > 0 {
				_ = stopDriver()
			}
		}()
		// Model a systemd cgroup staying active while the setsid driver remains alive after supervisor exit.
		r.mu.Lock()
		r.cgroupLive = func(string) bool {
			pid := driverPID()
			return pid > 0 && !isDriverGroupDead(probeGroup(pid), pid)
		}
		r.onStop = func(string) error { return stopDriver() }
		r.mu.Unlock()
		m := mkMgr(t, stateDir, r, "crash-sup-before-driver-json", false,
			"DG_PID_FILE="+pidFile, "DG_SUP_WAIT_FILE="+waitGate)
		id := "req-sd-orphan"
		h, err := m.Start(ctx, id, mkSpec(id, "ok", ""), testReq(id))
		if err != nil {
			t.Fatal(err)
		}
		waitFile(t, pidFile)
		if err := writeFileAtomic(waitGate, []byte("go\n")); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, 3*time.Second, func() bool {
			_, err := m.ListLive(ctx)
			return errors.Is(err, ErrScopeNotLive) && strings.Contains(err.Error(), driverLockFile)
		}, "expected orphaned driver ErrScopeNotLive")
		if err := m.Stop(ctx, id); err != nil {
			t.Fatalf("Stop=%v", err)
		}
		if r.stopCount(h.Meta().UnitName) != 1 {
			t.Fatalf("stopCount=%d want 1", r.stopCount(h.Meta().UnitName))
		}
		if res, err := h.Wait(ctx); err != nil || !res.Stopped || res.ExitState != ExitProven {
			t.Fatalf("Wait=(%+v, %v)", res, err)
		}
	})

	t.Run("stop-fails-closed-when-systemctl-stop-fails", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m := mkMgr(t, stateDir, r, "run", false)
		id := "req-sd-stop-fail"
		unit, _ := m.UnitName(id)
		tok := strings.Repeat("a", 32)
		dir := m.scopeDir(id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(dir, metaFile), ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit, OwnerToken: tok,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
		}); err != nil {
			t.Fatal(err)
		}
		dlf, ok, err := tryLockFile(filepath.Join(dir, driverLockFile))
		if err != nil || !ok {
			t.Fatalf("lock driver: ok=%t err=%v", ok, err)
		}
		defer unlockFile(dlf)
		r.mu.Lock()
		r.units[unit] = &fakeUnit{desc: m.unitDescription(tok), live: true, loadState: "loaded", activeState: "active", subState: "running"}
		r.stopErr = errors.New("access denied")
		r.mu.Unlock()
		if err := m.Stop(ctx, id); !errors.Is(err, ErrTeardownFailed) {
			t.Fatalf("Stop=%v want ErrTeardownFailed", err)
		}
	})

	t.Run("stop-fails-closed-on-unproven-result-and-sweeps-live-unit", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m := mkMgr(t, stateDir, r, "run", false)
		id := "req-sd-unproven"
		unit, _ := m.UnitName(id)
		tok := strings.Repeat("b", 32)
		dir := m.scopeDir(id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(dir, metaFile), ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit, OwnerToken: tok,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
		}); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(dir, resultFile), RunResult{
			RequestID: id, CompletedAt: time.Now().UTC(), ExitCode: -1, ExitState: ExitUnproven,
			StdoutPath: filepath.Join(dir, stdoutFile), StderrPath: filepath.Join(dir, stderrFile),
			Error: ErrTeardownFailed.Error(),
		}); err != nil {
			t.Fatal(err)
		}
		r.mu.Lock()
		r.units[unit] = &fakeUnit{desc: m.unitDescription(tok), live: true, loadState: "loaded", activeState: "active", subState: "running"}
		r.mu.Unlock()

		if live, err := m.ListLive(ctx); err != nil || !live[id] {
			t.Fatalf("ListLive=(%v, %v) want live", live, err)
		}
		if rh, live, err := m.Reattach(ctx, id); err != nil || !live || rh == nil {
			t.Fatalf("Reattach=(%v, %t, %v) want live", rh, live, err)
		}
		r.mu.Lock()
		r.showErr = errors.New("dbus unavailable")
		r.mu.Unlock()
		if _, _, err := m.Reattach(ctx, id); err == nil || !strings.Contains(err.Error(), "dbus unavailable") {
			t.Fatalf("Reattach(showErr)=%v", err)
		}
		r.mu.Lock()
		r.showErr = nil
		r.mu.Unlock()
		if err := m.Stop(ctx, id); !errors.Is(err, ErrTeardownFailed) {
			t.Fatalf("Stop=%v want ErrTeardownFailed", err)
		}
		if r.stopCount(unit) != 1 {
			t.Fatalf("stopCount=%d want 1", r.stopCount(unit))
		}
	})

	t.Run("cross-statedir-isolation-and-foreign-unit-collision", func(t *testing.T) {
		r := newFakeSystemdRunner()
		defer r.close()
		mA, mB := mkMgr(t, t.TempDir(), r, "run", false), mkMgr(t, t.TempDir(), r, "run", false)
		id := "req-shared-id"
		uA, _ := mA.UnitName(id)
		uB, _ := mB.UnitName(id)
		if uA == uB {
			t.Fatalf("expected disjoint units, both %q", uA)
		}
		markerA, markerB := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
		if _, err := mA.Start(ctx, id, mkSpec(id, "no-term", markerA), testReq(id)); err != nil {
			t.Fatal(err)
		}
		if _, err := mB.Start(ctx, id, mkSpec(id, "no-term", markerB), testReq(id)); err != nil {
			t.Fatal(err)
		}
		waitFile(t, markerA)
		waitFile(t, markerB)
		liveA, err := mA.ListLive(ctx)
		if err != nil || len(liveA) != 1 || !liveA[id] {
			t.Fatalf("liveA=(%v, %v)", liveA, err)
		}
		liveB, err := mB.ListLive(ctx)
		if err != nil || len(liveB) != 1 || !liveB[id] {
			t.Fatalf("liveB=(%v, %v)", liveB, err)
		}
		if err := mA.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := mB.Stop(ctx, id); err != nil {
			t.Fatal(err)
		}

		// Foreign unit collision on Start, Reattach, and Stop must never call systemctl stop.
		fid := "req-foreign"
		funit, _ := mA.UnitName(fid)
		r.mu.Lock()
		r.units[funit] = &fakeUnit{desc: "foreign-service-owner", live: true, loadState: "loaded", activeState: "active", subState: "running"}
		r.mu.Unlock()
		if _, err := mA.Start(ctx, fid, mkSpec(fid, "ok", ""), testReq(fid)); !errors.Is(err, ErrScopeExists) {
			t.Fatalf("Start collision=%v want ErrScopeExists", err)
		}
		if _, _, err := mA.Reattach(ctx, fid); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("Reattach collision=%v want ErrScopeNotLive", err)
		}
		if err := mA.Stop(ctx, fid); !errors.Is(err, ErrScopeNotLive) && !errors.Is(err, ErrTeardownFailed) {
			t.Fatalf("Stop collision=%v", err)
		}
		if r.stopCount(funit) != 0 {
			t.Fatalf("must never call systemctl stop on foreign unit, got %d", r.stopCount(funit))
		}
		// Foreign owner token with same stateHash also rejected in ListLive.
		r.mu.Lock()
		r.units[funit].desc = mA.unitDescription("different-token-value")
		r.mu.Unlock()
		if _, err := mA.ListLive(ctx); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("ListLive foreign token=%v want ErrScopeNotLive", err)
		}
	})

	t.Run("delayed-unit-visibility-after-ambiguous-run-error", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m := mkMgr(t, stateDir, r, "run", false)
		id, driverMarker := "req-sd-delayed", filepath.Join(t.TempDir(), "driver.ran")
		probed := make(chan struct{})
		var probeOnce sync.Once
		r.mu.Lock()
		r.showHook = func(unit string) (string, error, bool) {
			if strings.HasSuffix(unit, id+".service") {
				probeOnce.Do(func() { close(probed) })
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nDescription=\n", nil, true
			}
			return "", nil, false
		}
		r.onRun = func(unit, desc, cmdPath string, cmdArgs, env []string) (bool, error) {
			r.wg.Add(1)
			go func() {
				defer r.wg.Done()
				<-probed
				time.Sleep(30 * time.Millisecond)
				_, _, _ = r.spawnUnit(unit, desc, cmdPath, cmdArgs, env)
			}()
			return true, errors.New("connection reset by peer")
		}
		r.mu.Unlock()

		if _, err := m.Start(ctx, id, mkSpec(id, "no-term", driverMarker), testReq(id)); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("Start=%v want ErrScopeNotLive", err)
		}
		dir := m.scopeDir(id)
		if _, err := os.Stat(filepath.Join(dir, metaFile)); err != nil {
			t.Fatalf("meta.json missing: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, stopRequestedFile)); err != nil {
			t.Fatalf("stop.requested missing: %v", err)
		}
		waitUntil(t, 3*time.Second, func() bool {
			res, ok, err := readJ[RunResult](filepath.Join(dir, resultFile))
			return err == nil && ok && res.Stopped && res.ExitState == ExitProven
		}, "delayed supervisor did not record Stopped/ExitProven")
		if _, err := os.Stat(driverMarker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("driver must never run, marker err=%v", err)
		}
	})

	t.Run("list-live-diskless-and-error-paths", func(t *testing.T) {
		r := newFakeSystemdRunner()
		defer r.close()
		m := mkMgr(t, t.TempDir(), r, "run", false)
		ownedUnit, _ := m.UnitName("req-diskless")
		foreignUnit, _ := m.UnitName("req-other")
		r.mu.Lock()
		r.units[ownedUnit] = &fakeUnit{desc: m.unitDescription("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), live: true, loadState: "loaded", activeState: "active", subState: "running"}
		r.units[foreignUnit] = &fakeUnit{desc: "unrelated service", live: true, loadState: "loaded", activeState: "active", subState: "running"}
		r.mu.Unlock()

		live, err := m.ListLive(ctx)
		if err != nil || !live["req-diskless"] || live["req-other"] || len(live) != 1 {
			t.Fatalf("ListLive=(%v, %v)", live, err)
		}
		if !r.hasCall("--full") {
			t.Fatal("expected --full in list-units call")
		}
		r.mu.Lock()
		r.listErr = errors.New("bus closed")
		r.mu.Unlock()
		if _, err := m.ListLive(ctx); err == nil {
			t.Fatal("expected list-units error")
		}
		r.mu.Lock()
		r.listErr = nil
		r.listOut = fmt.Sprintf("%s loaded mystery running %s\n", ownedUnit, m.unitDescription("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
		r.mu.Unlock()
		if _, err := m.ListLive(ctx); err == nil {
			t.Fatal("expected unknown list-units ActiveState error")
		}
		r.mu.Lock()
		r.listOut = ""
		r.showErr = errors.New("show boom")
		r.mu.Unlock()
		if _, err := m.probeSystemdUnit(ctx, ownedUnit); err == nil {
			t.Fatal("expected show error")
		}
		r.mu.Lock()
		r.showErr = nil
		r.showHook = func(string) (string, error, bool) {
			return "LoadState=loaded\nActiveState=mystery\nSubState=x\nDescription=\n", nil, true
		}
		r.mu.Unlock()
		if _, err := m.probeSystemdUnit(ctx, ownedUnit); err == nil {
			t.Fatal("expected unknown show ActiveState error")
		}
	})

	t.Run("mixed-backend-state-dir", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		mPG, err := NewManager(Config{
			StateDir: stateDir, SupervisorCommand: exe,
			SupervisorArgs: []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:  []string{"GO_WANT_SCOPE_SUPERVISOR=1", "DG_SUP_MODE=run"},
			Backend:        BackendProcessGroup, PollInterval: 15 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		mSD := mkMgr(t, stateDir, r, "run", false)
		pgID := "req-mixed-pg"
		hPG, err := mPG.Start(ctx, pgID, mkSpec(pgID, "slow", ""), testReq(pgID))
		if err != nil {
			t.Fatal(err)
		}
		if live, err := mSD.ListLive(ctx); err != nil || !live[pgID] {
			t.Fatalf("mSD.ListLive(pg)=(%v, %v)", live, err)
		}
		if rh, live, err := mSD.Reattach(ctx, pgID); err != nil || !live || rh == nil {
			t.Fatalf("mSD.Reattach(pg)=(%v, %t, %v)", rh, live, err)
		}
		if _, err := hPG.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			id        string
			writeRes  bool
			exitState ExitState
		}{
			{"req-sd-proven", true, ExitProven},
			{"req-sd-unprov", true, ExitUnproven},
			{"req-sd-nores", false, ""},
		} {
			sdDir := t.TempDir()
			mPG2, err := NewManager(Config{
				StateDir: sdDir, SupervisorCommand: exe,
				SupervisorArgs: []string{"-test.run=^TestScopeSupervisorHelper$"},
				SupervisorEnv:  []string{"GO_WANT_SCOPE_SUPERVISOR=1"},
				Backend:        BackendProcessGroup, PollInterval: 15 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			dir := mPG2.scopeDir(tc.id)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := writeJ(filepath.Join(dir, metaFile), ScopeMeta{
				RequestID: tc.id, Backend: BackendSystemd, UnitName: "deploy-guard-req-" + tc.id + ".service",
				OwnerToken: strings.Repeat("c", 32), StartedAt: time.Now().UTC(),
				Command: exe, DriverVerb: string(driver.VerbRun),
			}); err != nil {
				t.Fatal(err)
			}
			if tc.writeRes {
				if err := writeJ(filepath.Join(dir, resultFile), RunResult{
					RequestID: tc.id, CompletedAt: time.Now().UTC(), ExitCode: 0, ExitState: tc.exitState,
					StdoutPath: filepath.Join(dir, stdoutFile), StderrPath: filepath.Join(dir, stderrFile),
				}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := mPG2.ListLive(ctx); !errors.Is(err, ErrBackendUnavailable) {
				t.Errorf("%s ListLive=%v want ErrBackendUnavailable", tc.id, err)
			}
			if _, _, err := mPG2.Reattach(ctx, tc.id); !errors.Is(err, ErrBackendUnavailable) {
				t.Errorf("%s Reattach=%v want ErrBackendUnavailable", tc.id, err)
			}
		}
	})

	t.Run("validation-and-start-cancel", func(t *testing.T) {
		r := newFakeSystemdRunner()
		defer r.close()
		autoMgr, err := NewManager(Config{
			StateDir: t.TempDir(), SupervisorCommand: exe,
			SupervisorArgs: []string{"-test.run=^TestScopeSupervisorHelper$"},
			SupervisorEnv:  []string{"GO_WANT_SCOPE_SUPERVISOR=1"},
			Backend:        BackendAuto, Runner: r,
		})
		if err != nil || autoMgr.backend != BackendSystemd {
			t.Fatalf("BackendAuto+Runner=(%v, %v)", autoMgr, err)
		}
		for _, cfg := range []Config{
			{StateDir: t.TempDir(), SupervisorCommand: exe, SystemdRunPath: "rel", Runner: r},
			{StateDir: t.TempDir(), SupervisorCommand: exe, SystemctlPath: "rel", Runner: r},
		} {
			if _, err := NewManager(cfg); !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("cfg=%+v err=%v want ErrInvalidConfig", cfg, err)
			}
		}
		unsafeDir := filepath.Join(t.TempDir(), "has space")
		mUnsafe := mkMgr(t, unsafeDir, r, "run", false)
		sUnsafe := mkSpec("req-unsafe", "ok", "")
		sUnsafe.Limits = Limits{ProtectSystem: "strict"}
		if _, err := mUnsafe.Start(ctx, "req-unsafe", sUnsafe, testReq("req-unsafe")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("unsafe dir=%v want ErrInvalidConfig", err)
		}
		if _, err := os.Stat(unsafeDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unsafe dir should not be created: %v", err)
		}
		mBadEnv := mkMgr(t, t.TempDir(), r, "run", false, "BAD-KEY=1")
		if _, err := mBadEnv.Start(ctx, "req-badenv", mkSpec("req-badenv", "ok", ""), testReq("req-badenv")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("bad env=%v want ErrInvalidConfig", err)
		}

		// exit-early preserves dir and stop.requested and returns ErrScopeNotLive.
		mEarly := mkMgr(t, t.TempDir(), r, "exit-early", false)
		if _, err := mEarly.Start(ctx, "req-sd-early", mkSpec("req-sd-early", "ok", ""), testReq("req-sd-early")); !errors.Is(err, ErrScopeNotLive) {
			t.Fatalf("exit-early=%v want ErrScopeNotLive", err)
		}
		earlyDir := mEarly.scopeDir("req-sd-early")
		if _, err := os.Stat(filepath.Join(earlyDir, stopRequestedFile)); err != nil {
			t.Fatalf("stop.requested missing on exit-early: %v", err)
		}

		// Start(ctx) cancel after systemd-run succeeds writes stop.requested and stops owned unit.
		mCancel := mkMgr(t, t.TempDir(), r, "run", false)
		cID := "req-sd-cancel"
		cUnit, _ := mCancel.UnitName(cID)
		cctx, cancel := context.WithCancel(ctx)
		r.mu.Lock()
		r.onRun = func(unit, desc, _ string, _, _ []string) (bool, error) {
			r.mu.Lock()
			r.units[unit] = &fakeUnit{desc: desc, live: true, loadState: "loaded", activeState: "active", subState: "running"}
			r.mu.Unlock()
			cancel()
			return true, nil
		}
		r.mu.Unlock()
		if _, err := mCancel.Start(cctx, cID, mkSpec(cID, "ok", ""), testReq(cID)); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start cancel=%v want context.Canceled", err)
		}
		if _, err := os.Stat(filepath.Join(mCancel.scopeDir(cID), stopRequestedFile)); err != nil {
			t.Fatalf("stop.requested missing on cancel: %v", err)
		}
		if r.stopCount(cUnit) != 1 {
			t.Fatalf("expected owned unit stop on cancel, got %d", r.stopCount(cUnit))
		}
	})

	t.Run("stop-recovers-after-interrupted-stop-before-result", func(t *testing.T) {
		r, stateDir := newFakeSystemdRunner(), t.TempDir()
		defer r.close()
		m := mkMgr(t, stateDir, r, "run", false)
		id := "req-sd-interrupted"
		unit, _ := m.UnitName(id)
		tok := strings.Repeat("c", 32)
		dir := m.scopeDir(id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := writeJ(filepath.Join(dir, metaFile), ScopeMeta{
			RequestID: id, Backend: BackendSystemd, UnitName: unit, OwnerToken: tok,
			StartedAt: time.Now().UTC(), Command: exe, DriverVerb: string(driver.VerbRun),
			TeardownGraceNs: int64(50 * time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
		r.mu.Lock()
		r.units[unit] = &fakeUnit{desc: m.unitDescription(tok), live: true, loadState: "loaded", activeState: "active", subState: "running"}
		sctx, cancel := context.WithCancel(ctx)
		var failedOnce bool
		r.onStop = func(u string) error {
			if u == unit {
				r.mu.Lock()
				r.showHook = func(su string) (string, error, bool) {
					r.mu.Lock()
					defer r.mu.Unlock()
					if su == unit && !failedOnce {
						failedOnce = true
						return "", context.Canceled, true
					}
					return "", nil, false
				}
				r.mu.Unlock()
				cancel()
			}
			return nil
		}
		r.mu.Unlock()

		// First Stop cancels after systemctl stop finishes but before result.json is written.
		if err := m.Stop(sctx, id); err == nil {
			t.Fatal("expected interrupted Stop to fail")
		}
		if _, err := os.Stat(filepath.Join(dir, stopRequestedFile)); err != nil {
			t.Fatalf("stop.requested missing after interrupted Stop: %v", err)
		}
		if _, ok, err := readJ[RunResult](filepath.Join(dir, resultFile)); err != nil || ok {
			t.Fatalf("result.json should be absent after interrupted Stop: ok=%t err=%v", ok, err)
		}
		// Retry on a dead unit with stop.requested present finalizes Stopped/ExitProven.
		if err := m.Stop(ctx, id); err != nil {
			t.Fatalf("retry Stop=%v want nil", err)
		}
		rh, live, err := m.Reattach(ctx, id)
		if err != nil || live || rh == nil {
			t.Fatalf("Reattach after recovery=(%v, %t, %v)", rh, live, err)
		}
		if res, err := rh.Wait(ctx); err != nil || !res.Stopped || res.ExitState != ExitProven {
			t.Fatalf("Wait after recovery=(%+v, %v)", res, err)
		}
		if err := m.Stop(ctx, id); err != nil {
			t.Fatalf("idempotent Stop=%v want nil", err)
		}
		if r.stopCount(unit) != 1 {
			t.Fatalf("expected exactly 1 systemctl stop, got %d", r.stopCount(unit))
		}
	})
}

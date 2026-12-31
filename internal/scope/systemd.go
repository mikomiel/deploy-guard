package scope

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const (
	defaultSystemdRunPath = "/usr/bin/systemd-run"
	defaultSystemctlPath  = "/usr/bin/systemctl"
	systemdRuntimeDir     = "/run/systemd/system"
	systemdProbeTimeout   = 2 * time.Second
	maxCommandOutputBytes = 1 << 20
)

var (
	systemdRunCandidates = []string{"/usr/bin/systemd-run", "/bin/systemd-run"}
	systemctlCandidates  = []string{"/usr/bin/systemctl", "/bin/systemctl"}
	envKeyRE             = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// CommandRunner executes host systemd commands for BackendSystemd.
// When nil, Manager invokes local systemd-run and systemctl binaries directly.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (stdout, stderr []byte, err error)
}

type boundedBuf struct {
	buf   bytes.Buffer
	limit int
}

func (b *boundedBuf) Write(p []byte) (int, error) {
	orig := len(p)
	if rem := b.limit - b.buf.Len(); rem > 0 {
		if len(p) > rem {
			p = p[:rem]
		}
		_, _ = b.buf.Write(p)
	}
	return orig, nil
}

type execCommandRunner struct{}

func (execCommandRunner) Run(ctx context.Context, name string, args ...string) (stdout, stderr []byte, err error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out := &boundedBuf{limit: maxCommandOutputBytes}
	errBuf := &boundedBuf{limit: maxCommandOutputBytes}
	cmd.Stdout = out
	cmd.Stderr = errBuf
	err = cmd.Run()
	return out.buf.Bytes(), errBuf.buf.Bytes(), err
}

func resolveLocalSystemd(user bool, runPath, ctlPath string) (string, string, bool) {
	if runtime.GOOS != "linux" {
		return "", "", false
	}
	if !user && os.Geteuid() != 0 {
		return "", "", false
	}
	fi, err := os.Stat(systemdRuntimeDir)
	if err != nil || !fi.IsDir() {
		return "", "", false
	}
	resolvedRun := findSystemdBinary(runPath, systemdRunCandidates)
	resolvedCtl := findSystemdBinary(ctlPath, systemctlCandidates)
	if resolvedRun == "" || resolvedCtl == "" {
		return "", "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), systemdProbeTimeout)
	defer cancel()
	args := []string{"is-system-running"}
	if user {
		args = []string{"--user", "is-system-running"}
	}
	stdout, _, err := execCommandRunner{}.Run(ctx, resolvedCtl, args...)
	if ctx.Err() != nil {
		return "", "", false
	}
	state := strings.TrimSpace(string(stdout))
	if err == nil && (state == "running" || state == "degraded") {
		return resolvedRun, resolvedCtl, true
	}
	if ee, ok := errors.AsType[*exec.ExitError](err); ok && ee.ExitCode() == 1 && state == "degraded" {
		return resolvedRun, resolvedCtl, true
	}
	return "", "", false
}

func findSystemdBinary(explicit string, candidates []string) string {
	if explicit != "" {
		if isExecutableFile(explicit) {
			return explicit
		}
		return ""
	}
	for _, p := range candidates {
		if isExecutableFile(p) {
			return p
		}
	}
	return ""
}

func isExecutableFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0
}

func validEnvKV(kv string) bool {
	idx := strings.IndexByte(kv, '=')
	return idx > 0 && envKeyRE.MatchString(kv[:idx])
}

func isLiveActiveState(state string) bool {
	switch state {
	case "activating", "active", "reloading", "deactivating", "maintenance":
		return true
	default:
		return false
	}
}

func (m *Manager) systemctlArgs(args ...string) []string {
	if m.systemdUser {
		return append([]string{"--user"}, args...)
	}
	return args
}

func (m *Manager) buildSystemdRunArgs(unit, dir string, limits Limits, grace time.Duration) ([]string, error) {
	for _, kv := range m.supEnv {
		if !validEnvKV(kv) {
			return nil, fmt.Errorf("%w: supervisor env entry", ErrInvalidConfig)
		}
	}
	stopTimeoutSec := int(math.Ceil(max(2*grace+5*time.Second, 15*time.Second).Seconds()))
	args := make([]string, 0, 16+len(m.supEnv)+len(m.supArgs))
	if m.systemdUser {
		args = append(args, "--user")
	}
	args = append(args,
		"--quiet",
		"--collect",
		"--unit="+unit,
		"--description=deploy-guard scope "+unit,
		"--property=Type=exec",
		"--property=KillMode=control-group",
		"--property=SendSIGKILL=yes",
		fmt.Sprintf("--property=TimeoutStopSec=%ds", stopTimeoutSec),
	)
	if limits.MemoryHigh != "" || limits.MemoryMax != "" {
		args = append(args, "--property=MemoryAccounting=yes")
	}
	if limits.MemoryHigh != "" {
		args = append(args, "--property=MemoryHigh="+limits.MemoryHigh)
	}
	if limits.MemoryMax != "" {
		args = append(args, "--property=MemoryMax="+limits.MemoryMax)
	}
	if limits.ProtectSystem != "" {
		if strings.ContainsAny(dir, " \t\v\f\"'\\%") {
			return nil, fmt.Errorf("%w: unsafe scope dir for ProtectSystem", ErrInvalidConfig)
		}
		args = append(args,
			"--property=ProtectSystem="+limits.ProtectSystem,
			"--property=ReadWritePaths="+dir,
		)
	}
	for _, kv := range m.supEnv {
		args = append(args, "--setenv="+kv)
	}
	args = append(args, "--", m.supCmd)
	args = append(args, m.supArgs...)
	args = append(args, dir)
	return args, nil
}

func (m *Manager) startSystemd(ctx context.Context, unit, dir string, args []string, grace time.Duration) (bool, error) {
	if _, _, err := m.runner.Run(ctx, m.systemdRunPath, args...); err != nil {
		if ctx.Err() != nil {
			_ = writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			return true, ctx.Err()
		}
		live, lerr := m.systemdUnitLive(context.Background(), unit)
		if lerr != nil || live {
			_ = writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			if lerr != nil {
				return true, fmt.Errorf("%w: systemd-run: %w", ErrScopeNotLive, errors.Join(err, lerr))
			}
			return true, fmt.Errorf("%w: systemd-run: %w", ErrScopeNotLive, err)
		}
		return false, fmt.Errorf("%w: systemd-run: %w", ErrScopeNotLive, err)
	}

	supLockP := filepath.Join(dir, supervisorLockFile)
	resP := filepath.Join(dir, resultFile)
	stopP := filepath.Join(dir, stopRequestedFile)
	checkReady := func() (bool, error) {
		if held, _, err := isFileLocked(supLockP); err != nil {
			return false, err
		} else if held {
			return true, nil
		}
		if _, ok, err := readJ[RunResult](resP); err != nil {
			return false, err
		} else if ok {
			return true, nil
		}
		return false, nil
	}

	timer := time.NewTimer(readyTimeout)
	defer timer.Stop()
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for {
		if ready, rerr := checkReady(); rerr != nil {
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			return true, rerr
		} else if ready {
			return true, nil
		}
		live, lerr := m.systemdUnitLive(ctx, unit)
		if lerr != nil {
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			if ctx.Err() != nil {
				return true, ctx.Err()
			}
			return true, lerr
		}
		if !live {
			if ready, rerr := checkReady(); rerr != nil {
				_ = writeFileAtomic(stopP, []byte("1\n"))
				m.stopUnitBestEffort(unit, grace)
				return true, rerr
			} else if ready {
				return true, nil
			}
			return false, fmt.Errorf("%w: systemd unit exited before supervisor ready", ErrScopeNotLive)
		}
		select {
		case <-ctx.Done():
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			return true, ctx.Err()
		case <-timer.C:
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, grace)
			return true, fmt.Errorf("%w: ready timed out", ErrScopeNotLive)
		case <-tick.C:
		}
	}
}

func (m *Manager) systemdUnitLive(ctx context.Context, unit string) (bool, error) {
	stdout, stderr, err := m.runner.Run(ctx, m.systemctlPath, m.systemctlArgs(
		"show", "--no-pager",
		"--property=LoadState",
		"--property=ActiveState",
		"--property=SubState",
		"--", unit,
	)...)
	if err != nil {
		if msg := strings.TrimSpace(string(stderr)); msg != "" {
			return false, fmt.Errorf("systemctl show %s: %w: %s", unit, err, msg)
		}
		return false, fmt.Errorf("systemctl show %s: %w", unit, err)
	}
	var (
		loadState, activeState string
		sawLoad, sawActive     bool
	)
	for _, rawLine := range strings.Split(string(stdout), "\n") {
		line := strings.TrimSuffix(rawLine, "\r")
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return false, fmt.Errorf("systemctl show %s: malformed line", unit)
		}
		switch k {
		case "LoadState":
			loadState, sawLoad = v, true
		case "ActiveState":
			activeState, sawActive = v, true
		}
	}
	if !sawLoad || !sawActive {
		return false, fmt.Errorf("systemctl show %s: missing LoadState or ActiveState", unit)
	}
	if loadState == "not-found" {
		return false, nil
	}
	if isLiveActiveState(activeState) {
		return true, nil
	}
	if activeState == "inactive" || activeState == "failed" {
		return false, nil
	}
	return false, fmt.Errorf("systemctl show %s: unknown ActiveState %q", unit, activeState)
}

func (m *Manager) systemdListLiveUnits(ctx context.Context) (map[string]bool, error) {
	stdout, stderr, err := m.runner.Run(ctx, m.systemctlPath, m.systemctlArgs(
		"list-units",
		"--type=service",
		"--state=activating,active,reloading,deactivating,maintenance",
		"--full",
		"--plain",
		"--no-legend",
		"--no-pager",
		"--", m.unitPrefix+"*.service",
	)...)
	if err != nil {
		if msg := strings.TrimSpace(string(stderr)); msg != "" {
			return nil, fmt.Errorf("systemctl list-units: %w: %s", err, msg)
		}
		return nil, fmt.Errorf("systemctl list-units: %w", err)
	}
	live := map[string]bool{}
	for _, rawLine := range strings.Split(string(stdout), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			return nil, fmt.Errorf("systemctl list-units: malformed line")
		}
		unit := fields[0]
		if !strings.HasPrefix(unit, m.unitPrefix) || !strings.HasSuffix(unit, ".service") {
			return nil, fmt.Errorf("systemctl list-units: unexpected unit %q", unit)
		}
		id := strings.TrimSuffix(strings.TrimPrefix(unit, m.unitPrefix), ".service")
		if !isLiveActiveState(fields[2]) {
			return nil, fmt.Errorf("systemctl list-units: unknown ActiveState %q for %s", fields[2], unit)
		}
		if validScopeID(id) {
			live[id] = true
		}
	}
	return live, nil
}

func (m *Manager) stopUnitAndVerifyDead(ctx context.Context, unit string, grace time.Duration) error {
	live, err := m.systemdUnitLive(ctx, unit)
	if err != nil {
		return err
	}
	if !live {
		return nil
	}
	if _, stderr, err := m.runner.Run(ctx, m.systemctlPath, m.systemctlArgs("stop", "--", unit)...); err != nil {
		live, lerr := m.systemdUnitLive(ctx, unit)
		if lerr != nil {
			return errors.Join(err, lerr)
		}
		if live {
			if msg := strings.TrimSpace(string(stderr)); msg != "" {
				return fmt.Errorf("systemctl stop %s: %w: %s", unit, err, msg)
			}
			return fmt.Errorf("systemctl stop %s: %w", unit, err)
		}
	}
	dl := time.Now().Add(max(grace, time.Second))
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for {
		live, err := m.systemdUnitLive(ctx, unit)
		if err != nil {
			return err
		}
		if !live {
			return nil
		}
		if !time.Now().Before(dl) {
			return fmt.Errorf("%w: systemd unit %s still active after stop", ErrTeardownFailed, unit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (m *Manager) stopUnitBestEffort(unit string, grace time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), max(2*grace, minStopTimeout))
	defer cancel()
	_ = m.stopUnitAndVerifyDead(ctx, unit, grace)
}

func (m *Manager) verifySystemdStopped(ctx context.Context, meta ScopeMeta, resP string, grace time.Duration) error {
	resErr := checkStoppedResult(resP)
	live, lerr := m.systemdUnitLive(ctx, meta.UnitName)
	if resErr != nil {
		if lerr != nil || live {
			m.stopUnitBestEffort(meta.UnitName, grace)
		}
		return resErr
	}
	if lerr != nil {
		return fmt.Errorf("%w: %w", ErrTeardownFailed, lerr)
	}
	if !live {
		return nil
	}
	dl := time.Now().Add(grace)
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for live && time.Now().Before(dl) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		live, lerr = m.systemdUnitLive(ctx, meta.UnitName)
		if lerr != nil {
			return fmt.Errorf("%w: %w", ErrTeardownFailed, lerr)
		}
	}
	if live {
		if err := m.stopUnitAndVerifyDead(ctx, meta.UnitName, grace); err != nil {
			return fmt.Errorf("%w: %w", ErrTeardownFailed, err)
		}
	}
	return nil
}

func (m *Manager) stopSystemdUnit(ctx context.Context, id string, meta ScopeMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	grace := time.Duration(meta.TeardownGraceNs)
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	if err := m.stopUnitAndVerifyDead(ctx, meta.UnitName, grace); err != nil {
		return fmt.Errorf("%w: %w", ErrTeardownFailed, err)
	}
	dir := m.scopeDir(id)
	resP := filepath.Join(dir, resultFile)
	supLock, locked, err := tryLockFileRetry(filepath.Join(dir, supervisorLockFile), 500*time.Millisecond, 5*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("%w: supervisor lock busy during unit teardown", ErrTeardownFailed)
	}
	defer unlockFile(supLock)

	if _, ok, err := readJ[RunResult](resP); err != nil {
		return err
	} else if ok {
		return checkStoppedResult(resP)
	}
	held, lerr := waitFileUnlocked(filepath.Join(dir, driverLockFile), grace, m.poll)
	if lerr != nil || held {
		return fmt.Errorf("%w: driver lock still held after unit stop (held=%t err=%v)", ErrTeardownFailed, held, lerr)
	}
	return writeJ(resP, RunResult{
		RequestID: id, CompletedAt: time.Now().UTC(), ExitCode: -1,
		ExitState: ExitProven, Stopped: true,
		StdoutPath: filepath.Join(dir, stdoutFile), StderrPath: filepath.Join(dir, stderrFile),
	})
}

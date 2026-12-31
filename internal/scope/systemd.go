package scope

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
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
	maxRunnerOutputBytes  = 1 << 20
	systemdProbeTimeout   = 2 * time.Second
	systemdDescPrefix     = "deploy-guard scope "
)

var envKeyRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// CommandRunner executes a systemd command without a shell.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (stdout, stderr []byte, err error)
}

type execCommandRunner struct{}

func (execCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out := &boundedBuf{limit: maxRunnerOutputBytes}
	errb := &boundedBuf{limit: maxRunnerOutputBytes}
	cmd.Stdout = out
	cmd.Stderr = errb
	err := cmd.Run()
	return out.Bytes(), errb.Bytes(), err
}

type boundedBuf struct {
	limit int
	buf   bytes.Buffer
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

func (b *boundedBuf) Bytes() []byte { return b.buf.Bytes() }

type unitProbe struct {
	live, loaded bool
	description  string
}

func resolveLocalSystemd(user bool, runPath, ctlPath string) (string, string, bool) {
	if runtime.GOOS != "linux" {
		return "", "", false
	}
	if !user && os.Geteuid() != 0 {
		return "", "", false
	}
	if fi, err := os.Stat("/run/systemd/system"); err != nil || !fi.IsDir() {
		return "", "", false
	}
	rp := pickFixedExec(runPath, "/usr/bin/systemd-run", "/bin/systemd-run")
	cp := pickFixedExec(ctlPath, "/usr/bin/systemctl", "/bin/systemctl")
	if rp == "" || cp == "" {
		return "", "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), systemdProbeTimeout)
	defer cancel()
	args := []string{"is-system-running"}
	if user {
		args = []string{"--user", "is-system-running"}
	}
	stdout, _, err := (execCommandRunner{}).Run(ctx, cp, args...)
	state := strings.TrimSpace(string(stdout))
	if err == nil {
		return rp, cp, state == "running" || state == "degraded"
	}
	if ee, ok := errors.AsType[*exec.ExitError](err); ok && ee.ExitCode() == 1 && state == "degraded" {
		return rp, cp, true
	}
	return "", "", false
}

func pickFixedExec(override string, defaults ...string) string {
	if override != "" {
		if isExecutableFile(override) {
			return override
		}
		return ""
	}
	for _, p := range defaults {
		if isExecutableFile(p) {
			return p
		}
	}
	return ""
}

func isExecutableFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.Mode().IsRegular() && fi.Mode()&0o111 != 0
}

func newOwnerToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func validEnvKV(kv string) bool {
	idx := strings.IndexByte(kv, '=')
	return idx > 0 && envKeyRE.MatchString(kv[:idx])
}

func (m *Manager) unitScopePrefix() string {
	return m.unitPrefix + m.stateHash + "-"
}

func (m *Manager) unitDescription(ownerToken string) string {
	return systemdDescPrefix + m.stateHash + " " + ownerToken
}

func (m *Manager) unitOwned(p unitProbe, ownerToken string) bool {
	return m.descOwned(p.description, ownerToken)
}

func (m *Manager) descOwned(desc, ownerToken string) bool {
	return ownerToken != "" && desc == m.unitDescription(ownerToken)
}

func (m *Manager) systemctlArgs(rest ...string) []string {
	if m.systemdUser {
		return append([]string{"--user"}, rest...)
	}
	return rest
}

func (m *Manager) buildSystemdRunArgs(unit, dir, ownerToken string, limits Limits, grace time.Duration) ([]string, error) {
	if ownerToken == "" {
		return nil, fmt.Errorf("%w: missing owner token", ErrInvalidConfig)
	}
	for _, kv := range m.supEnv {
		if !validEnvKV(kv) {
			return nil, fmt.Errorf("%w: supervisor env entry", ErrInvalidConfig)
		}
	}
	if limits.ProtectSystem != "" && strings.ContainsAny(dir, " \t\v\f\"'\\%") {
		return nil, fmt.Errorf("%w: scope dir unsafe for ReadWritePaths", ErrInvalidConfig)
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
		"--description="+m.unitDescription(ownerToken),
		"--property=Type=exec",
		"--property=KillMode=control-group",
		"--property=SendSIGKILL=yes",
		fmt.Sprintf("--property=TimeoutStopSec=%ds", stopTimeoutSec),
	)
	if limits.MemoryHigh != "" || limits.MemoryMax != "" {
		args = append(args, "--property=MemoryAccounting=yes")
		if limits.MemoryHigh != "" {
			args = append(args, "--property=MemoryHigh="+limits.MemoryHigh)
		}
		if limits.MemoryMax != "" {
			args = append(args, "--property=MemoryMax="+limits.MemoryMax)
		}
	}
	if limits.ProtectSystem != "" {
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

func (m *Manager) startSystemd(ctx context.Context, dir, unit, ownerToken string, args []string, grace time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, stderr, err := m.runner.Run(ctx, m.systemdRunPath, args...)
	// Once systemd-run is invoked, keep dir/meta/spec/request intact on every exit path.
	stopP := filepath.Join(dir, stopRequestedFile)
	if err != nil {
		_ = writeFileAtomic(stopP, []byte("1\n"))
		pctx, cancel := context.WithTimeout(context.Background(), max(grace, systemdProbeTimeout))
		p, lerr := m.probeSystemdUnit(pctx, unit)
		cancel()
		if lerr == nil && p.live && m.unitOwned(p, ownerToken) {
			m.stopUnitBestEffort(unit, ownerToken, grace)
		} else if lerr == nil && p.live && !m.unitOwned(p, ownerToken) {
			return true, fmt.Errorf("%w: unit collision with unowned %s: %w", ErrScopeExists, unit, formatCmdErr(err, stderr))
		}
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if lerr != nil {
			return true, fmt.Errorf("%w: systemd-run: %w", ErrScopeNotLive, errors.Join(formatCmdErr(err, stderr), lerr))
		}
		return true, fmt.Errorf("%w: systemd-run: %w", ErrScopeNotLive, formatCmdErr(err, stderr))
	}

	supLockP, resP := filepath.Join(dir, supervisorLockFile), filepath.Join(dir, resultFile)
	timer := time.NewTimer(readyTimeout)
	defer timer.Stop()
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for {
		if ready, rerr := scopeReady(supLockP, resP); rerr != nil {
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, ownerToken, grace)
			return true, rerr
		} else if ready {
			return true, nil
		}
		p, lerr := m.probeSystemdUnit(ctx, unit)
		if lerr != nil {
			_ = writeFileAtomic(stopP, []byte("1\n"))
			if ctx.Err() != nil {
				m.stopUnitBestEffort(unit, ownerToken, grace)
			}
			return true, ctxErrOr(ctx, lerr)
		}
		if p.live && !m.unitOwned(p, ownerToken) {
			_ = writeFileAtomic(stopP, []byte("1\n"))
			return true, fmt.Errorf("%w: unit %s owned by another scope", ErrScopeExists, unit)
		}
		if !p.live {
			if ready, rerr := scopeReady(supLockP, resP); rerr == nil && ready {
				return true, nil
			} else if rerr != nil {
				_ = writeFileAtomic(stopP, []byte("1\n"))
				return true, rerr
			}
			_ = writeFileAtomic(stopP, []byte("1\n"))
			return true, fmt.Errorf("%w: systemd unit exited before supervisor ready", ErrScopeNotLive)
		}
		select {
		case <-ctx.Done():
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, ownerToken, grace)
			return true, ctx.Err()
		case <-timer.C:
			_ = writeFileAtomic(stopP, []byte("1\n"))
			m.stopUnitBestEffort(unit, ownerToken, grace)
			return true, fmt.Errorf("%w: ready timed out", ErrScopeNotLive)
		case <-tick.C:
		}
	}
}

func scopeReady(supLockP, resP string) (bool, error) {
	if held, _, err := isFileLocked(supLockP); err != nil {
		return false, err
	} else if held {
		return true, nil
	}
	if _, err := os.Stat(resP); err == nil {
		return true, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return false, nil
}

func (m *Manager) probeSystemdUnit(ctx context.Context, unit string) (unitProbe, error) {
	stdout, stderr, err := m.runner.Run(ctx, m.systemctlPath,
		m.systemctlArgs("show", "--no-pager",
			"--property=LoadState", "--property=ActiveState",
			"--property=SubState", "--property=Description",
			"--", unit)...)
	if err != nil {
		return unitProbe{}, fmt.Errorf("systemctl show %s: %w", unit, formatCmdErr(err, stderr))
	}
	var loadState, activeState, desc string
	for raw := range strings.SplitSeq(string(stdout), "\n") {
		line := strings.TrimSuffix(raw, "\r")
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return unitProbe{}, fmt.Errorf("systemctl show %s: malformed line %q", unit, line)
		}
		switch k {
		case "LoadState":
			loadState = v
		case "ActiveState":
			activeState = v
		case "Description":
			desc = v
		}
	}
	if loadState == "" || activeState == "" {
		return unitProbe{}, fmt.Errorf("systemctl show %s: missing LoadState or ActiveState", unit)
	}
	live, ok := classifyActiveState(activeState)
	if !ok {
		return unitProbe{}, fmt.Errorf("systemctl show %s: unknown ActiveState %q", unit, activeState)
	}
	if loadState == "not-found" {
		return unitProbe{live: false, loaded: false, description: desc}, nil
	}
	return unitProbe{live: live, loaded: true, description: desc}, nil
}

func classifyActiveState(state string) (live, ok bool) {
	switch state {
	case "activating", "active", "reloading", "deactivating", "maintenance":
		return true, true
	case "inactive", "failed":
		return false, true
	default:
		return false, false
	}
}

func (m *Manager) systemdUnitLive(ctx context.Context, unit, ownerToken string) (bool, error) {
	p, err := m.probeSystemdUnit(ctx, unit)
	if err != nil {
		return false, err
	}
	if !p.live {
		return false, nil
	}
	if !m.unitOwned(p, ownerToken) {
		return false, fmt.Errorf("%w: systemd unit %s belongs to another owner", ErrScopeNotLive, unit)
	}
	return true, nil
}

func (m *Manager) systemdListLiveUnits(ctx context.Context) (map[string]string, error) {
	prefix := m.unitScopePrefix()
	stdout, stderr, err := m.runner.Run(ctx, m.systemctlPath,
		m.systemctlArgs("list-units",
			"--type=service",
			"--state=activating,active,reloading,deactivating,maintenance",
			"--full", "--plain", "--no-legend", "--no-pager",
			"--", prefix+"*.service")...)
	if err != nil {
		return nil, fmt.Errorf("systemctl list-units: %w", formatCmdErr(err, stderr))
	}
	out := map[string]string{}
	stateDescPrefix := systemdDescPrefix + m.stateHash + " "
	for raw := range strings.SplitSeq(string(stdout), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 {
			return nil, fmt.Errorf("systemctl list-units: malformed line %q", line)
		}
		unit, active := fields[0], fields[2]
		if !strings.HasPrefix(unit, prefix) || !strings.HasSuffix(unit, ".service") {
			return nil, fmt.Errorf("systemctl list-units: unexpected unit %q", unit)
		}
		live, ok := classifyActiveState(active)
		if !ok {
			return nil, fmt.Errorf("systemctl list-units: unknown ActiveState %q for %s", active, unit)
		}
		if !live {
			continue
		}
		id := strings.TrimSuffix(strings.TrimPrefix(unit, prefix), ".service")
		if !validScopeID(id) {
			continue
		}
		desc := strings.Join(fields[4:], " ")
		if !strings.HasPrefix(desc, stateDescPrefix) {
			continue
		}
		out[id] = desc
	}
	return out, nil
}

func (m *Manager) stopUnitBestEffort(unit, ownerToken string, grace time.Duration) {
	bctx, cancel := context.WithTimeout(context.Background(), max(2*grace, 10*time.Second))
	defer cancel()
	_ = m.stopUnitAndVerifyDead(bctx, unit, ownerToken, grace)
}

func (m *Manager) stopUnitAndVerifyDead(ctx context.Context, unit, ownerToken string, grace time.Duration) error {
	p, err := m.probeSystemdUnit(ctx, unit)
	if err != nil {
		return err
	}
	if !p.live {
		return nil
	}
	if !m.unitOwned(p, ownerToken) {
		return fmt.Errorf("%w: refusing to stop unowned systemd unit %s", ErrTeardownFailed, unit)
	}
	_, stderr, stopErr := m.runner.Run(ctx, m.systemctlPath, m.systemctlArgs("stop", "--", unit)...)
	if stopErr != nil {
		p, perr := m.probeSystemdUnit(ctx, unit)
		if perr != nil {
			return fmt.Errorf("%w: systemctl stop %s: %w", ErrTeardownFailed, unit, errors.Join(formatCmdErr(stopErr, stderr), perr))
		}
		if !p.live {
			return nil
		}
		if !m.unitOwned(p, ownerToken) {
			return fmt.Errorf("%w: refusing to stop unowned systemd unit %s", ErrTeardownFailed, unit)
		}
		return fmt.Errorf("%w: systemctl stop %s: %w", ErrTeardownFailed, unit, formatCmdErr(stopErr, stderr))
	}
	dl := time.Now().Add(max(grace, time.Second))
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for {
		p, perr := m.probeSystemdUnit(ctx, unit)
		if perr != nil {
			return fmt.Errorf("%w: probe after stop %s: %w", ErrTeardownFailed, unit, perr)
		}
		if !p.live {
			return nil
		}
		if !m.unitOwned(p, ownerToken) {
			return fmt.Errorf("%w: unit %s replaced by another owner during stop", ErrTeardownFailed, unit)
		}
		if !time.Now().Before(dl) {
			return fmt.Errorf("%w: systemd unit %s still live after stop", ErrTeardownFailed, unit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (m *Manager) verifySystemdStopped(ctx context.Context, meta ScopeMeta, resP string) error {
	resErr := checkStoppedResult(resP)
	grace := time.Duration(meta.TeardownGraceNs)
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	live, lerr := m.systemdUnitLive(ctx, meta.UnitName, meta.OwnerToken)
	if resErr != nil {
		if lerr != nil || live {
			if !errors.Is(lerr, ErrScopeNotLive) {
				m.stopUnitBestEffort(meta.UnitName, meta.OwnerToken, grace)
			}
		}
		if lerr != nil {
			return errors.Join(resErr, lerr)
		}
		return resErr
	}
	if lerr != nil {
		return lerr
	}
	if !live {
		return nil
	}
	// Supervisor already recorded ExitProven; give PID 1 a brief window to reap it before issuing stop.
	dl := time.Now().Add(min(max(grace, 250*time.Millisecond), 500*time.Millisecond))
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for time.Now().Before(dl) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		live, lerr = m.systemdUnitLive(ctx, meta.UnitName, meta.OwnerToken)
		if lerr != nil {
			return lerr
		}
		if !live {
			return nil
		}
	}
	return m.stopUnitAndVerifyDead(ctx, meta.UnitName, meta.OwnerToken, grace)
}

func (m *Manager) stopSystemdUnit(ctx context.Context, id string, meta ScopeMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if meta.OwnerToken == "" {
		return fmt.Errorf("%w: missing owner token for %s", ErrTeardownFailed, meta.UnitName)
	}
	defer maskInterrupt()()

	dir := m.scopeDir(id)
	resP, drvLockP := filepath.Join(dir, resultFile), filepath.Join(dir, driverLockFile)
	grace := time.Duration(meta.TeardownGraceNs)
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	// Verify ownership and persist teardown intent before stopping so an interrupted
	// Stop can safely finish result.json on retry after locks are released.
	p, err := m.probeSystemdUnit(ctx, meta.UnitName)
	if err != nil {
		return err
	}
	if p.live && !m.unitOwned(p, meta.OwnerToken) {
		return fmt.Errorf("%w: refusing to stop unowned systemd unit %s", ErrTeardownFailed, meta.UnitName)
	}
	if err := writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n")); err != nil {
		return err
	}
	if err := m.stopUnitAndVerifyDead(ctx, meta.UnitName, meta.OwnerToken, grace); err != nil {
		return err
	}
	supLock, locked, err := tryLockFileRetry(filepath.Join(dir, supervisorLockFile), 500*time.Millisecond, 5*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("%w: supervisor lock busy after stopping %s", ErrTeardownFailed, meta.UnitName)
	}
	defer unlockFile(supLock)

	if _, ok, err := readJ[RunResult](resP); err != nil {
		return err
	} else if ok {
		return checkStoppedResult(resP)
	}
	if held, _, err := isFileLocked(filepath.Join(dir, startupLockFile)); err != nil {
		return err
	} else if held {
		return fmt.Errorf("%w: startup lock busy after stopping %s", ErrTeardownFailed, meta.UnitName)
	}
	if p, perr := m.probeSystemdUnit(ctx, meta.UnitName); perr != nil {
		return fmt.Errorf("%w: re-probe %s: %w", ErrTeardownFailed, meta.UnitName, perr)
	} else if p.live {
		return fmt.Errorf("%w: systemd unit %s live after stop", ErrTeardownFailed, meta.UnitName)
	}
	held, lerr := waitFileUnlocked(drvLockP, grace, m.poll)
	if lerr != nil || held {
		return fmt.Errorf("%w: driver lock held after stopping %s (held=%t err=%v)", ErrTeardownFailed, meta.UnitName, held, lerr)
	}
	return writeJ(resP, RunResult{
		RequestID: id, CompletedAt: time.Now().UTC(), ExitCode: -1,
		ExitState: ExitProven, Stopped: true,
		StdoutPath: filepath.Join(dir, stdoutFile), StderrPath: filepath.Join(dir, stderrFile),
	})
}

func formatCmdErr(err error, stderr []byte) error {
	msg := strings.TrimSpace(string(stderr))
	if msg == "" || msg == err.Error() {
		return err
	}
	return fmt.Errorf("%w: %s", err, msg)
}

func ctxErrOr(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	return err
}

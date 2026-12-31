// Package scope manages detached driver execution scopes.
package scope

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/driver"
)

var (
	ErrInvalidConfig      = errors.New("invalid scope config")
	ErrInvalidRequestID   = errors.New("invalid request id")
	ErrScopeExists        = errors.New("scope already exists")
	ErrScopeNotFound      = errors.New("scope not found")
	ErrScopeNotLive       = errors.New("scope not live")
	ErrOutputTooLarge     = errors.New("scope output too large")
	ErrTeardownFailed     = errors.New("scope teardown failed")
	ErrBackendUnavailable = errors.New("scope backend unavailable")
)

type Backend string

const (
	BackendAuto         Backend = "auto"
	BackendSystemd      Backend = "systemd"
	BackendProcessGroup Backend = "process_group"
)

type ExitState string

const (
	ExitProven   ExitState = "proven"
	ExitUnproven ExitState = "unproven"
)

type scopeStatus int

const (
	statusDead scopeStatus = iota
	statusFinished
	statusLive
	statusOrphaned
)

type driverState struct {
	PGID int `json:"pgid"`
}

const (
	metaFile, specFile, requestFile     = "meta.json", "spec.json", "request.json"
	resultFile, stdoutFile, stderrFile  = "result.json", "stdout.log", "stderr.log"
	driverStateFile, createLockFile     = "driver.json", ".create.lock"
	startupLockFile, supervisorLockFile = "startup.lock", "supervisor.lock"
	// Inherited via ExtraFiles (fd 3) so supervisor crashes leave an observable lock
	// for cooperative drivers on Linux/Darwin; Part 1b systemd cgroups cover FD-closing drivers.
	driverLockFile    = "driver.lock"
	stopRequestedFile = "stop.requested"

	defaultUnitPrefix     = "deploy-guard-req-"
	defaultPollInterval   = 25 * time.Millisecond
	defaultMaxStderrBytes = 4 << 20
	defaultTeardownGrace  = 5 * time.Second
	readyTimeout          = 5 * time.Second
	minStopTimeout        = 10 * time.Second
)

var (
	idRE     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	prefixRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,47}$`)
	memRE    = regexp.MustCompile(`^[1-9][0-9]*[KMGT]?$`)
)

// Limits declares optional resource constraints for a scope backend.
type Limits struct {
	MemoryHigh    string `json:"memory_high,omitzero"`
	MemoryMax     string `json:"memory_max,omitzero"`
	ProtectSystem string `json:"protect_system,omitzero"`
}

func (l Limits) Validate() error {
	for _, m := range []string{l.MemoryHigh, l.MemoryMax} {
		if m != "" && m != "infinity" && !memRE.MatchString(m) {
			return fmt.Errorf("%w: memory limit %q", ErrInvalidConfig, m)
		}
	}
	switch l.ProtectSystem {
	case "", "true", "full", "strict":
		return nil
	default:
		return fmt.Errorf("%w: protect_system %q", ErrInvalidConfig, l.ProtectSystem)
	}
}

type ExecSpec struct {
	Command, Dir                   string
	Args, Env                      []string
	Limits                         Limits
	MaxOutputBytes, MaxStderrBytes int
	TeardownGrace                  time.Duration
}

type Config struct {
	StateDir, UnitPrefix, SupervisorCommand string
	SupervisorArgs, SupervisorEnv           []string
	Backend                                 Backend
	PollInterval                            time.Duration
	SystemdUser                             bool
	SystemdRunPath                          string
	SystemctlPath                           string
	Runner                                  CommandRunner
}

// ScopeMeta holds persisted non-PID scope metadata.
type ScopeMeta struct {
	RequestID       string    `json:"request_id"`
	Backend         Backend   `json:"backend"`
	UnitName        string    `json:"unit_name"`
	StartedAt       time.Time `json:"started_at"`
	Command         string    `json:"command"`
	DriverVerb      string    `json:"driver_verb"`
	MaxOutputBytes  int       `json:"max_output_bytes"`
	MaxStderrBytes  int       `json:"max_stderr_bytes"`
	TeardownGraceNs int64     `json:"teardown_grace_ns"`
}

type scopeSpec struct {
	RequestID       string      `json:"request_id"`
	Backend         Backend     `json:"backend,omitzero"`
	Command         string      `json:"command"`
	Args            []string    `json:"args,omitzero"`
	Env             []string    `json:"env,omitzero"`
	Dir             string      `json:"dir,omitzero"`
	Verb            driver.Verb `json:"verb"`
	Limits          Limits      `json:"limits,omitzero"`
	MaxOutputBytes  int         `json:"max_output_bytes"`
	MaxStderrBytes  int         `json:"max_stderr_bytes"`
	TeardownGraceNs int64       `json:"teardown_grace_ns"`
	PollIntervalNs  int64       `json:"poll_interval_ns"`
}

// RunResult is written atomically before supervisor.lock is released.
type RunResult struct {
	RequestID       string           `json:"request_id"`
	CompletedAt     time.Time        `json:"completed_at"`
	ExitCode        int              `json:"exit_code"`
	ExitState       ExitState        `json:"exit_state"`
	Stopped         bool             `json:"stopped,omitzero"`
	Response        *driver.Response `json:"response,omitzero"`
	StdoutPath      string           `json:"stdout_path"`
	StderrPath      string           `json:"stderr_path"`
	StdoutTruncated bool             `json:"stdout_truncated,omitzero"`
	StderrTruncated bool             `json:"stderr_truncated,omitzero"`
	Error           string           `json:"error,omitzero"`
}

type Manager struct {
	stateDir, unitPrefix, supCmd string
	supArgs, supEnv              []string
	backend                      Backend
	poll                         time.Duration
	systemdUser                  bool
	systemdRunPath               string
	systemctlPath                string
	runner                       CommandRunner
}

type Handle struct {
	mgr  *Manager
	meta ScopeMeta
}

func (h *Handle) Meta() ScopeMeta { return h.meta }

func NewManager(cfg Config) (*Manager, error) {
	if !pgSupported {
		return nil, ErrBackendUnavailable
	}
	if (cfg.SystemdRunPath != "" && badAbs(cfg.SystemdRunPath)) ||
		(cfg.SystemctlPath != "" && badAbs(cfg.SystemctlPath)) {
		return nil, ErrInvalidConfig
	}
	b := cfg.Backend
	var (
		runPath = cfg.SystemdRunPath
		ctlPath = cfg.SystemctlPath
		runner  CommandRunner
	)
	switch b {
	case "", BackendAuto:
		if cfg.Runner != nil {
			b = BackendSystemd
			runner = cfg.Runner
			if runPath == "" {
				runPath = defaultSystemdRunPath
			}
			if ctlPath == "" {
				ctlPath = defaultSystemctlPath
			}
		} else if rp, cp, ok := resolveLocalSystemd(cfg.SystemdUser, cfg.SystemdRunPath, cfg.SystemctlPath); ok {
			b = BackendSystemd
			runPath, ctlPath = rp, cp
			runner = execCommandRunner{}
		} else {
			b = BackendProcessGroup
		}
	case BackendSystemd:
		if cfg.Runner != nil {
			runner = cfg.Runner
			if runPath == "" {
				runPath = defaultSystemdRunPath
			}
			if ctlPath == "" {
				ctlPath = defaultSystemctlPath
			}
		} else if rp, cp, ok := resolveLocalSystemd(cfg.SystemdUser, cfg.SystemdRunPath, cfg.SystemctlPath); ok {
			runPath, ctlPath = rp, cp
			runner = execCommandRunner{}
		} else {
			return nil, ErrBackendUnavailable
		}
	case BackendProcessGroup:
	default:
		return nil, fmt.Errorf("%w: backend %q", ErrInvalidConfig, b)
	}
	p := cfg.UnitPrefix
	if p == "" {
		p = defaultUnitPrefix
	}
	if badAbs(cfg.StateDir) || !prefixRE.MatchString(p) || strings.Contains(p, "..") ||
		badAbs(cfg.SupervisorCommand) || hasNull(cfg.SupervisorArgs) || hasBadLines(cfg.SupervisorEnv) {
		return nil, ErrInvalidConfig
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}
	return &Manager{
		stateDir: filepath.Clean(cfg.StateDir), unitPrefix: p, supCmd: cfg.SupervisorCommand,
		supArgs: slices.Clone(cfg.SupervisorArgs), supEnv: slices.Clone(cfg.SupervisorEnv),
		backend: b, poll: poll,
		systemdUser: cfg.SystemdUser, systemdRunPath: runPath, systemctlPath: ctlPath, runner: runner,
	}, nil
}

func (m *Manager) UnitName(id string) (string, error) {
	if !validScopeID(id) {
		return "", fmt.Errorf("%w: %q", ErrInvalidRequestID, id)
	}
	return m.unitPrefix + id + ".service", nil
}

func (m *Manager) Start(ctx context.Context, id string, s ExecSpec, req driver.Request) (*Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	unit, err := m.UnitName(id)
	if err != nil {
		return nil, err
	}
	if req.RequestID == "" {
		req.RequestID = id
	} else if req.RequestID != id {
		return nil, fmt.Errorf("%w: %q != %q", ErrInvalidRequestID, req.RequestID, id)
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	if badAbs(s.Command) || (s.Dir != "" && badAbs(s.Dir)) || hasNull(s.Args) || hasBadLines(s.Env) {
		return nil, ErrInvalidConfig
	}
	if err := s.Limits.Validate(); err != nil {
		return nil, err
	}
	if s.Limits != (Limits{}) && m.backend != BackendSystemd {
		return nil, ErrBackendUnavailable
	}
	maxOut, maxErr, grace := s.MaxOutputBytes, s.MaxStderrBytes, s.TeardownGrace
	if maxOut <= 0 {
		maxOut = driver.MaxMessageBytes
	}
	if maxErr <= 0 {
		maxErr = defaultMaxStderrBytes
	}
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	var systemdArgs []string
	if m.backend == BackendSystemd {
		systemdArgs, err = m.buildSystemdRunArgs(unit, m.scopeDir(id), s.Limits, grace)
		if err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(m.scopesDir(), 0o700); err != nil {
		return nil, err
	}
	createLock, err := lockFile(filepath.Join(m.scopesDir(), createLockFile), false)
	if err != nil {
		return nil, err
	}
	dir := m.scopeDir(id)
	if err := os.Mkdir(dir, 0o700); err != nil {
		unlockFile(createLock)
		if errors.Is(err, os.ErrExist) {
			return nil, ErrScopeExists
		}
		return nil, err
	}
	startLock, locked, err := tryLockFile(filepath.Join(dir, startupLockFile))
	if err != nil || !locked {
		_ = os.RemoveAll(dir)
		unlockFile(createLock)
		if err != nil {
			return nil, err
		}
		return nil, ErrScopeExists
	}
	unlockFile(createLock)
	started := false
	defer func() {
		if !started {
			if cl, cerr := lockFile(filepath.Join(m.scopesDir(), createLockFile), false); cerr == nil {
				_ = os.RemoveAll(dir)
				unlockFile(cl)
			} else {
				_ = os.RemoveAll(dir)
			}
		}
		unlockFile(startLock)
	}()

	reqBytes, err := driver.MarshalRequest(req)
	if err != nil {
		return nil, err
	}
	meta := ScopeMeta{
		RequestID: id, Backend: m.backend, UnitName: unit, StartedAt: time.Now().UTC(),
		Command: s.Command, DriverVerb: string(req.Verb),
		MaxOutputBytes: maxOut, MaxStderrBytes: maxErr, TeardownGraceNs: int64(grace),
	}
	spec := scopeSpec{
		RequestID: id, Backend: m.backend, Command: s.Command, Args: slices.Clone(s.Args), Env: slices.Clone(s.Env),
		Dir: s.Dir, Verb: req.Verb, Limits: s.Limits,
		MaxOutputBytes: maxOut, MaxStderrBytes: maxErr, TeardownGraceNs: int64(grace), PollIntervalNs: int64(m.poll),
	}
	if err := writeFileAtomic(filepath.Join(dir, requestFile), reqBytes); err != nil {
		return nil, err
	}
	if err := writeJ(filepath.Join(dir, specFile), spec); err != nil {
		return nil, err
	}
	if err := writeJ(filepath.Join(dir, metaFile), meta); err != nil {
		return nil, err
	}
	if m.backend == BackendSystemd {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var serr error
		started, serr = m.startSystemd(ctx, unit, dir, systemdArgs, grace)
		if serr != nil {
			return nil, serr
		}
		return &Handle{mgr: m, meta: meta}, nil
	}
	readyR, readyW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer readyR.Close()
	if err := ctx.Err(); err != nil {
		_ = readyW.Close()
		return nil, err
	}

	cmd := exec.Command(m.supCmd, append(slices.Clone(m.supArgs), dir)...)
	configureSupervisor(cmd)
	cmd.ExtraFiles = []*os.File{readyW}
	cmd.Env = withReadyFD(m.supEnv, "3")
	if err := cmd.Start(); err != nil {
		_ = readyW.Close()
		return nil, err
	}
	_ = readyW.Close()
	// Reap only to avoid same-process test zombies; liveness comes from flock/result.json.
	go func() { _ = cmd.Wait() }()

	type readyMsg struct {
		b   byte
		n   int
		err error
	}
	ch := make(chan readyMsg, 1)
	go func() {
		var buf [1]byte
		n, rerr := readyR.Read(buf[:])
		ch <- readyMsg{buf[0], n, rerr}
	}()
	timer := time.NewTimer(readyTimeout)
	defer timer.Stop()
	select {
	case rm := <-ch:
		if rm.err != nil || rm.n != 1 || rm.b != '1' {
			if rm.err != nil {
				return nil, fmt.Errorf("%w: ready: %w", ErrScopeNotLive, rm.err)
			}
			return nil, fmt.Errorf("%w: supervisor exited before ready", ErrScopeNotLive)
		}
		started = true
		return &Handle{mgr: m, meta: meta}, nil
	case <-ctx.Done():
		// Keep dir intact in case supervisor acquires lock and starts; ask it to abort.
		started = true
		_ = writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n"))
		return nil, ctx.Err()
	case <-timer.C:
		started = true
		_ = writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n"))
		return nil, fmt.Errorf("%w: ready timed out", ErrScopeNotLive)
	}
}

func (m *Manager) ListLive(ctx context.Context) (map[string]bool, error) {
	if !pgSupported {
		return nil, ErrBackendUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var liveUnits map[string]bool
	if m.backend == BackendSystemd {
		var err error
		liveUnits, err = m.systemdListLiveUnits(ctx)
		if err != nil {
			return nil, err
		}
	}
	out := map[string]bool{}
	seen := map[string]bool{}
	entries, err := os.ReadDir(m.scopesDir())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || !validScopeID(e.Name()) {
			continue
		}
		id, dir := e.Name(), m.scopeDir(e.Name())
		seen[id] = true
		res, hasRes, err := readJ[RunResult](filepath.Join(dir, resultFile))
		if err != nil {
			return nil, err
		}
		meta, hasMeta, err := readJ[ScopeMeta](filepath.Join(dir, metaFile))
		if err != nil {
			return nil, err
		}
		if !hasRes && !hasMeta {
			cl, hasCL, cerr := lockExistingFileShared(filepath.Join(m.scopesDir(), createLockFile))
			if cerr != nil {
				return nil, cerr
			}
			if hasCL {
				if res, hasRes, err = readJ[RunResult](filepath.Join(dir, resultFile)); err != nil {
					unlockFile(cl)
					return nil, err
				}
				if meta, hasMeta, err = readJ[ScopeMeta](filepath.Join(dir, metaFile)); err != nil {
					unlockFile(cl)
					return nil, err
				}
			}
			if hasRes || hasMeta {
				if hasCL {
					unlockFile(cl)
				}
			} else {
				if _, statErr := os.Stat(dir); errors.Is(statErr, os.ErrNotExist) {
					if hasCL {
						unlockFile(cl)
					}
					if liveUnits[id] {
						out[id] = true
					}
					continue
				}
				held, exists, lerr := isFileLocked(filepath.Join(dir, startupLockFile))
				if hasCL {
					unlockFile(cl)
				}
				if liveUnits[id] {
					out[id] = true
					continue
				}
				if lerr != nil {
					return nil, lerr
				}
				if !exists || !held {
					return nil, fmt.Errorf("%w: incomplete %s", ErrScopeNotLive, id)
				}
				out[id] = true
				continue
			}
		}
		if hasMeta && meta.Backend == BackendSystemd && m.backend != BackendSystemd {
			return nil, ErrBackendUnavailable
		}
		if hasRes {
			if m.backend == BackendSystemd && res.ExitState != ExitProven && liveUnits[id] {
				out[id] = true
			}
			continue
		}
		if meta.Backend == BackendSystemd {
			if liveUnits[id] {
				out[id] = true
				continue
			}
			if held, _, lerr := isFileLocked(filepath.Join(dir, startupLockFile)); lerr != nil {
				return nil, lerr
			} else if held {
				out[id] = true
				continue
			}
			if held, _, lerr := isFileLocked(filepath.Join(dir, supervisorLockFile)); lerr != nil {
				return nil, lerr
			} else if held {
				out[id] = true
				continue
			}
			if _, ok, rerr := readJ[RunResult](filepath.Join(dir, resultFile)); rerr != nil {
				return nil, rerr
			} else if ok {
				continue
			}
			if held, _, lerr := isFileLocked(filepath.Join(dir, driverLockFile)); lerr != nil {
				return nil, lerr
			} else if held {
				return nil, fmt.Errorf("%w: orphaned driver holds %s (%s)", ErrScopeNotLive, driverLockFile, id)
			}
			continue
		}
		switch st, err := m.scopeStatusOf(ctx, id, meta); {
		case err != nil:
			return nil, err
		case st == statusLive:
			out[id] = true
		case st == statusOrphaned:
			return nil, fmt.Errorf("%w: orphaned driver holds %s (%s)", ErrScopeNotLive, driverLockFile, id)
		}
	}
	for id := range liveUnits {
		if !seen[id] {
			out[id] = true
		}
	}
	return out, nil
}

func (m *Manager) Reattach(ctx context.Context, id string) (*Handle, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	meta, err := m.mustMeta(id)
	if err != nil {
		return nil, false, err
	}
	st, err := m.scopeStatusOf(ctx, id, meta)
	if err != nil {
		return nil, false, err
	}
	switch st {
	case statusFinished:
		return &Handle{mgr: m, meta: meta}, false, nil
	case statusLive:
		return &Handle{mgr: m, meta: meta}, true, nil
	case statusOrphaned:
		return nil, false, fmt.Errorf("%w: orphaned driver holds %s", ErrScopeNotLive, driverLockFile)
	default:
		return nil, false, nil
	}
}

func (h *Handle) Wait(ctx context.Context) (RunResult, error) {
	if err := ctx.Err(); err != nil {
		return RunResult{}, err
	}
	id, resP := h.meta.RequestID, filepath.Join(h.mgr.scopeDir(h.meta.RequestID), resultFile)
	tick := time.NewTicker(h.mgr.poll)
	defer tick.Stop()
	for {
		st, err := h.mgr.scopeStatusOf(ctx, id, h.meta)
		if err != nil {
			return RunResult{}, err
		}
		switch st {
		case statusFinished:
			r, ok, rerr := readJ[RunResult](resP)
			if rerr != nil {
				return RunResult{}, rerr
			}
			if !ok {
				return RunResult{}, ErrScopeNotLive
			}
			return r, resultErr(r)
		case statusOrphaned:
			return RunResult{}, fmt.Errorf("%w: orphaned driver holds %s", ErrScopeNotLive, driverLockFile)
		case statusDead:
			return RunResult{}, ErrScopeNotLive
		}
		select {
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		case <-tick.C:
		}
	}
}

func (m *Manager) Stop(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	meta, err := m.mustMeta(id)
	if err != nil {
		return err
	}
	dir := m.scopeDir(id)
	resP := filepath.Join(dir, resultFile)
	if meta.Backend == BackendSystemd {
		defer maskInterrupt()()
		grace := time.Duration(meta.TeardownGraceNs)
		if grace <= 0 {
			grace = defaultTeardownGrace
		}
		st, err := m.scopeStatusOf(ctx, id, meta)
		if err != nil {
			return err
		}
		switch st {
		case statusFinished:
			return m.verifySystemdStopped(ctx, meta, resP, grace)
		case statusOrphaned:
			return m.stopSystemdUnit(ctx, id, meta)
		case statusDead:
			return ErrScopeNotLive
		}
		if err := writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n")); err != nil {
			return err
		}
		timer := time.NewTimer(max(2*grace, minStopTimeout))
		defer timer.Stop()
		tick := time.NewTicker(m.poll)
		defer tick.Stop()
		for {
			st, err := m.scopeStatusOf(ctx, id, meta)
			if err != nil {
				return err
			}
			switch st {
			case statusFinished:
				return m.verifySystemdStopped(ctx, meta, resP, grace)
			case statusOrphaned:
				return m.stopSystemdUnit(ctx, id, meta)
			case statusDead:
				return fmt.Errorf("%w: exited without result", ErrTeardownFailed)
			case statusLive:
				startHeld, _, sterr := isFileLocked(filepath.Join(dir, startupLockFile))
				if sterr != nil {
					return sterr
				}
				supHeld, _, serr := isFileLocked(filepath.Join(dir, supervisorLockFile))
				if serr != nil {
					return serr
				}
				if !startHeld && !supHeld {
					if _, ok, rerr := readJ[RunResult](resP); rerr != nil {
						return rerr
					} else if ok {
						return m.verifySystemdStopped(ctx, meta, resP, grace)
					}
					return m.stopSystemdUnit(ctx, id, meta)
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return m.stopSystemdUnit(ctx, id, meta)
			case <-tick.C:
			}
		}
	}
	st, err := m.scopeStatusOf(ctx, id, meta)
	if err != nil {
		return err
	}
	switch st {
	case statusFinished:
		return checkStoppedResult(resP)
	case statusOrphaned:
		return m.stopOrphaned(ctx, id, meta)
	case statusDead:
		return ErrScopeNotLive
	}
	defer maskInterrupt()()

	if err := writeFileAtomic(filepath.Join(dir, stopRequestedFile), []byte("1\n")); err != nil {
		return err
	}
	timer := time.NewTimer(max(2*time.Duration(meta.TeardownGraceNs), minStopTimeout))
	defer timer.Stop()
	tick := time.NewTicker(m.poll)
	defer tick.Stop()
	for {
		st, err := m.scopeStatusOf(ctx, id, meta)
		if err != nil {
			return err
		}
		switch st {
		case statusFinished:
			return checkStoppedResult(resP)
		case statusOrphaned:
			return m.stopOrphaned(ctx, id, meta)
		case statusDead:
			return fmt.Errorf("%w: exited without result", ErrTeardownFailed)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return fmt.Errorf("%w: timed out", ErrTeardownFailed)
		case <-tick.C:
		}
	}
}

func (m *Manager) stopOrphaned(ctx context.Context, id string, meta ScopeMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer maskInterrupt()()

	dir := m.scopeDir(id)
	resP, drvLockP := filepath.Join(dir, resultFile), filepath.Join(dir, driverLockFile)
	supLock, locked, err := tryLockFileRetry(filepath.Join(dir, supervisorLockFile), 500*time.Millisecond, 5*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("%w: supervisor lock busy during orphan recovery", ErrTeardownFailed)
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
		return fmt.Errorf("%w: startup lock busy during orphan recovery", ErrTeardownFailed)
	}
	if held, _, err := isFileLocked(drvLockP); err != nil {
		return err
	} else if !held {
		return ErrScopeNotLive
	}
	ds, ok, err := readJ[driverState](filepath.Join(dir, driverStateFile))
	if err != nil {
		return fmt.Errorf("%w: read %s: %w", ErrTeardownFailed, driverStateFile, err)
	}
	if !ok || ds.PGID <= 0 {
		return fmt.Errorf("%w: orphaned driver missing recorded pgid", ErrTeardownFailed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// While driver.lock is held, the kernel cannot recycle ds.PGID on Linux or Darwin.
	if held, _, err := isFileLocked(drvLockP); err != nil {
		return err
	} else if !held {
		return ErrScopeNotLive
	}
	grace := time.Duration(meta.TeardownGraceNs)
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	tErr := terminateDriverGroup(ds.PGID, grace, m.poll)
	groupDead := isDriverGroupDead(probeGroup(ds.PGID), ds.PGID)
	var (
		held bool
		lerr error
	)
	if groupDead {
		held, lerr = waitFileUnlocked(drvLockP, grace, m.poll)
	} else {
		held, _, lerr = isFileLocked(drvLockP)
	}
	if tErr != nil || !groupDead || lerr != nil || held {
		return fmt.Errorf("%w: orphan teardown incomplete (term=%v groupDead=%t lockHeld=%t lockErr=%v)", ErrTeardownFailed, tErr, groupDead, held, lerr)
	}
	return writeJ(resP, RunResult{
		RequestID: id, CompletedAt: time.Now().UTC(), ExitCode: -1,
		ExitState: ExitProven, Stopped: true,
		StdoutPath: filepath.Join(dir, stdoutFile), StderrPath: filepath.Join(dir, stderrFile),
	})
}

func (m *Manager) resultStatus(ctx context.Context, meta ScopeMeta, resP string) (scopeStatus, bool, error) {
	r, ok, err := readJ[RunResult](resP)
	if err != nil || !ok {
		return statusDead, false, err
	}
	if meta.Backend == BackendSystemd && r.ExitState != ExitProven {
		if m.backend != BackendSystemd {
			return statusDead, true, ErrBackendUnavailable
		}
		live, lerr := m.systemdUnitLive(ctx, meta.UnitName)
		if lerr != nil {
			return statusDead, true, lerr
		}
		if live {
			return statusLive, true, nil
		}
	}
	return statusFinished, true, nil
}

func (m *Manager) scopeStatusOf(ctx context.Context, id string, meta ScopeMeta) (scopeStatus, error) {
	dir := m.scopeDir(id)
	resP := filepath.Join(dir, resultFile)
	if st, done, err := m.resultStatus(ctx, meta, resP); err != nil {
		return statusDead, err
	} else if done {
		return st, nil
	}
	if held, _, err := isFileLocked(filepath.Join(dir, startupLockFile)); err != nil {
		return statusDead, err
	} else if held {
		return statusLive, nil
	}
	if held, _, err := isFileLocked(filepath.Join(dir, supervisorLockFile)); err != nil {
		return statusDead, err
	} else if held {
		return statusLive, nil
	}
	if st, done, err := m.resultStatus(ctx, meta, resP); err != nil {
		return statusDead, err
	} else if done {
		return st, nil
	}
	if meta.Backend == BackendSystemd {
		if m.backend != BackendSystemd {
			return statusDead, ErrBackendUnavailable
		}
		if live, err := m.systemdUnitLive(ctx, meta.UnitName); err != nil {
			return statusDead, err
		} else if live {
			return statusLive, nil
		}
	}
	if held, _, err := isFileLocked(filepath.Join(dir, driverLockFile)); err != nil {
		return statusDead, err
	} else if held {
		return statusOrphaned, nil
	}
	// Re-check supervisor.lock and result.json in case stopOrphaned completed concurrently.
	if held, _, err := isFileLocked(filepath.Join(dir, supervisorLockFile)); err != nil {
		return statusDead, err
	} else if held {
		return statusLive, nil
	}
	if st, done, err := m.resultStatus(ctx, meta, resP); err != nil {
		return statusDead, err
	} else if done {
		return st, nil
	}
	return statusDead, nil
}

func waitFileUnlocked(path string, timeout, poll time.Duration) (bool, error) {
	held, _, err := isFileLocked(path)
	if err != nil || !held {
		return held, err
	}
	dl, tick := time.Now().Add(timeout), time.NewTicker(poll)
	defer tick.Stop()
	for time.Now().Before(dl) {
		<-tick.C
		held, _, err = isFileLocked(path)
		if err != nil || !held {
			return held, err
		}
	}
	return held, err
}

func checkStoppedResult(resP string) error {
	r, ok, rerr := readJ[RunResult](resP)
	if rerr != nil || !ok {
		return fmt.Errorf("%w: unreadable result: %v", ErrTeardownFailed, rerr)
	}
	if r.ExitState != ExitProven || strings.Contains(r.Error, ErrTeardownFailed.Error()) {
		return fmt.Errorf("%w: %s", ErrTeardownFailed, r.Error)
	}
	return nil
}

func (m *Manager) mustMeta(id string) (ScopeMeta, error) {
	if !validScopeID(id) {
		return ScopeMeta{}, fmt.Errorf("%w: %q", ErrInvalidRequestID, id)
	}
	meta, ok, err := readJ[ScopeMeta](filepath.Join(m.scopeDir(id), metaFile))
	if err != nil {
		return ScopeMeta{}, err
	}
	if !ok {
		return ScopeMeta{}, ErrScopeNotFound
	}
	if meta.Backend == BackendSystemd && m.backend != BackendSystemd {
		return ScopeMeta{}, ErrBackendUnavailable
	}
	return meta, nil
}

func (m *Manager) scopesDir() string         { return filepath.Join(m.stateDir, "scopes") }
func (m *Manager) scopeDir(id string) string { return filepath.Join(m.scopesDir(), id) }
func validScopeID(id string) bool            { return idRE.MatchString(id) && !strings.Contains(id, "..") }
func badAbs(p string) bool                   { return !filepath.IsAbs(p) || strings.ContainsAny(p, "\x00\r\n") }
func hasNull(ss []string) bool {
	return slices.ContainsFunc(ss, func(s string) bool { return strings.ContainsRune(s, 0) })
}
func hasBadLines(ss []string) bool {
	return slices.ContainsFunc(ss, func(s string) bool { return strings.ContainsAny(s, "\x00\r\n") })
}

func withReadyFD(env []string, fd string) []string {
	prefix := readyFDEnv + "="
	out := make([]string, 0, len(env)+1)
	for _, e := range env {
		if !strings.HasPrefix(e, prefix) {
			out = append(out, e)
		}
	}
	return append(out, prefix+fd)
}

func resultErr(r RunResult) error {
	if r.Error == "" {
		return nil
	}
	for _, s := range []error{
		ErrTeardownFailed, ErrOutputTooLarge, driver.ErrResponseContradiction,
		driver.ErrMessageTooLarge, driver.ErrInvalidResponse,
		driver.ErrInvalidProtocol, driver.ErrInvalidRequest, driver.ErrInvalidVerb,
	} {
		if strings.Contains(r.Error, s.Error()) {
			return fmt.Errorf("%w: %s", s, r.Error)
		}
	}
	return errors.New(r.Error)
}

func readJ[T any](path string) (T, bool, error) {
	var zero T
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return zero, false, nil
		}
		return zero, false, err
	}
	if err := jsonv2.Unmarshal(data, &zero, jsonv2.RejectUnknownMembers(true)); err != nil {
		return zero, false, err
	}
	return zero, true, nil
}

func writeJ(path string, v any) error {
	data, err := jsonv2.Marshal(v, jsonv2.Deterministic(true))
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data)
}

func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName, keep := tmp.Name(), false
	defer func() {
		if !keep {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	keep = true
	return nil
}

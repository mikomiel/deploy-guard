// Package scope runs drivers in isolated scopes decoupled from the caller.
package scope

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	j2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

const (
	defPoll       = 50 * time.Millisecond
	scopeTokenEnv = "DEPLOY_GUARD_SCOPE_TOKEN"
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

	idRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	pfxRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,47}$`)
	memRe = regexp.MustCompile(`^[1-9][0-9]*[KMGT]?$`)
)

type Backend string

const (
	BackendAuto         Backend = "auto"
	BackendSystemd      Backend = "systemd"
	BackendProcessGroup Backend = "process_group"
)

type Limits struct{ MemoryHigh, MemoryMax, ProtectSystem string }

func (l Limits) Validate() error {
	for _, v := range [2]string{l.MemoryHigh, l.MemoryMax} {
		if v != "" && v != "infinity" && !memRe.MatchString(v) {
			return ErrInvalidConfig
		}
	}
	if !slices.Contains([]string{"", "true", "full", "strict"}, l.ProtectSystem) {
		return ErrInvalidConfig
	}
	return nil
}

type ExecSpec struct {
	Command, Dir                   string
	Args, Env                      []string
	Limits                         Limits
	MaxOutputBytes, MaxStderrBytes int
	TeardownGrace                  time.Duration
}

type Config struct {
	StateDir, UnitPrefix string
	Backend              Backend
	PollInterval         time.Duration
}

type ScopeMeta struct {
	RequestID       string    `json:"request_id"`
	Backend         Backend   `json:"backend"`
	Pending         bool      `json:"pending,omitzero"`
	Token           string    `json:"token,omitzero"`
	UnitName        string    `json:"unit_name,omitzero"`
	PID             int       `json:"pid,omitzero"`
	PGID            int       `json:"pgid,omitzero"`
	StartTicks      string    `json:"start_ticks,omitzero"`
	StartedAt       time.Time `json:"started_at"`
	Command         string    `json:"command"`
	DriverVerb      string    `json:"driver_verb"`
	MaxOutputBytes  int       `json:"max_output_bytes"`
	MaxStderrBytes  int       `json:"max_stderr_bytes"`
	TeardownGraceNs int64     `json:"teardown_grace_ns"`
}

type RunResult struct {
	RequestID       string           `json:"request_id"`
	CompletedAt     time.Time        `json:"completed_at"`
	ExitCode        int              `json:"exit_code"`
	Stopped         bool             `json:"stopped,omitzero"`
	Response        *driver.Response `json:"response,omitzero"`
	StdoutPath      string           `json:"stdout_path,omitzero"`
	StderrPath      string           `json:"stderr_path,omitzero"`
	StdoutTruncated bool             `json:"stdout_truncated,omitzero"`
	StderrTruncated bool             `json:"stderr_truncated,omitzero"`
	Error           string           `json:"error,omitzero"`
}

type Manager struct {
	dir, prefix string
	poll        time.Duration
	reaperDelay time.Duration
}

type Handle struct {
	mgr  *Manager
	meta ScopeMeta
	done <-chan struct{}
}

func (h *Handle) RequestID() string { return h.meta.RequestID }
func (h *Handle) UnitName() string  { return h.meta.UnitName }
func (h *Handle) Result() (RunResult, bool, error) {
	return readJ[RunResult](h.mgr.sf(h.meta.RequestID, "result.json"))
}

func (h *Handle) Wait(ctx context.Context) (RunResult, error) {
	if e := ctx.Err(); e != nil {
		return RunResult{}, e
	}
	if h.done != nil {
		select {
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		case <-h.done:
			r, ok, e := h.Result()
			if e == nil && !ok {
				e = ErrScopeNotFound
			}
			return r, errOr(e, r)
		}
	}
	g := time.Duration(h.meta.TeardownGraceNs)
	if g <= 0 {
		g = 5 * time.Second
	}
	t := time.NewTicker(h.mgr.poll)
	defer t.Stop()
	for {
		if r, ok, e := h.Result(); e != nil || ok {
			return r, errOr(e, r)
		}
		if !isProcessGroupAlive(h.meta.PID, h.meta.PGID, h.meta.StartTicks) {
			lockF, locked, e := tryLockFile(h.mgr.sf(h.meta.RequestID, "reaper.lock"))
			if e != nil {
				return RunResult{}, e
			}
			if locked {
				r, ok, e := h.Result()
				if e != nil || ok {
					unlockFile(lockF)
					return r, errOr(e, r)
				}
				r, fe := h.mgr.finalize(h.meta, -1, false)
				unlockFile(lockF)
				return r, fe
			}
		} else if ex, e := h.mgr.outputExceeded(h.meta); e == nil && ex {
			_ = terminateProcessGroup(h.meta.PID, h.meta.PGID, h.meta.StartTicks, g, h.mgr.poll)
		}
		select {
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		case <-t.C:
		}
	}
}

func NewManager(c Config) (*Manager, error) {
	if c.UnitPrefix == "" {
		c.UnitPrefix = "deploy-guard-req-"
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defPoll
	}
	if !filepath.IsAbs(c.StateDir) || !pfxRe.MatchString(c.UnitPrefix) || strings.Contains(c.UnitPrefix, "..") || (c.Backend != "" && c.Backend != BackendAuto && c.Backend != BackendProcessGroup && c.Backend != BackendSystemd) {
		return nil, ErrInvalidConfig
	}
	if c.Backend == BackendSystemd || !pgSupported {
		return nil, ErrBackendUnavailable
	}
	return &Manager{dir: c.StateDir, prefix: c.UnitPrefix, poll: c.PollInterval}, nil
}

func (m *Manager) UnitName(id string) (string, error) {
	if e := validID(id); e != nil {
		return "", e
	}
	return m.prefix + id + ".service", nil
}

func (m *Manager) Start(ctx context.Context, id string, s ExecSpec, req driver.Request) (*Handle, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if e := validID(id); e != nil || (req.RequestID != "" && req.RequestID != id) {
		return nil, ErrInvalidRequestID
	}
	ctl := func(v string) bool { return strings.ContainsAny(v, "\x00\r\n") }
	if !filepath.IsAbs(s.Command) || ctl(s.Command) || (s.Dir != "" && (!filepath.IsAbs(s.Dir) || ctl(s.Dir))) || slices.ContainsFunc(s.Env, ctl) || s.Limits.Validate() != nil {
		return nil, ErrInvalidConfig
	}
	if s.Limits != (Limits{}) {
		return nil, ErrBackendUnavailable
	}
	if s.MaxOutputBytes <= 0 {
		s.MaxOutputBytes = driver.MaxMessageBytes
	}
	if s.MaxStderrBytes <= 0 {
		s.MaxStderrBytes = 4 << 20
	}
	if s.TeardownGrace <= 0 {
		s.TeardownGrace = 5 * time.Second
	}
	req.Protocol, req.RequestID = driver.ProtocolVersion, id
	if req.Verb == "" {
		req.Verb = driver.VerbRun
	}
	payload, e := driver.MarshalRequest(req)
	if e != nil {
		return nil, e
	}
	var tok [16]byte
	if _, e = rand.Read(tok[:]); e != nil {
		return nil, e
	}
	token := hex.EncodeToString(tok[:])
	sd := filepath.Join(m.dir, "scopes", id)
	if e = os.MkdirAll(filepath.Dir(sd), 0o700); e != nil {
		return nil, e
	}
	if e = os.Mkdir(sd, 0o700); e != nil {
		if errors.Is(e, os.ErrExist) {
			return nil, ErrScopeExists
		}
		return nil, e
	}
	started := false
	defer func() {
		if !started {
			_ = os.RemoveAll(sd)
		}
	}()
	if e = writeAtomic(m.sf(id, "request.json"), payload); e != nil {
		return nil, e
	}
	rp := m.sf(id, "request.json")
	inf, e := os.Open(rp)
	if e != nil {
		return nil, e
	}
	defer inf.Close()
	var out [2]*os.File
	for i, fn := range [2]string{"stdout.log", "stderr.log"} {
		if out[i], e = os.OpenFile(m.sf(id, fn), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); e != nil {
			return nil, e
		}
		defer out[i].Close()
	}
	meta := ScopeMeta{RequestID: id, Backend: BackendProcessGroup, Pending: true, Token: token, StartedAt: time.Now().UTC(), Command: s.Command, DriverVerb: string(req.Verb), MaxOutputBytes: s.MaxOutputBytes, MaxStderrBytes: s.MaxStderrBytes, TeardownGraceNs: int64(s.TeardownGrace)}
	if e = writeJ(m.sf(id, "meta.json"), meta); e != nil {
		return nil, e
	}
	lockF, locked, e := tryLockFile(m.sf(id, "reaper.lock"))
	if e != nil {
		return nil, e
	}
	if !locked {
		return nil, fmt.Errorf("%w: reaper lock busy for %s", ErrScopeExists, id)
	}
	defer func() {
		if !started {
			unlockFile(lockF)
		}
	}()
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	env := slices.DeleteFunc(slices.Clone(s.Env), func(v string) bool {
		return strings.HasPrefix(v, scopeTokenEnv+"=")
	})
	env = append(env, scopeTokenEnv+"="+token)
	cmd := exec.Command(s.Command, append(slices.Clone(s.Args), string(req.Verb))...)
	cmd.Dir, cmd.Env, cmd.Stdin, cmd.Stdout, cmd.Stderr = s.Dir, env, inf, out[0], out[1]
	configureProcGroup(cmd)
	if e = cmd.Start(); e != nil {
		return nil, e
	}
	started = true
	meta.Pending, meta.PID, meta.PGID = false, cmd.Process.Pid, processPGID(cmd.Process.Pid)
	meta.StartTicks = processStartTicks(meta.PID)
	if e = writeJ(m.sf(id, "meta.json"), meta); e != nil {
		termErr := terminateProcessGroup(meta.PID, meta.PGID, meta.StartTicks, s.TeardownGrace, m.poll)
		_ = cmd.Wait()
		unlockFile(lockF)
		if termErr == nil {
			_ = os.RemoveAll(sd)
		}
		return nil, e
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer unlockFile(lockF)
		watchStop, watchDone := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(watchDone)
			t := time.NewTicker(m.poll)
			defer t.Stop()
			for {
				if ex, e := m.outputExceeded(meta); e == nil && ex {
					_ = terminateProcessGroup(meta.PID, meta.PGID, meta.StartTicks, s.TeardownGrace, m.poll)
					return
				}
				select {
				case <-watchStop:
					return
				case <-t.C:
				}
			}
		}()
		err, code := cmd.Wait(), 0
		close(watchStop)
		<-watchDone
		if err != nil {
			code = -1
			if ee, ok := errors.AsType[*exec.ExitError](err); ok && ee.Exited() {
				code = ee.ExitCode()
			}
		}
		for isProcessGroupAlive(meta.PID, meta.PGID, meta.StartTicks) {
			if ex, e := m.outputExceeded(meta); e == nil && ex {
				_ = terminateProcessGroup(meta.PID, meta.PGID, meta.StartTicks, s.TeardownGrace, m.poll)
			}
			time.Sleep(m.poll)
		}
		if m.reaperDelay > 0 {
			time.Sleep(m.reaperDelay)
		}
		_, _ = m.finalize(meta, code, false)
	}()
	return &Handle{mgr: m, meta: meta, done: done}, nil
}

func (m *Manager) ListLive(_ context.Context) (map[string]bool, error) {
	if !pgSupported {
		return nil, ErrBackendUnavailable
	}
	live := map[string]bool{}
	ents, e := os.ReadDir(filepath.Join(m.dir, "scopes"))
	if errors.Is(e, os.ErrNotExist) {
		return live, nil
	}
	if e != nil {
		return nil, e
	}
	for _, ent := range ents {
		id := ent.Name()
		if !ent.IsDir() || validID(id) != nil {
			continue
		}
		if _, ok, e := readJ[RunResult](m.sf(id, "result.json")); e != nil || ok {
			if e != nil {
				return nil, e
			}
			continue
		}
		meta, ok, e := readJ[ScopeMeta](m.sf(id, "meta.json"))
		if e != nil {
			return nil, e
		}
		if !ok {
			return nil, fmt.Errorf("%w: incomplete scope %s", ErrScopeNotLive, id)
		}
		if meta.Backend == BackendSystemd {
			return nil, ErrBackendUnavailable
		}
		if meta.Pending {
			var found bool
			if meta, found, e = m.resolvePending(meta); e != nil {
				return nil, e
			}
			if !found {
				continue
			}
		}
		if isProcessGroupAlive(meta.PID, meta.PGID, meta.StartTicks) {
			live[id] = true
		}
	}
	return live, nil
}

func (m *Manager) Reattach(_ context.Context, id string) (*Handle, bool, error) {
	meta, e := m.mustMeta(id)
	if e != nil {
		return nil, false, e
	}
	if _, ok, e := readJ[RunResult](m.sf(id, "result.json")); e != nil || ok {
		if e != nil {
			return nil, false, e
		}
		return &Handle{mgr: m, meta: meta}, false, nil
	}
	if meta.Pending {
		var found bool
		if meta, found, e = m.resolvePending(meta); e != nil || !found {
			return nil, false, e
		}
	}
	if !isProcessGroupAlive(meta.PID, meta.PGID, meta.StartTicks) {
		return nil, false, nil
	}
	return &Handle{mgr: m, meta: meta}, true, nil
}

func (m *Manager) Stop(_ context.Context, id string) error {
	meta, e := m.mustMeta(id)
	if e != nil {
		return e
	}
	if _, ok, e := readJ[RunResult](m.sf(id, "result.json")); e != nil {
		return e
	} else if ok {
		return nil
	}
	if meta.Pending {
		var found bool
		if meta, found, e = m.resolvePending(meta); e != nil {
			return e
		}
		if !found {
			return fmt.Errorf("%w: pending scope %s", ErrScopeNotLive, id)
		}
	}
	if meta.PID <= 0 && meta.PGID <= 0 {
		return ErrTeardownFailed
	}
	g := time.Duration(meta.TeardownGraceNs)
	if g <= 0 {
		g = 5 * time.Second
	}
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, os.Interrupt)
	defer signal.Stop(ch)
	if e = writeAtomic(m.sf(id, "stop.requested"), []byte("1\n")); e != nil {
		return e
	}
	if e = terminateProcessGroup(meta.PID, meta.PGID, meta.StartTicks, g, m.poll); e != nil {
		return fmt.Errorf("%w: %w", ErrTeardownFailed, e)
	}
	dl := time.Now().Add(max(g, 5*time.Second))
	for {
		if _, ok, e := readJ[RunResult](m.sf(id, "result.json")); e != nil {
			return e
		} else if ok {
			return nil
		}
		lockF, locked, e := tryLockFile(m.sf(id, "reaper.lock"))
		if e != nil {
			return e
		}
		if locked {
			defer unlockFile(lockF)
			if _, ok, e := readJ[RunResult](m.sf(id, "result.json")); e != nil {
				return e
			} else if ok {
				return nil
			}
			_, fe := m.finalize(meta, -1, true)
			return fe
		}
		if !time.Now().Before(dl) {
			return fmt.Errorf("%w: reaper lock busy for %s", ErrTeardownFailed, id)
		}
		time.Sleep(m.poll)
	}
}

func (m *Manager) finalize(meta ScopeMeta, code int, stopped bool) (RunResult, error) {
	if ex, ok, e := readJ[RunResult](m.sf(meta.RequestID, "result.json")); e != nil {
		return RunResult{}, e
	} else if ok {
		return ex, resErr(ex)
	}
	if _, e := os.Stat(m.sf(meta.RequestID, "stop.requested")); e == nil {
		stopped = true
	} else if !errors.Is(e, os.ErrNotExist) {
		return RunResult{}, e
	}
	op, ep := m.sf(meta.RequestID, "stdout.log"), m.sf(meta.RequestID, "stderr.log")
	raw, outT, outE := readBounded(op, meta.MaxOutputBytes)
	_, errT, errE := readBounded(ep, meta.MaxStderrBytes)
	r := RunResult{RequestID: meta.RequestID, CompletedAt: time.Now().UTC(), ExitCode: code, Stopped: stopped, StdoutPath: op, StderrPath: ep, StdoutTruncated: outT, StderrTruncated: errT}
	if !stopped {
		var ee error
		switch {
		case outE != nil || errE != nil:
			ee = errors.Join(outE, errE)
		case outT || errT:
			ee = ErrOutputTooLarge
		case code < 0:
			ee = fmt.Errorf("exit %d", code)
		default:
			req, ok, e := readJ[driver.Request](m.sf(meta.RequestID, "request.json"))
			if e != nil || !ok {
				ee = errors.Join(e, os.ErrNotExist)
				break
			}
			resp, de := driver.DecodeResponse(bytes.TrimSpace(raw))
			if code == 0 {
				if ee = de; ee == nil {
					ee = resp.ValidateFor(req)
				}
				if ee == nil {
					r.Response = &resp
				}
			} else if len(raw) > 0 && de == nil && resp.ValidateFor(req) == nil {
				eff := resp.State
				if eff == "" && resp.Observed != nil {
					eff = resp.Observed.State
				}
				if resp.Outcome == contract.OutcomeOK && (eff == "" || eff == contract.StateSucceeded) {
					ee = fmt.Errorf("%w: exit %d ok/%q", driver.ErrResponseContradiction, code, eff)
				} else {
					r.Response = &resp
				}
			} else {
				ee = fmt.Errorf("exit %d", code)
			}
		}
		if ee != nil {
			r.Error = ee.Error()
		}
	}
	rp := m.sf(meta.RequestID, "result.json")
	ok, e := writeJExclusive(rp, r)
	if e != nil {
		return r, e
	}
	if !ok {
		if ex, found, re := readJ[RunResult](rp); re != nil {
			return r, re
		} else if found {
			return ex, resErr(ex)
		}
		return r, ErrScopeNotFound
	}
	return r, resErr(r)
}

func (m *Manager) resolvePending(meta ScopeMeta) (ScopeMeta, bool, error) {
	lockF, locked, e := tryLockFile(m.sf(meta.RequestID, "reaper.lock"))
	if e != nil {
		return ScopeMeta{}, false, e
	}
	if !locked {
		return ScopeMeta{}, false, fmt.Errorf("%w: pending scope %s", ErrScopeNotLive, meta.RequestID)
	}
	defer unlockFile(lockF)
	cur, ok, e := readJ[ScopeMeta](m.sf(meta.RequestID, "meta.json"))
	if e != nil {
		return ScopeMeta{}, false, e
	}
	if !ok {
		return ScopeMeta{}, false, fmt.Errorf("%w: incomplete scope %s", ErrScopeNotLive, meta.RequestID)
	}
	if !cur.Pending {
		return cur, true, nil
	}
	if cur.Backend == BackendSystemd {
		return ScopeMeta{}, false, ErrBackendUnavailable
	}
	if cur.Token == "" || runtime.GOOS != "linux" {
		return ScopeMeta{}, false, fmt.Errorf("%w: pending scope %s", ErrScopeNotLive, meta.RequestID)
	}
	if pid, pgid, st, found := findProcessByToken(cur.Token); found {
		cur.Pending, cur.PID, cur.PGID, cur.StartTicks = false, pid, pgid, st
		if e = writeJ(m.sf(cur.RequestID, "meta.json"), cur); e != nil {
			return ScopeMeta{}, false, e
		}
		return cur, true, nil
	}
	return cur, false, nil
}

func (m *Manager) outputExceeded(meta ScopeMeta) (bool, error) {
	for _, f := range [2]struct {
		name string
		lim  int
	}{{"stdout.log", meta.MaxOutputBytes}, {"stderr.log", meta.MaxStderrBytes}} {
		if f.lim <= 0 {
			continue
		}
		st, e := os.Stat(m.sf(meta.RequestID, f.name))
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return false, e
		}
		if st.Size() > int64(f.lim) {
			return true, nil
		}
	}
	return false, nil
}

func (m *Manager) mustMeta(id string) (ScopeMeta, error) {
	if !pgSupported {
		return ScopeMeta{}, ErrBackendUnavailable
	}
	if e := validID(id); e != nil {
		return ScopeMeta{}, e
	}
	meta, ok, e := readJ[ScopeMeta](m.sf(id, "meta.json"))
	if e == nil && !ok {
		return meta, ErrScopeNotFound
	}
	if e == nil && meta.Backend == BackendSystemd {
		return meta, ErrBackendUnavailable
	}
	return meta, e
}

func (m *Manager) sf(id, n string) string { return filepath.Join(m.dir, "scopes", id, n) }
func errOr(e error, r RunResult) error {
	if e != nil {
		return e
	}
	return resErr(r)
}
func resErr(r RunResult) error {
	if r.Stopped || (!r.StdoutTruncated && !r.StderrTruncated && r.Error == "") {
		return nil
	}
	if r.StdoutTruncated || r.StderrTruncated {
		return fmt.Errorf("%w: %s", ErrOutputTooLarge, r.Error)
	}
	if strings.Contains(r.Error, driver.ErrResponseContradiction.Error()) {
		return fmt.Errorf("%w: %s", driver.ErrResponseContradiction, r.Error)
	}
	return errors.New(r.Error)
}
func validID(id string) error {
	if !idRe.MatchString(id) || strings.Contains(id, "..") {
		return ErrInvalidRequestID
	}
	return nil
}
func waitUntil(d, poll time.Duration, fn func() bool) bool {
	if poll <= 0 {
		poll = defPoll
	}
	for dl := time.Now().Add(d); ; time.Sleep(poll) {
		if fn() {
			return true
		}
		if !time.Now().Before(dl) {
			return false
		}
	}
}
func readBounded(p string, lim int) ([]byte, bool, error) {
	f, e := os.Open(p)
	if errors.Is(e, os.ErrNotExist) || e != nil {
		if errors.Is(e, os.ErrNotExist) {
			e = nil
		}
		return nil, false, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, int64(lim)+1))
	return b[:min(len(b), lim)], len(b) > lim, e
}
func readJ[T any](p string) (T, bool, error) {
	var v T
	b, e := os.ReadFile(p)
	if e != nil {
		if errors.Is(e, os.ErrNotExist) {
			e = nil
		}
		return v, false, e
	}
	return v, true, j2.Unmarshal(b, &v, j2.RejectUnknownMembers(true))
}
func writeJ(p string, v any) error {
	b, e := j2.Marshal(v, j2.Deterministic(true))
	if e != nil {
		return e
	}
	return writeAtomic(p, b)
}
func writeJExclusive(p string, v any) (bool, error) {
	b, e := j2.Marshal(v, j2.Deterministic(true))
	if e != nil {
		return false, e
	}
	f, e := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if e != nil {
		return false, e
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }()
	if e = f.Chmod(0o600); e == nil {
		_, e = f.Write(b)
	}
	if e == nil {
		e = f.Sync()
	}
	if c := f.Close(); e == nil {
		e = c
	}
	if e != nil {
		return false, e
	}
	if e = os.Link(tmp, p); errors.Is(e, os.ErrExist) {
		return false, nil
	} else if e != nil {
		return false, e
	}
	return true, nil
}
func writeAtomic(p string, b []byte) error {
	f, e := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if e != nil {
		return e
	}
	tmp := f.Name()
	if e = f.Chmod(0o600); e == nil {
		_, e = f.Write(b)
	}
	if e == nil {
		e = f.Sync()
	}
	if c := f.Close(); e == nil {
		e = c
	}
	if e == nil {
		e = os.Rename(tmp, p)
	}
	if e != nil {
		_ = os.Remove(tmp)
	}
	return e
}

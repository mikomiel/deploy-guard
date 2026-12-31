package scope

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mikomiel/deploy-guard/internal/contract"
	"github.com/mikomiel/deploy-guard/internal/driver"
)

const readyFDEnv = "DEPLOY_GUARD_READY_FD"

type boundedFileWriter struct {
	f         *os.File
	limit     int64
	written   int64
	truncated atomic.Bool
	writeErr  error
	once      sync.Once
	onExceed  func()
}

func (w *boundedFileWriter) Write(p []byte) (int, error) {
	orig := len(p)
	rem := max(w.limit-w.written, 0)
	if int64(orig) > rem {
		w.truncated.Store(true)
		if w.onExceed != nil {
			w.once.Do(w.onExceed)
		}
		p = p[:rem]
	}
	if len(p) > 0 && w.writeErr == nil {
		n, err := w.f.Write(p)
		w.written += int64(n)
		if err != nil {
			w.writeErr = err
		}
	}
	// Always report full consumption so io.Copy drains the pipe without SIGPIPE.
	return orig, nil
}

// RunSupervisor owns one detached driver execution inside scopeDir.
func RunSupervisor(scopeDir string) error {
	if !pgSupported {
		return ErrBackendUnavailable
	}
	if badAbs(scopeDir) {
		return fmt.Errorf("%w: scope dir", ErrInvalidConfig)
	}
	defer maskInterrupt()()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, termSignal)
	defer signal.Stop(sigCh)

	lockF, locked, err := tryLockFileRetry(filepath.Join(scopeDir, supervisorLockFile), 500*time.Millisecond, 5*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return ErrScopeExists
	}
	defer unlockFile(lockF)
	signalReady()

	outP, errP := filepath.Join(scopeDir, stdoutFile), filepath.Join(scopeDir, stderrFile)
	reqP, stopP, resP := filepath.Join(scopeDir, requestFile), filepath.Join(scopeDir, stopRequestedFile), filepath.Join(scopeDir, resultFile)
	spec, req, err := loadSupervisorInputs(scopeDir)
	if err != nil {
		_ = writeJ(resP, RunResult{
			RequestID: spec.RequestID, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: ExitProven, StdoutPath: outP, StderrPath: errP, Error: err.Error(),
		})
		return err
	}
	maxOut, maxErr := spec.MaxOutputBytes, spec.MaxStderrBytes
	if maxOut <= 0 {
		maxOut = driver.MaxMessageBytes
	}
	if maxErr <= 0 {
		maxErr = defaultMaxStderrBytes
	}
	grace, poll := time.Duration(spec.TeardownGraceNs), time.Duration(spec.PollIntervalNs)
	if grace <= 0 {
		grace = defaultTeardownGrace
	}
	if poll <= 0 {
		poll = defaultPollInterval
	}

	outF, err := os.OpenFile(outP, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	errF, err := os.OpenFile(errP, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		_ = outF.Close()
		return err
	}
	closeLogs := func() error {
		return errors.Join(outF.Sync(), outF.Close(), errF.Sync(), errF.Close())
	}
	if exists, serr := stopRequested(stopP); serr != nil {
		_ = closeLogs()
		return serr
	} else if exists {
		r := RunResult{
			RequestID: spec.RequestID, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: ExitProven, Stopped: true, StdoutPath: outP, StderrPath: errP,
		}
		if cerr := closeLogs(); cerr != nil {
			r.Error = cerr.Error()
		}
		return writeJ(resP, r)
	}

	reqF, err := os.Open(reqP)
	if err != nil {
		_ = closeLogs()
		return err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = reqF.Close()
		_ = closeLogs()
		return err
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = reqF.Close()
		_ = outR.Close()
		_ = outW.Close()
		_ = closeLogs()
		return err
	}

	budgetCh := make(chan struct{})
	var budgetOnce sync.Once
	trip := func() { budgetOnce.Do(func() { close(budgetCh) }) }
	outBW := &boundedFileWriter{f: outF, limit: int64(maxOut), onExceed: trip}
	errBW := &boundedFileWriter{f: errF, limit: int64(maxErr), onExceed: trip}

	driverLockF, locked, err := tryLockFile(filepath.Join(scopeDir, driverLockFile))
	if err != nil || !locked {
		_ = reqF.Close()
		_ = outR.Close()
		_ = outW.Close()
		_ = errR.Close()
		_ = errW.Close()
		_ = closeLogs()
		if err != nil {
			return err
		}
		return ErrScopeExists
	}

	env := slices.Clone(spec.Env)
	if env == nil {
		env = []string{}
	}
	cmd := exec.Command(spec.Command, append(slices.Clone(spec.Args), string(spec.Verb))...)
	cmd.Dir, cmd.Env, cmd.Stdin, cmd.Stdout, cmd.Stderr = spec.Dir, env, reqF, outW, errW
	cmd.ExtraFiles = []*os.File{driverLockF}
	configureDriver(cmd)
	if err := cmd.Start(); err != nil {
		unlockFile(driverLockF)
		_ = reqF.Close()
		_ = outR.Close()
		_ = outW.Close()
		_ = errR.Close()
		_ = errW.Close()
		_ = closeLogs()
		_ = writeJ(resP, RunResult{
			RequestID: spec.RequestID, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: ExitProven, StdoutPath: outP, StderrPath: errP, Error: err.Error(),
		})
		return err
	}
	pgid := cmd.Process.Pid
	if err := writeJ(filepath.Join(scopeDir, driverStateFile), driverState{PGID: pgid}); err != nil {
		// Close without LOCK_UN because the spawned child may hold the shared open file description.
		_ = driverLockF.Close()
		_ = reqF.Close()
		_ = outW.Close()
		_ = errW.Close()
		_ = outR.Close()
		_ = errR.Close()
		tErr := terminateDriverGroup(pgid, grace, poll)
		_ = cmd.Wait()
		_ = closeLogs()
		groupDead := isDriverGroupDead(probeGroup(pgid), pgid)
		var (
			held bool
			lerr error
		)
		if groupDead {
			held, lerr = waitFileUnlocked(filepath.Join(scopeDir, driverLockFile), grace, poll)
		} else {
			held, _, lerr = isFileLocked(filepath.Join(scopeDir, driverLockFile))
		}
		exitState := ExitUnproven
		errMsg := err.Error()
		if tErr == nil && groupDead && lerr == nil && !held {
			exitState = ExitProven
		} else {
			errMsg = fmt.Sprintf("%s: %s (term=%v groupDead=%t lockHeld=%t lockErr=%v)", ErrTeardownFailed, err, tErr, groupDead, held, lerr)
		}
		_ = writeJ(resP, RunResult{
			RequestID: spec.RequestID, CompletedAt: time.Now().UTC(), ExitCode: -1,
			ExitState: exitState, StdoutPath: outP, StderrPath: errP, Error: errMsg,
		})
		return err
	}
	// Close without LOCK_UN so the shared open file description stays locked until driver exits.
	_ = driverLockF.Close()
	_ = reqF.Close()
	_ = outW.Close()
	_ = errW.Close()

	var outCopyErr, errCopyErr error
	outDone, errDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(outDone); _, outCopyErr = io.Copy(outBW, outR) }()
	go func() { defer close(errDone); _, errCopyErr = io.Copy(errBW, errR) }()

	var stopInitiated, budgetTriggered atomic.Bool
	var termMu sync.Mutex
	var terminated bool
	var termErr error
	runTerminate := func() {
		termMu.Lock()
		terminated = true
		termMu.Unlock()
		err := terminateDriverGroup(pgid, grace, poll)
		termMu.Lock()
		termErr = err
		termMu.Unlock()
	}
	setErr := func(err error) {
		termMu.Lock()
		if termErr == nil {
			termErr = err
		}
		termMu.Unlock()
	}
	getTerm := func() (bool, error) {
		termMu.Lock()
		defer termMu.Unlock()
		return terminated, termErr
	}

	driverDone, watcherDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watcherDone)
		tick := time.NewTicker(poll)
		defer tick.Stop()
		watchSig, watchBudget, watchTick := sigCh, budgetCh, tick.C
		for {
			select {
			case <-driverDone:
				return
			case <-watchSig:
				stopInitiated.Store(true)
				watchSig = nil
				runTerminate()
			case <-watchTick:
				if ok, serr := stopRequested(stopP); serr != nil {
					setErr(serr)
					tick.Stop()
					watchTick = nil
				} else if ok {
					stopInitiated.Store(true)
					tick.Stop()
					watchTick = nil
					runTerminate()
				}
			case <-watchBudget:
				watchBudget = nil
				if !stopInitiated.Load() {
					budgetTriggered.Store(true)
					runTerminate()
				}
			}
		}
	}()

	waitErr := cmd.Wait()
	close(driverDone)
	<-watcherDone

	code, exitedNormally := 0, true
	if waitErr != nil {
		exitedNormally, code = false, -1
		if ee, ok := errors.AsType[*exec.ExitError](waitErr); ok && ee.Exited() {
			code = ee.ExitCode()
			exitedNormally = code > 0
		}
	}

	// Drain remaining group members while honoring late stop/budget triggers.
	groupGone := isDriverGroupDead(probeGroup(pgid), pgid)
	if !groupGone {
		drainTick := time.NewTicker(poll)
		defer drainTick.Stop()
		watchSig, watchBudget := sigCh, budgetCh
		if did, _ := getTerm(); did {
			watchBudget = nil
		}
	drain:
		for !groupGone {
			if _, te := getTerm(); te != nil {
				break
			}
			select {
			case <-watchSig:
				stopInitiated.Store(true)
				watchSig = nil
				runTerminate()
			case <-watchBudget:
				watchBudget = nil
				if !stopInitiated.Load() {
					budgetTriggered.Store(true)
					runTerminate()
				}
			case <-drainTick.C:
				if ok, serr := stopRequested(stopP); serr != nil {
					setErr(serr)
					break drain
				} else if ok {
					stopInitiated.Store(true)
					runTerminate()
				} else if (outBW.truncated.Load() || errBW.truncated.Load()) && !stopInitiated.Load() {
					budgetTriggered.Store(true)
					runTerminate()
				}
			}
			groupGone = isDriverGroupDead(probeGroup(pgid), pgid)
		}
	}
	if !groupGone && (stopInitiated.Load() || budgetTriggered.Load()) {
		runTerminate()
		groupGone = isDriverGroupDead(probeGroup(pgid), pgid)
	}

	dl := time.Now().Add(grace)
	_ = outR.SetReadDeadline(dl)
	_ = errR.SetReadDeadline(dl)
	<-outDone
	<-errDone
	_ = outR.Close()
	_ = errR.Close()

	waitDelayed := errors.Is(outCopyErr, os.ErrDeadlineExceeded) || errors.Is(errCopyErr, os.ErrDeadlineExceeded)
	if errors.Is(outCopyErr, os.ErrDeadlineExceeded) {
		outCopyErr = nil
	}
	if errors.Is(errCopyErr, os.ErrDeadlineExceeded) {
		errCopyErr = nil
	}
	syncErr := closeLogs()
	ioErr := errors.Join(outBW.writeErr, outCopyErr, errBW.writeErr, errCopyErr, syncErr)
	_, tErr := getTerm()

	var (
		drvLockHeld bool
		drvLockErr  error
	)
	if groupGone && !waitDelayed {
		drvLockHeld, drvLockErr = waitFileUnlocked(filepath.Join(scopeDir, driverLockFile), grace, poll)
	} else {
		drvLockHeld, _, drvLockErr = isFileLocked(filepath.Join(scopeDir, driverLockFile))
	}
	exitState := ExitUnproven
	if groupGone && !waitDelayed && drvLockErr == nil && !drvLockHeld {
		exitState = ExitProven
	}
	res := RunResult{
		RequestID: spec.RequestID, CompletedAt: time.Now().UTC(), ExitCode: code,
		ExitState: exitState, StdoutPath: outP, StderrPath: errP,
		StdoutTruncated: outBW.truncated.Load(), StderrTruncated: errBW.truncated.Load(),
	}
	switch {
	case exitState != ExitProven:
		switch {
		case tErr != nil:
			res.Error = fmt.Sprintf("%s: %v", ErrTeardownFailed, tErr)
		case drvLockErr != nil:
			res.Error = fmt.Sprintf("%s: %v", ErrTeardownFailed, drvLockErr)
		case drvLockHeld:
			res.Error = fmt.Sprintf("%s: driver lock still held", ErrTeardownFailed)
		default:
			res.Error = ErrTeardownFailed.Error()
		}
	case stopInitiated.Load():
		res.Stopped = true
	case res.StdoutTruncated || res.StderrTruncated:
		res.Error = ErrOutputTooLarge.Error()
	case ioErr != nil:
		res.Error = ioErr.Error()
	default:
		finalizeResult(&res, req, outP, errP, code, exitedNormally, waitErr)
	}
	return writeJ(resP, res)
}

func finalizeResult(res *RunResult, req driver.Request, outP, errP string, code int, exitedNormally bool, waitErr error) {
	raw, err := os.ReadFile(outP)
	if err != nil {
		res.Error = err.Error()
		return
	}
	if _, err := os.Stat(errP); err != nil {
		res.Error = err.Error()
		return
	}
	if waitErr == nil {
		resp, err := driver.DecodeResponse(raw)
		if err != nil {
			res.Error = err.Error()
			return
		}
		if err := resp.ValidateFor(req); err != nil {
			res.Error = err.Error()
			return
		}
		res.Response = &resp
		return
	}
	if exitedNormally && len(raw) > 0 {
		if resp, err := driver.DecodeResponse(raw); err == nil && resp.ValidateFor(req) == nil {
			eff := resp.State
			if eff == "" && resp.Observed != nil {
				eff = resp.Observed.State
			}
			if resp.Outcome == contract.OutcomeOK && (eff == "" || eff == contract.StateSucceeded) {
				res.Error = fmt.Errorf("%w: exit %d with ok/%q", driver.ErrResponseContradiction, code, eff).Error()
				return
			}
			res.Response = &resp
			return
		}
	}
	res.Error = waitErr.Error()
}

func loadSupervisorInputs(scopeDir string) (scopeSpec, driver.Request, error) {
	spec, ok, err := readJ[scopeSpec](filepath.Join(scopeDir, specFile))
	if err != nil {
		return spec, driver.Request{}, err
	}
	if !ok {
		return spec, driver.Request{}, fmt.Errorf("%w: missing %s", ErrInvalidConfig, specFile)
	}
	if !validScopeID(spec.RequestID) {
		return spec, driver.Request{}, fmt.Errorf("%w: %q", ErrInvalidRequestID, spec.RequestID)
	}
	if badAbs(spec.Command) || (spec.Dir != "" && badAbs(spec.Dir)) || hasNull(spec.Args) || hasBadLines(spec.Env) {
		return spec, driver.Request{}, ErrInvalidConfig
	}
	switch spec.Backend {
	case "", BackendProcessGroup, BackendSystemd:
	default:
		return spec, driver.Request{}, fmt.Errorf("%w: backend %q", ErrInvalidConfig, spec.Backend)
	}
	if err := spec.Limits.Validate(); err != nil {
		return spec, driver.Request{}, err
	}
	if spec.Limits != (Limits{}) && spec.Backend != BackendSystemd {
		return spec, driver.Request{}, ErrBackendUnavailable
	}
	reqBytes, err := os.ReadFile(filepath.Join(scopeDir, requestFile))
	if err != nil {
		return spec, driver.Request{}, err
	}
	req, err := driver.DecodeRequest(reqBytes)
	if err != nil {
		return spec, driver.Request{}, err
	}
	if req.RequestID != spec.RequestID || req.Verb != spec.Verb {
		return spec, driver.Request{}, fmt.Errorf("%w: request/spec mismatch", ErrInvalidConfig)
	}
	return spec, req, nil
}

func signalReady() {
	raw := os.Getenv(readyFDEnv)
	_ = os.Unsetenv(readyFDEnv)
	if fd, err := strconv.Atoi(raw); err == nil && fd > 2 {
		if f := os.NewFile(uintptr(fd), "ready"); f != nil {
			_, _ = f.Write([]byte("1"))
			_ = f.Close()
		}
	}
}

func stopRequested(path string) (bool, error) {
	if _, err := os.Stat(path); err == nil {
		return true, nil
	} else if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else {
		return false, err
	}
}

func maskInterrupt() func() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	return func() { signal.Stop(ch) }
}

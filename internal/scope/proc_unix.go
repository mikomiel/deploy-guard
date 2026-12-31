//go:build unix

package scope

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	pgSupported = true
	termSignal  = syscall.SIGTERM
)

func configureSupervisor(c *exec.Cmd) { c.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }
func configureDriver(c *exec.Cmd)     { c.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

func tryLockFile(path string) (*os.File, bool, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return f, true, nil
}

func lockFile(path string, shared bool) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	how := syscall.LOCK_EX
	if shared {
		how = syscall.LOCK_SH
	}
	for {
		err = syscall.Flock(int(f.Fd()), how)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			return nil, err
		}
	}
}

func lockExistingFileShared(path string) (*os.File, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH)
		if err == nil {
			return f, true, nil
		}
		if !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			return nil, false, err
		}
	}
}

func isFileLocked(path string) (bool, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, false, nil
		}
		return false, true, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return true, true, nil
		}
		return false, true, err
	}
	unlockFile(f)
	return false, true, nil
}

func tryLockFileRetry(path string, timeout, poll time.Duration) (*os.File, bool, error) {
	f, locked, err := tryLockFile(path)
	if err != nil || locked {
		return f, locked, err
	}
	dl, tick := time.Now().Add(timeout), time.NewTicker(poll)
	defer tick.Stop()
	for time.Now().Before(dl) {
		<-tick.C
		if f, locked, err = tryLockFile(path); err != nil || locked {
			return f, locked, err
		}
	}
	return tryLockFile(path)
}

func unlockFile(f *os.File) {
	if f != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
}

func probeGroup(pgid int) error {
	if pgid <= 0 {
		return syscall.EINVAL
	}
	return syscall.Kill(-pgid, 0)
}

func isDriverGroupDead(sigErr error, pgid int) bool {
	if errors.Is(sigErr, syscall.ESRCH) || errors.Is(sigErr, os.ErrProcessDone) {
		return true
	}
	if sigErr != nil || pgid <= 0 || runtime.GOOS != "linux" {
		return false
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false
	}
	for _, e := range entries {
		name := e.Name()
		if !isDigits(name) {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", name, "stat"))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
				continue
			}
			return false
		}
		state, pgrp, ok := parseProcStat(string(data))
		if !ok || (pgrp == pgid && state != "Z" && state != "X" && state != "x") {
			return false
		}
	}
	return true
}

func isDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

func parseProcStat(line string) (string, int, bool) {
	idx := strings.LastIndexByte(line, ')')
	if idx < 0 || idx+2 >= len(line) {
		return "", 0, false
	}
	fields := strings.Fields(line[idx+2:])
	if len(fields) < 3 {
		return "", 0, false
	}
	p, err := strconv.Atoi(fields[2])
	return fields[0], p, err == nil
}

func terminateDriverGroup(pgid int, grace, poll time.Duration) error {
	if pgid <= 0 {
		return fmt.Errorf("%w: invalid pgid %d", ErrTeardownFailed, pgid)
	}
	if isDriverGroupDead(probeGroup(pgid), pgid) {
		return nil
	}
	for _, step := range []struct {
		sig syscall.Signal
		dur time.Duration
	}{{syscall.SIGTERM, grace}, {syscall.SIGKILL, max(grace, time.Second)}} {
		if err := syscall.Kill(-pgid, step.sig); err != nil && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("%w: signal %v pgid %d: %w", ErrTeardownFailed, step.sig, pgid, err)
		}
		if waitGroupDead(pgid, step.dur, poll) {
			return nil
		}
	}
	return fmt.Errorf("%w: pgid %d survived sigkill", ErrTeardownFailed, pgid)
}

func waitGroupDead(pgid int, timeout, poll time.Duration) bool {
	if isDriverGroupDead(probeGroup(pgid), pgid) {
		return true
	}
	dl, tick := time.Now().Add(timeout), time.NewTicker(poll)
	defer tick.Stop()
	for time.Now().Before(dl) {
		<-tick.C
		if isDriverGroupDead(probeGroup(pgid), pgid) {
			return true
		}
	}
	return isDriverGroupDead(probeGroup(pgid), pgid)
}

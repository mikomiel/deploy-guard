//go:build windows

package scope

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const pgSupported = false

func configureProcGroup(*exec.Cmd) {}
func processPGID(pid int) int      { return pid }
func isProcessGroupAlive(pid, _ int) bool {
	h, e := syscall.OpenProcess(0x1000, false, uint32(max(pid, 0)))
	if e != nil {
		return pid > 0 && errors.Is(e, syscall.ERROR_ACCESS_DENIED)
	}
	defer syscall.CloseHandle(h)
	var code uint32
	return pid > 0 && syscall.GetExitCodeProcess(h, &code) == nil && code == 259
}
func terminateProcessGroup(pid, _ int, grace, poll time.Duration) error {
	p, e := os.FindProcess(pid)
	if e != nil {
		return e
	}
	_ = p.Kill()
	if !waitUntil(max(grace, time.Second), poll, func() bool { return !isProcessGroupAlive(pid, pid) }) {
		return errors.New("process alive")
	}
	return nil
}
func tryLockFile(string) (*os.File, bool, error) { return nil, false, ErrBackendUnavailable }
func unlockFile(*os.File)                        {}

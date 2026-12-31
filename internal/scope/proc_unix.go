//go:build unix

package scope

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"
	"time"
)

const pgSupported = true

func configureProcGroup(c *exec.Cmd) { c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
func processPGID(pid int) int {
	if g, e := syscall.Getpgid(pid); e == nil && g > 0 {
		return g
	}
	return pid
}
func alive(t int) bool { e := syscall.Kill(t, 0); return e == nil || errors.Is(e, syscall.EPERM) }
func pstat(p int) (st, pg string, ok bool) {
	b, e := os.ReadFile("/proc/" + strconv.Itoa(p) + "/stat")
	if i := bytes.LastIndexByte(b, ')'); e == nil && i >= 0 && i+2 < len(b) {
		if f := bytes.Fields(b[i+2:]); len(f) >= 3 {
			return string(f[0]), string(f[2]), true
		}
	}
	return "", "", false
}
func isProcessGroupAlive(pid, pgid int) bool {
	if runtime.GOOS == "linux" && pgid > 0 {
		if st, _, ok := pstat(pid); !ok || st == "Z" || st == "X" {
			ents, e := os.ReadDir("/proc")
			want := strconv.Itoa(pgid)
			for _, ent := range ents {
				if p, er := strconv.Atoi(ent.Name()); e == nil && er == nil && p > 0 {
					if s, g, ok := pstat(p); ok && s != "Z" && s != "X" && g == want {
						return true
					}
				}
			}
			return false
		}
	}
	return (pgid > 0 && alive(-pgid)) || (pid > 0 && alive(pid))
}
func terminateProcessGroup(pid, pgid int, grace, poll time.Duration) error {
	if pgid <= 0 {
		pgid = pid
	}
	for i, sig := range [2]syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
		if pgid > 0 {
			_ = syscall.Kill(-pgid, sig)
		}
		if pid > 0 && pid != pgid {
			_ = syscall.Kill(pid, sig)
		}
		d := grace
		if i == 1 {
			d = max(grace, time.Second)
		}
		if waitUntil(d, poll, func() bool { return !isProcessGroupAlive(pid, pgid) }) {
			return nil
		}
	}
	return errors.New("process group alive")
}
func tryLockFile(p string) (*os.File, bool, error) {
	f, e := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if e != nil {
		return nil, false, e
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		_ = f.Close()
		if errors.Is(e, syscall.EWOULDBLOCK) || errors.Is(e, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, e
	}
	return f, true, nil
}
func unlockFile(f *os.File) {
	if f != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
}

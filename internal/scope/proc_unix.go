//go:build unix

package scope

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"slices"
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
func pstat(p int) (st, pg, start string, ok bool) {
	b, e := os.ReadFile("/proc/" + strconv.Itoa(p) + "/stat")
	if i := bytes.LastIndexByte(b, ')'); e == nil && i >= 0 && i+2 < len(b) {
		if f := bytes.Fields(b[i+2:]); len(f) >= 20 {
			return string(f[0]), string(f[2]), string(f[19]), true
		}
	}
	return "", "", "", false
}
func processStartTicks(pid int) string {
	if runtime.GOOS == "linux" && pid > 0 {
		if _, _, start, ok := pstat(pid); ok {
			return start
		}
	}
	return ""
}
func scanProcGroupAlive(pid, pgid int, startTicks string, wantStart uint64, checkStart bool) bool {
	ents, e := os.ReadDir("/proc")
	if e != nil {
		return false
	}
	want := strconv.Itoa(pgid)
	for _, ent := range ents {
		p, er := strconv.Atoi(ent.Name())
		if er != nil || p <= 0 || p == pid {
			continue
		}
		s, g, ps, ok := pstat(p)
		if !ok || s == "Z" || s == "X" || g != want {
			continue
		}
		if checkStart {
			if p == pgid && ps != startTicks {
				continue
			}
			st, err := strconv.ParseUint(ps, 10, 64)
			if err != nil || st < wantStart {
				continue
			}
		}
		return true
	}
	return false
}
func isProcessGroupAlive(pid, pgid int, startTicks string) bool {
	if runtime.GOOS == "linux" && pgid > 0 {
		if startTicks != "" {
			wantStart, err := strconv.ParseUint(startTicks, 10, 64)
			if err != nil {
				return false
			}
			if st, _, start, ok := pstat(pid); ok {
				if start != startTicks {
					return false
				}
				if st != "Z" && st != "X" {
					return true
				}
			}
			return scanProcGroupAlive(pid, pgid, startTicks, wantStart, true)
		}
		if st, _, _, ok := pstat(pid); !ok || st == "Z" || st == "X" {
			return scanProcGroupAlive(pid, pgid, "", 0, false)
		}
	}
	return (pgid > 0 && alive(-pgid)) || (pid > 0 && alive(pid))
}
func findProcessByToken(token string) (pid, pgid int, startTicks string, found bool) {
	if runtime.GOOS != "linux" || token == "" {
		return 0, 0, "", false
	}
	ents, e := os.ReadDir("/proc")
	if e != nil {
		return 0, 0, "", false
	}
	self := os.Getpid()
	want := []byte(scopeTokenEnv + "=" + token)
	var bestStart uint64
	for _, ent := range ents {
		p, er := strconv.Atoi(ent.Name())
		if er != nil || p <= 0 || p == self {
			continue
		}
		st, _, start, ok := pstat(p)
		if !ok || st == "Z" || st == "X" {
			continue
		}
		b, er := os.ReadFile("/proc/" + ent.Name() + "/environ")
		if er != nil {
			continue
		}
		if slices.ContainsFunc(bytes.Split(b, []byte{0}), func(v []byte) bool { return bytes.Equal(v, want) }) {
			pg := processPGID(p)
			if p == pg {
				return p, pg, start, true
			}
			ts, te := strconv.ParseUint(start, 10, 64)
			if !found || (te == nil && (bestStart == 0 || ts < bestStart)) {
				pid, pgid, startTicks, found = p, pg, start, true
				if te == nil {
					bestStart = ts
				}
			}
		}
	}
	return pid, pgid, startTicks, found
}
func terminateProcessGroup(pid, pgid int, startTicks string, grace, poll time.Duration) error {
	if !isProcessGroupAlive(pid, pgid, startTicks) {
		return nil
	}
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
		if waitUntil(d, poll, func() bool { return !isProcessGroupAlive(pid, pgid, startTicks) }) {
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

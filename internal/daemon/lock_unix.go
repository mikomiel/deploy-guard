//go:build unix

package daemon

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

type daemonLock struct {
	f *os.File
}

func acquireDaemonLock(path string) (*daemonLock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open daemon lock %q: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %q", ErrDaemonLocked, path)
		}
		return nil, fmt.Errorf("flock daemon lock %q: %w", path, err)
	}
	return &daemonLock{f: f}, nil
}

func (l *daemonLock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	flockErr := syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	closeErr := l.f.Close()
	l.f = nil
	return errors.Join(flockErr, closeErr)
}

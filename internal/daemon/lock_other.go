//go:build !unix

package daemon

import (
	"fmt"

	"github.com/mikomiel/deploy-guard/internal/scope"
)

type daemonLock struct{}

func acquireDaemonLock(string) (*daemonLock, error) {
	return nil, fmt.Errorf("%w: daemon lock requires unix flock", scope.ErrBackendUnavailable)
}

func (l *daemonLock) release() error { return nil }

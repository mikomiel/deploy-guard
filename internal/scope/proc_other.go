//go:build !unix

package scope

import (
	"os"
	"os/exec"
	"time"
)

const pgSupported = false

var termSignal = os.Interrupt

func configureSupervisor(*exec.Cmd)                         {}
func configureDriver(*exec.Cmd)                             {}
func tryLockFile(string) (*os.File, bool, error)            { return nil, false, ErrBackendUnavailable }
func lockFile(string, bool) (*os.File, error)               { return nil, ErrBackendUnavailable }
func lockExistingFileShared(string) (*os.File, bool, error) { return nil, false, ErrBackendUnavailable }
func isFileLocked(string) (bool, bool, error)               { return false, false, ErrBackendUnavailable }
func tryLockFileRetry(string, time.Duration, time.Duration) (*os.File, bool, error) {
	return nil, false, ErrBackendUnavailable
}
func unlockFile(*os.File)                                          {}
func probeGroup(int) error                                         { return ErrBackendUnavailable }
func isDriverGroupDead(error, int) bool                            { return false }
func terminateDriverGroup(int, time.Duration, time.Duration) error { return ErrBackendUnavailable }

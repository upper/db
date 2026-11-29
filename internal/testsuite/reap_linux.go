//go:build integration && linux

package testsuite

import (
	"fmt"
	"sync"
	"syscall"
)

var childReaper struct {
	sync.Once
	err error
}

func prepareChildReaping() error {
	childReaper.Do(func() {
		// PR_SET_CHILD_SUBREAPER (linux/prctl.h): orphaned invocation workers become
		// children of this test process, instead of relying on the runner's PID 1.
		_, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, 36, 1, 0, 0, 0, 0)
		if errno != 0 {
			childReaper.err = fmt.Errorf("enable test-process child reaping: %w", errno)
		}
	})
	return childReaper.err
}

//go:build integration && !windows

package testsuite

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// Every invocation creates a separate process group. Signals target only that
// positively attributed group, never a name, age, or shared runner process.
func runProvisionCommand(cmd *exec.Cmd) error {
	if err := prepareChildReaping(); err != nil {
		return err
	}

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}

	if err := cmd.Start(); err != nil {
		return err
	}

	waitErr := cmd.Wait() // joins the group leader, including the cancellation path
	deadline := time.Now().Add(3 * time.Second)

	for {
		// The leader was joined above. Reap only adopted children in this exact
		// invocation group; never Wait(-1), which could consume another command.
		for {
			var status syscall.WaitStatus
			pid, err := syscall.Wait4(-cmd.Process.Pid, &status, syscall.WNOHANG, nil)
			if pid <= 0 || err != nil {
				break
			}
		}

		err := syscall.Kill(-cmd.Process.Pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return waitErr
		}
		if err != nil {
			return errors.Join(waitErr, errProcessGroupLive, err)
		}

		// Also stop a worker forked while cancellation was being delivered.
		if err = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return errors.Join(waitErr, errProcessGroupLive, err)
		}
		if time.Now().After(deadline) {
			return errors.Join(waitErr, errProcessGroupLive, fmt.Errorf("process group %d did not disappear", cmd.Process.Pid))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

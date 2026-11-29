//go:build integration && windows

package testsuite

import (
	"fmt"
	"os/exec"
)

func runProvisionCommand(_ *exec.Cmd) error {
	return fmt.Errorf("Ansible integration tests require a POSIX control host")
}

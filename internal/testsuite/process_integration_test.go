//go:build integration && !windows

package testsuite

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProvisionProcessStop(t *testing.T) {
	t.Run("cancel", func(t *testing.T) { testProvisionProcessStop(t, false) })
	t.Run("deadline", func(t *testing.T) { testProvisionProcessStop(t, true) })
}

func testProvisionProcessStop(t *testing.T, deadline bool) {
	dir := t.TempDir()
	started, late := filepath.Join(dir, "started"), filepath.Join(dir, "late-effect")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// The worker would produce a late side effect if only its parent were killed.
	delay := "1"
	if deadline {
		delay = "10"
	}
	cmd := exec.CommandContext(ctx, "sh", "-c", `sh -c 'touch "$1"; sleep "$3"; touch "$2"' child "$1" "$2" "$3" & wait`, "parent", started, late, delay)
	done := make(chan error, 1)
	go func() { done <- runProvisionCommand(cmd) }()
	require.Eventually(t, func() bool { _, err := os.Stat(started); return err == nil }, 5*time.Second, 10*time.Millisecond)
	if !deadline {
		cancel()
	}
	select {
	case err := <-done:
		require.Error(t, err)
		require.False(t, errors.Is(err, errProcessGroupLive), "cleanup must not race a live descendant")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "owned provisioning process group did not stop")
	}
	if deadline {
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	}
	require.ErrorIs(t, syscall.Kill(-cmd.Process.Pid, 0), syscall.ESRCH)
	time.Sleep(1200 * time.Millisecond)
	_, err := os.Stat(late)
	require.True(t, os.IsNotExist(err), "cancelled worker must not write after teardown could begin")
}

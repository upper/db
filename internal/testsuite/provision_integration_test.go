//go:build integration && !windows

package testsuite

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func dockerOutput(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, "docker fixture operation: %s", out)
	return out
}

func removeFixture(t *testing.T, id string) {
	t.Helper()
	out, err := exec.Command("docker", "rm", "-f", "-v", id).CombinedOutput()
	if err != nil && strings.Contains(string(out), "No such container") {
		return
	}
	require.NoError(t, err, "could not remove this test's fixture container")
}

func receiptFor(t *testing.T, r *databaseRun) resourceReceipt {
	t.Helper()
	data, err := os.ReadFile(r.resource)
	require.NoError(t, err)
	var receipt resourceReceipt
	require.NoError(t, json.Unmarshal(data, &receipt))
	require.Equal(t, r.prefix, receipt.Run)
	require.NotEmpty(t, receipt.ID)
	return receipt
}

func TestProvisionOwnershipAndEndpoint(t *testing.T) {
	selection := os.Getenv("TARGET")
	if selection != "" && selection != "postgresql" && selection != "postgresql-17" {
		t.Skip("provisioning regression fixture uses postgresql-17")
	}
	targets, err := targetsFor("postgresql", "postgresql-17")
	require.NoError(t, err)
	require.Len(t, targets, 1)
	r := newDatabaseRun(t, targets[0])
	t.Cleanup(func() { require.NoError(t, r.provision("down")) })
	foreignID := strings.TrimSpace(string(dockerOutput(t, "create", "--name", r.name, "--label", "upper.db.test-run=another-run", "--memory=128m", "--memory-swap=128m", "postgres:"+targets[0].Version)))
	t.Cleanup(func() {
		if foreignID != "" {
			removeFixture(t, foreignID)
		}
	})
	// A same-name object is test-owned, but deliberately foreign to this run.
	for _, action := range []string{"up", "down"} {
		require.Error(t, r.provision(action), "must refuse foreign ownership on %s", action)
		state := strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.Id}} {{.State.Status}} {{index .Config.Labels \"upper.db.test-run\"}}", foreignID)))
		require.Equal(t, foreignID+" created another-run", state, "foreign fixture must remain unchanged")
	}
	removeFixture(t, foreignID)
	foreignID = ""

	// Keep an unrelated port bound, and start two independent run inventories at
	// once. Docker must allocate distinct endpoints without a released reservation.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	second := newDatabaseRun(t, targets[0])
	t.Cleanup(func() { require.NoError(t, second.provision("down")) })
	runs := []*databaseRun{r, second}
	errs := make([]error, len(runs))
	var wg sync.WaitGroup
	for i, run := range runs {
		wg.Add(1)
		go func(i int, run *databaseRun) { defer wg.Done(); errs[i] = run.provision("up") }(i, run)
	}
	wg.Wait() // join both startup invocations before any failure can start cleanup
	for _, err := range errs {
		require.NoError(t, err)
	}
	ports := map[string]bool{}
	for _, run := range runs {
		conn, err := run.endpoint()
		require.NoError(t, err)
		receipt := receiptFor(t, run)
		inspected := strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{(index (index .NetworkSettings.Ports \"5432/tcp\") 0).HostPort}}", receipt.ID)))
		require.Equal(t, inspected, conn.Port, "helper endpoint must come from the owned container")
		require.Equal(t, "2147483648 2147483648", strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}", receipt.ID))), "retain 2 GiB memory and no-swap limits")
		require.NotEqual(t, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port), conn.Port)
		require.False(t, ports[conn.Port], "concurrent runs must have distinct ports")
		ports[conn.Port] = true
	}
	// A failed repeated startup must not adopt/recreate even this run's object.
	firstReceipt := receiptFor(t, r)
	require.Error(t, r.provision("up"))
	// Bind cleanup to the immutable ID, even after its original name is replaced.
	dockerOutput(t, "rename", firstReceipt.ID, r.name+"_renamed")
	foreignID = strings.TrimSpace(string(dockerOutput(t, "create", "--name", r.name, "--label", "upper.db.test-run=another-run", "--memory=128m", "--memory-swap=128m", "postgres:"+targets[0].Version)))
	require.NoError(t, r.provision("down"))
	require.NoError(t, r.provision("down"), "removing an already absent recorded ID is idempotent")
	require.Equal(t, foreignID+" created", strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.Id}} {{.State.Status}}", foreignID))))
	_, err = exec.Command("docker", "inspect", firstReceipt.ID).Output()
	require.Error(t, err)

	// Fail after container creation but before its receipt can be written. Cleanup
	// must inspect the fallback name, verify its label, then delete that exact ID.
	failed := newDatabaseRun(t, targets[0])
	t.Cleanup(func() { require.NoError(t, failed.provision("down")) })
	data, err := os.ReadFile(failed.inventory)
	require.NoError(t, err)
	var inventory map[string]map[string]interface{}
	require.NoError(t, json.Unmarshal(data, &inventory))
	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blocker, []byte("fixture"), 0600))
	failed.resource = filepath.Join(blocker, "resource.json")
	inventory["all"]["vars"].(map[string]interface{})["test_resource_file"] = failed.resource
	data, err = json.Marshal(inventory)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(failed.inventory, data, 0600))
	require.Error(t, failed.provision("up"))
	createdID := strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.Id}}", failed.name)))
	require.NoError(t, failed.provision("down"))
	_, err = exec.Command("docker", "inspect", createdID).Output()
	require.Error(t, err, "failed startup resource must be removed")
}

func TestProvisionExclusiveCreation(t *testing.T) {
	selection := os.Getenv("TARGET")
	if selection != "" && selection != "postgresql" && selection != "postgresql-17" {
		t.Skip("creation regression fixture uses postgresql-17")
	}
	targets, err := targetsFor("postgresql", "postgresql-17")
	require.NoError(t, err)
	require.Len(t, targets, 1)
	r := newDatabaseRun(t, targets[0])
	t.Cleanup(func() { require.NoError(t, r.provision("down")) })
	realDocker, err := exec.LookPath("docker")
	require.NoError(t, err)
	dir := t.TempDir()
	idFile := filepath.Join(dir, "competing-fixture-id")
	// This invocation-local test double inserts our own deliberately foreign-labelled
	// fixture AFTER the real ownership check, at the create boundary. It never
	// changes the runner's PATH or touches a resource from another test/session.
	wrapper := `#!/bin/sh
set -eu
if [ "$1" = create ] && [ ! -s "$UPPER_TEST_RACE_ID" ]; then
  "$UPPER_TEST_REAL_DOCKER" create --name "$UPPER_TEST_RACE_NAME" --label upper.db.test-run=another-run --memory=128m --memory-swap=128m "$UPPER_TEST_RACE_IMAGE" > "$UPPER_TEST_RACE_ID"
fi
exec "$UPPER_TEST_REAL_DOCKER" "$@"
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(wrapper), 0755))
	t.Cleanup(func() {
		if data, err := os.ReadFile(idFile); err == nil {
			id := strings.TrimSpace(string(data))
			if len(id) == 64 {
				removeFixture(t, id)
			}
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	err = r.provisionContext(ctx, "up",
		"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"UPPER_TEST_REAL_DOCKER="+realDocker, "UPPER_TEST_RACE_NAME="+r.name,
		"UPPER_TEST_RACE_IMAGE=postgres:"+targets[0].Version, "UPPER_TEST_RACE_ID="+idFile)
	require.Error(t, err, "an intervening name occupant must cause a conflict, never adoption")
	data, err := os.ReadFile(idFile)
	require.NoError(t, err, "the test must have reached the create boundary")
	id := strings.TrimSpace(string(data))
	require.Regexp(t, "^[a-f0-9]{64}$", id)
	expected := id + " created another-run"
	require.Equal(t, expected, strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.Id}} {{.State.Status}} {{index .Config.Labels \"upper.db.test-run\"}}", id))))
	require.Error(t, r.provision("down"), "cleanup must refuse the competing fixture too")
	require.Equal(t, expected, strings.TrimSpace(string(dockerOutput(t, "inspect", "--format", "{{.Id}} {{.State.Status}} {{index .Config.Labels \"upper.db.test-run\"}}", id))))
}

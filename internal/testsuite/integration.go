//go:build integration

package testsuite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type Connection struct{ Host, Port, User, Password, Database string }

var errProcessGroupLive = errors.New("provision process group is not quiescent; cleanup withheld")

type databaseRun struct {
	processErr                        error
	inventory, resource, prefix, name string
	connection                        Connection
}

type resourceReceipt struct {
	ID   string `json:"id"`
	Run  string `json:"run"`
	Port string `json:"port"`
}

func newDatabaseRun(t *testing.T, target Target) *databaseRun {
	t.Helper()
	host := os.Getenv("DB_HOST")
	if host == "" {
		host = "127.0.0.1"
	}

	var token [16]byte
	_, err := rand.Read(token[:])
	require.NoError(t, err)

	dir := t.TempDir()
	run := &databaseRun{
		inventory: filepath.Join(dir, "inventory.json"),
		resource:  filepath.Join(dir, "resource.json"),
		prefix:    "upper_db_" + hex.EncodeToString(token[:]) + "_",
		connection: Connection{
			Host:     host,
			User:     "upper_db_user",
			Password: "Upper_" + hex.EncodeToString(token[:]),
			Database: "upper_db",
		},
	}
	run.name = run.prefix + target.Name

	family := target.Adapter
	if family == "mongo" {
		family = "mongodb"
	}

	vars := map[string]interface{}{
		"test_container_name":   run.name,
		"container_name_prefix": run.prefix,
		"container_bind_ip":     host,

		"db_username": run.connection.User,
		"db_password": run.connection.Password,
		"db_name":     run.connection.Database,

		"container_memory":       "2G",
		"health_check_retries":   30,
		"health_check_delay":     5,
		"docker_public_registry": "docker.io/",

		"test_resource_file": run.resource,
		family + "_version":  target.Version,
	}

	inventory := map[string]interface{}{
		"all": map[string]interface{}{
			"vars": vars,
			"hosts": map[string]interface{}{
				family + "-test": map[string]interface{}{},
			},
		},
	}

	payload, err := json.Marshal(inventory)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(run.inventory, payload, 0600))
	return run
}

func (r *databaseRun) endpoint() (Connection, error) {
	payload, err := os.ReadFile(r.resource)
	if err != nil {
		return Connection{}, err
	}

	var receipt resourceReceipt
	if err = json.Unmarshal(payload, &receipt); err != nil {
		return Connection{}, err
	}

	port, err := strconv.Atoi(receipt.Port)
	if err != nil || port < 1 || port > 65535 || receipt.ID == "" || receipt.Run != r.prefix {
		return Connection{}, fmt.Errorf("invalid owned database endpoint receipt")
	}

	conn := r.connection
	conn.Port = receipt.Port
	return conn, nil
}

// RunIntegration provisions one run-owned database at a time. TARGET may select
// either a family (postgresql) or a registry entry (postgresql-17).
func RunIntegration(t *testing.T, adapter string, factory func(Connection) (Helper, suite.TestingSuite)) {
	t.Helper()
	targets, err := targetsFor(adapter, os.Getenv("TARGET"))
	require.NoError(t, err)

	for _, target := range targets {
		t.Run(target.Name, func(t *testing.T) {
			run := newDatabaseRun(t, target)
			// A startup call returns only after its owned process group has stopped.
			t.Cleanup(func() { require.NoError(t, run.provision("down")) })
			require.NoError(t, run.provision("up"), "run make test-setup first")

			conn, err := run.endpoint()
			require.NoError(t, err)

			helper, extra := factory(conn)
			require.Equal(t, adapter, helper.Adapter(), "target must use its own adapter helper")
			Run(t, helper, extra)
		})
	}
}

func (r *databaseRun) provision(action string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	return r.provisionContext(ctx, action)
}

func (r *databaseRun) provisionContext(ctx context.Context, action string, invocationEnv ...string) error {
	if r.processErr != nil {
		return r.processErr
	}

	_, source, _, ok := runtime.Caller(0)
	if !ok {
		return fmt.Errorf("cannot locate Ansible test fixtures")
	}
	dir := filepath.Join(filepath.Dir(source), "../../tests/ansible")
	python := filepath.Join(dir, ".venv/bin/python")
	extra, err := json.Marshal(map[string]string{
		"ansible_connection":         "local",
		"ansible_python_interpreter": python,
	})
	if err != nil {
		return err
	}

	cmd := exec.CommandContext(ctx,
		filepath.Join(dir, ".venv/bin/ansible-playbook"),
		"-i", r.inventory,
		"--extra-vars", string(extra),
		"--tags", action,
		"playbook.yml",
	)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "ANSIBLE_CONFIG="+filepath.Join(dir, "ansible.cfg"))
	cmd.Env = append(cmd.Env, invocationEnv...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr

	err = runProvisionCommand(cmd)
	if errors.Is(err, errProcessGroupLive) {
		r.processErr = err
	}
	return err
}

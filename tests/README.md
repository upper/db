# Adapter testing

Shared Testify contracts and lifecycle live in [`internal/testsuite`](../internal/testsuite).
Each adapter keeps its unit tests, fixture helper and specific regressions in its
own `adapter/<name>` directory. SQLite and QL run the shared contracts without
external services. QL uses an isolated in-memory database; SQLite uses a temporary
file. External tests use the `integration` build tag.

Run from the repository root:

```sh
make test-unit                      # all packages, including embedded adapters
make test-integration               # external databases, all registered versions
make test                           # both groups
TARGET=postgresql-17 make test-integration
TARGET=mysql make test-integration TEST_FLAGS='-v'
```

Integration requires a POSIX control host, Docker and Python with venv support. `make test-setup`
installs the pinned Ansible requirements. Each database uses a random run-specific
container name, credentials and temporary inventory. Docker assigns the host port.
A missing image is downloaded before creation, with retries; a failed download
shows the registry error. Creation is exclusive: a competing same-name object
causes a conflict. The runner
retains the returned immutable ID before starting it, then reads its endpoint before
health checks. Containers have a 2 GiB
memory limit. Normal completion and test failures verify ownership and remove that run's
containers by ID. Startup cancellation stops and joins its process group before
teardown. Integration also runs ownership, exclusive-creation, endpoint and cancellation regressions.
A forcibly terminated process may require manual removal of its own containers.
Do not remove another run's containers.

For a single regression, install the test requirements once, then select its
adapter package and Go subtest path:

```sh
make test-setup
TARGET=postgresql-17 go test -tags integration ./adapter/postgresql \
  -run 'TestIntegration/postgresql-17/Specific/Test_Issue601_ErrorCarrying' -v
```

[`Targets`](../internal/testsuite/targets.go) is the only database-version list.
[`Profiles`](../internal/testsuite/targets.go) records shared-contract exclusions
and distinguishes unsupported features from known coverage gaps. Existing
`SkipTest_` methods remain intentionally disabled.

CI runs the default pgx unit and integration suites. It also checks that all
packages and integration suites compile with the `pq` tag. A separate required
step runs the lib/pq JSONB unit regressions for both adapters:

```sh
go test -tags pq ./adapter/postgresql ./adapter/cockroachdb -run '^TestScanJSONB(WithPQ)?$' -v
```

To run the raw and structured JSONB round trip on a live database, install the
integration test requirements and select the adapter and target:

```sh
make test-setup
TARGET=postgresql-17 go test -tags 'integration pq' ./adapter/postgresql \
  -run 'TestIntegration/postgresql-17/Specific/TestOptionTypeJsonbStruct$' -v
TARGET=cockroachdb-v23 go test -tags 'integration pq' ./adapter/cockroachdb \
  -run 'TestIntegration/cockroachdb-v23/Specific/TestOptionTypeJsonbStruct$' -v
```

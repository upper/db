UPPER_DB_LOG ?= ERROR
GODEBUG ?= x509negativeserial=1
export GODEBUG
TEST_FLAGS ?=
export UPPER_DB_LOG

.PHONY: test test-unit test-integration test-setup bench

test: test-unit test-integration

test-unit:
	go test -race -timeout 30m $(TEST_FLAGS) ./...

test-setup:
	$(MAKE) -C tests/ansible venv

test-integration: test-setup
	go test -race -v -p 1 -tags integration -timeout 30m -run '^TestIntegration$$' $(TEST_FLAGS) ./adapter/...
	go test -race -v -p 1 -tags integration -timeout 10m -run '^TestProvision' $(TEST_FLAGS) ./internal/testsuite

bench:
	go test -v -benchtime=500ms -bench=. ./internal/...

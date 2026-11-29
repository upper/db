# Compatibility entry points; the root Makefile owns test routing.
.PHONY: all test test-all test-unit test-integration venv
all test test-all:
	$(MAKE) -C .. test

test-unit:
	$(MAKE) -C .. test-unit

test-integration:
	$(MAKE) -C .. test-integration

venv:
	$(MAKE) -C ansible venv

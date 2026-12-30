# Makefile for mono-framework
include $(HOME)/.Makefile
# Variables
GO := go
GOLANGCI_LINT := golangci-lint
# Single source of truth for the golangci-lint version; must match the
# `version:` pin in .github/workflows/golangci-lint.yaml so local lint
# results match CI regardless of which install target is used.
#
# Must also be built with a Go release at least as new as the toolchain CI
# uses: golangci-lint parses the standard library from source, so an older
# binary panics with "file requires newer Go version" the moment `stable`
# advances. v2.13.1 was the first release built with go1.27, but it cannot read
# the export data of go1.27.3 ("export data version 5 is greater than maximum
# supported version 4"); v2.15.0 can.
GOLANGCI_LINT_VERSION := v2.15.0
# Pinned golang.org/x/tools version for goimports, so formatting tooling
# upgrades are deliberate rather than silently picked up via @latest.
GOIMPORTS_VERSION := v0.48.0
# Pinned actionlint version, for the same reason: a new release adding a rule
# should break the build on a deliberate bump rather than on an unrelated day.
ACTIONLINT_VERSION := v1.7.12
GOFMT := gofmt
GOIMPORTS := goimports
ACTIONLINT := actionlint
COVERAGE_FILE := coverage.out
COVERAGE_HTML := coverage.html
# Profile with the out-of-scope packages stripped; written by
# scripts/coverage-gate.sh, which owns the exclusion list.
COVERAGE_FILTERED := coverage.filtered.out
# Minimum statement coverage enforced by `test-coverage-check`. Assigned with
# ?= so it can be overridden from the environment or the command line, e.g.
# `make COVERAGE_THRESHOLD=90 test-coverage-check`.
COVERAGE_THRESHOLD ?= 80

# Go build flags
BUILD_FLAGS := -v
TEST_FLAGS := -v -race
BENCH_FLAGS := -benchmem

.PHONY: help test test-short test-all test-coverage test-coverage-ci test-coverage-check test-verbose lint lint-go lint-actions lint-fix fmt vet build clean bench bench-json bench-json-inprocess bench-json-socket install install-tools install-actionlint check mod-tidy mod-download mod-verify pre-commit test-integration docs-dev docs-build

# Default target
.DEFAULT_GOAL := help

# Install development tools for Go
install:
	@echo "Installing development tools..."
	@curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/HEAD/install.sh | sh -s -- -b $$($(GO) env GOPATH)/bin $(GOLANGCI_LINT_VERSION)
	@$(GO) install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)
	@$(GO) install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	@echo "✓ Development tools installed successfully"

# Run unit tests only (excludes test/ directory)
test:
	@echo "Running unit tests (up to 3 attempts)..."
	@pkgs="$$( $(GO) list ./... | grep -v /test )"; \
	for i in 1 2 3; do \
		echo "Attempt $$i/3"; \
		if $(GO) test $(TEST_FLAGS) $$pkgs; then \
			echo "Unit tests passed on attempt $$i"; \
			exit 0; \
		fi; \
	done; \
	echo "Unit tests failed after 3 attempts"; \
	exit 1

# Run short tests (skip timing-sensitive tests)
test-short:
	@echo "Running short unit tests..."
	@$(GO) test $(TEST_FLAGS) -short $(shell $(GO) list ./... | grep -v /test)

# Run tests with verbose output
test-verbose:
	@echo "Running unit tests with verbose output..."
	@$(GO) test -v -race -count=1 $(shell $(GO) list ./... | grep -v /test)

# Run integration tests only (test/ directory). They take about 10 minutes,
# which is the default limit of go test.
test-integration:
	@echo "Running integration tests..."
	@$(GO) test $(TEST_FLAGS) -timeout=20m -tags=integration ./test/...

# Run all tests (unit + integration)
test-all:
	@echo "Running all tests (unit + integration)..."
	@$(GO) test $(TEST_FLAGS) ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	@$(GO) test $(TEST_FLAGS) -coverprofile=$(COVERAGE_FILE) -covermode=atomic ./...
	@$(GO) tool cover -html=$(COVERAGE_FILE) -o $(COVERAGE_HTML)
	@echo "Coverage report generated: $(COVERAGE_HTML)"
	@echo "View it with: open $(COVERAGE_HTML)"

# Produce a coverage profile for CI and for the coverage gate.
#
# Differs from test-coverage in three ways: no -v (the full verbose log of a
# -race run buries everything else in the CI output), no HTML report, and the
# same 3-attempt retry as the `test` target — the unit suite is flaky enough
# under -race that a single-shot run would regularly leave the gate with no
# profile to measure.
test-coverage-ci:
	@echo "Running unit tests with coverage (up to 3 attempts)..."
	@for i in 1 2 3; do \
		echo "Attempt $$i/3"; \
		if $(GO) test -race -covermode=atomic -coverprofile=$(COVERAGE_FILE) ./...; then \
			echo "Coverage profile written to $(COVERAGE_FILE) on attempt $$i"; \
			exit 0; \
		fi; \
	done; \
	echo "Coverage run failed after 3 attempts"; \
	exit 1

# Enforce the coverage floor. The gate script owns the exclusion list.
test-coverage-check: test-coverage-ci
	@./scripts/coverage-gate.sh $(COVERAGE_FILE) $(COVERAGE_THRESHOLD)

# Run all linters
lint: lint-go lint-actions

# Run the Go linter
lint-go:
	@echo "Running golangci-lint..."
	@$(GOLANGCI_LINT) run ./...

# Lint the GitHub Actions workflows.
#
# actionlint checks what a YAML parser cannot: undefined matrix properties,
# expression type errors, unknown action inputs, invalid `if:` conditions. When
# shellcheck is on PATH it also lints every `run:` block, which is where the
# release workflow's benchmark parsing lives — so install shellcheck too if you
# want the full check locally (CI has it).
#
# Missing tooling is an error rather than a skip: a linter that quietly does
# nothing reports success it has not earned.
lint-actions:
	@echo "Running actionlint..."
	@command -v $(ACTIONLINT) >/dev/null 2>&1 || { \
		echo "actionlint not found on PATH. Install it with: make install"; \
		echo "(and ensure \$$(go env GOPATH)/bin is on your PATH)"; \
		exit 1; \
	}
	@$(ACTIONLINT)
	@echo "✓ Workflows passed actionlint"

# Run linter with auto-fix
lint-fix:
	@echo "Running golangci-lint with auto-fix..."
	@$(GOLANGCI_LINT) run --fix ./...

# Format code
fmt:
	@echo "Formatting code..."
	@$(GOFMT) -s -w .
	@$(GOIMPORTS) -w .
	@echo "Code formatted successfully"

# Run go vet
vet:
	@echo "Running go vet..."
	@$(GO) vet ./...

# Build all packages
build:
	@echo "Building packages..."
	@$(GO) build $(BUILD_FLAGS) ./...
	@echo "Build completed successfully"

# Run all benchmarks
bench:
	@$(GO) test $(BENCH_FLAGS) ./bench/
# Run in-process benchmarks only
bench-inprocess:
	@$(GO) test -bench='BenchmarkInProcess' $(BENCH_FLAGS) ./bench/
# Run socket benchmarks only
bench-socket:
	@$(GO) test -bench='BenchmarkSocket' $(BENCH_FLAGS) ./bench/
# Run multi-module benchmarks only
bench-multi-module:
	@$(GO) test -bench='BenchmarkMultiModule' $(BENCH_FLAGS) ./bench/
# Run all benchmarks with JSON output
bench-all-save-json:
	@echo "Running all benchmarks with JSON output..."
	@$(GO) test $(BENCH_FLAGS) -bench='Benchmark' -json ./bench/ | tee /dev/tty | $(GO) run ./bench/cmd/benchparse
	@echo "Benchmark results written to mono_benchmark_result.json"

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	@rm -f $(COVERAGE_FILE) $(COVERAGE_FILTERED) $(COVERAGE_HTML)
	@$(GO) clean -cache -testcache -modcache ./...
	@echo "Clean completed successfully"

# Run all quality checks
check: fmt vet lint test-short
	@echo "✓ All checks passed!"

# Preview the documentation site (docs/official) with live reload; needs Node.js
docs-dev:
	@cd docs/official && npm ci && npm run dev

# Build the documentation site and check its links, as CI does
docs-build:
	@cd docs/official && npm ci && npm run build

# Tidy go.mod and go.sum
mod-tidy:
	@echo "Tidying go modules..."
	@$(GO) mod tidy
	@echo "Modules tidied successfully"

# Download dependencies
mod-download:
	@echo "Downloading dependencies..."
	@$(GO) mod download
	@echo "Dependencies downloaded successfully"

# Verify dependencies
mod-verify:
	@echo "Verifying dependencies..."
	@$(GO) mod verify
	@echo "Dependencies verified successfully"

# Install actionlint only.
#
# CI's lint job uses this rather than hardcoding a version in the workflow, so
# ACTIONLINT_VERSION stays the single source of truth for the pin.
install-actionlint:
	@$(GO) install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)

# Install development tools
install-tools:
	@echo "Installing development tools..."
	@$(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	@$(GO) install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)
	@$(GO) install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	@echo "✓ Development tools installed successfully"

# Run example 1
run-example-1:
	@echo "Running example 1..."
	@cd examples/basic && $(GO) build $(BUILD_FLAGS) -o dist/ ./... 
	@examples/basic/dist/basic & PID=$$!; sleep 3; kill -2 "$$PID"; wait "$$PID" 2>/dev/null || true
# Run example 2
run-example-2:
	@echo "Running example 2..."
	@cd examples/multi-module && $(GO) build $(BUILD_FLAGS) -o dist/ ./... 
	@examples/multi-module/dist/multi-module & PID=$$!; sleep 5; kill -2 "$$PID"; wait "$$PID" 2>/dev/null || true
# Run example 3
run-example-3:
	@echo "Running example 3..."
	@cd examples/analytics && $(GO) build $(BUILD_FLAGS) -o dist/ ./...
	@examples/analytics/dist/analytics & PID=$$!; sleep 5; kill -2 "$$PID"; wait "$$PID" 2>/dev/null || true
# Run example 4
run-example-4:
	@echo "Running example 4..."
	@cd examples/cron-scheduler && $(GO) build $(BUILD_FLAGS) -o dist/ ./...
	@examples/cron-scheduler/dist/cron-scheduler & PID=$$!; sleep 7; kill -2 "$$PID"; wait "$$PID" 2>/dev/null || true

# Pre-commit checks (can be used for pre-commit hook)
pre-commit: fmt vet test-short lint
	@echo "✓ Pre-commit checks passed!"

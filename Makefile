GO ?= go

.PHONY: build run lint test test-i4 tidy docker-build

build:
	$(GO) build -o bin/relay.lightgate.bin ./cmd/lightgate-relay

# Dev run: relay in the mode set by relay.yaml (replay). Source your local env file first (see env.example).
run:
	$(GO) run ./cmd/lightgate-relay run -config relay.yaml

lint:
	$(GO) vet ./...
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run; else echo "golangci-lint not installed — ran go vet only"; fi

# Runs every package test, including the D-19 column-level gold-schema freeze
# guard (internal/store/orion ValidateGoldSchema) AND the D-08 I4
# determinism/conformance harness (internal/relay/i4). The guard test migrates a
# throwaway PG and asserts migrated == SSOT; it runs only when
# RELAY_TEST_DATABASE_URL is set (the I4 / store standup) and skips cleanly
# otherwise. The I4 harness (TestI4_*) stands up N+1 timescaledb containers and
# replays a fixed bronze range; it runs only when RELAY_I4_DOCKER is set (+ docker
# + a bronze fixture) and skips cleanly otherwise, so pure unit runs stay DB-free.
#
# "Skips cleanly" was doing a lot of work in that sentence. A package whose every
# test skipped prints the same "ok" as one that passed, so a DB-free run silently
# omitted the whole gold write path while looking complete. CI now supplies a
# TimescaleDB service, and this target pipes through cmd/testsummary so a local
# run without a database says how many tests it did not run.
#
# -p 1 is required whenever a database is present: the DB-backed packages share
# one database and deadlock on the pg_type index if migrated concurrently.
test:
	set -o pipefail; $(GO) test -p 1 -json ./... | $(GO) run ./cmd/testsummary

# I4 only (D-08): reference-run-twice byte-identical then N-way union equality
# against the frozen oracle. Gated on docker + a bronze fixture; set
# RELAY_I4_BRONZE to the captured replay range, RELAY_I4_DETERMINISM_ONLY=1 to run
# just the determinism + union legs. Skips cleanly when the env/fixture is absent.
test-i4:
	RELAY_I4_DOCKER=1 $(GO) test ./internal/relay/i4/ -run I4 -count=1 -v

tidy:
	$(GO) mod tidy

docker-build:
	rm -rf .docker-build
	mkdir -p .docker-build/relay.lightgate.bin
	cp -a cmd internal migrations go.mod go.sum Dockerfile relay.yaml blend-state-sync.yaml env.example .docker-build/relay.lightgate.bin/
	docker build -f .docker-build/relay.lightgate.bin/Dockerfile -t relay.lightgate.bin:local .docker-build
	rm -rf .docker-build

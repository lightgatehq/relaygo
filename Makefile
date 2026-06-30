GO ?= go

.PHONY: build run lint test tidy docker-build

build:
	$(GO) build -o bin/lightgate-relay ./cmd/lightgate-relay

# Dev run: relay in the mode set by relay.yaml (replay). Source ~/orion/dev.env first.
run:
	$(GO) run ./cmd/lightgate-relay run -config relay.yaml

lint:
	$(GO) vet ./...
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run; else echo "golangci-lint not installed — ran go vet only"; fi

# Runs every package test, including the D-19 column-level gold-schema freeze
# guard (internal/store/orion ValidateGoldSchema). The guard test migrates a
# throwaway PG and asserts migrated == SSOT; it runs only when
# RELAY_TEST_DATABASE_URL is set (the I4 / store standup) and skips cleanly
# otherwise, so pure unit runs stay DB-free. No new CI.
test:
	$(GO) test ./...

tidy:
	$(GO) mod tidy

docker-build:
	rm -rf .docker-build
	mkdir -p .docker-build/lightgate-relay
	cp -a cmd internal migrations go.mod go.sum Dockerfile relay.yaml blend-state-sync.yaml env.example .docker-build/lightgate-relay/
	cp -a ../lightgate-adapters .docker-build/lightgate-adapters
	docker build -f .docker-build/lightgate-relay/Dockerfile -t lightgate-relay:local .docker-build
	rm -rf .docker-build

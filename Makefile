GO ?= go

.PHONY: build run lint test tidy docker-build

build:
	$(GO) build -o bin/lightgate-relay ./cmd/lightgate-relay
	$(GO) build -o bin/lightgate-blend-state-sync ./cmd/lightgate-blend-state-sync

# Dev run: relay in the mode set by relay.yaml (replay). Source ~/orion/dev.env first.
run:
	$(GO) run ./cmd/lightgate-relay run -config relay.yaml

lint:
	$(GO) vet ./...
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run; else echo "golangci-lint not installed — ran go vet only"; fi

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

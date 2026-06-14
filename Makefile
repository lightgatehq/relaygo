GO ?= go

.PHONY: build test tidy docker-build

build:
	$(GO) build -o bin/lightgate-relay ./cmd/lightgate-relay
	$(GO) build -o bin/lightgate-blend-state-sync ./cmd/lightgate-blend-state-sync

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

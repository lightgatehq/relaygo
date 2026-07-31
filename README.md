# Lightgate Relay

Standalone relay and Blend state-sync service.

This repo owns adapter registration, routing, live NATS consumption, replay from raw Postgres tables, Orion writes, cursors, adapter health, quarantine events, and Blend state snapshots. Blend math lives in `github.com/daccred/lidapters`.

## Commands

```sh
make test
make build
make docker-build
```

Run relay locally:

```sh
go run ./cmd/lightgate-relay -config relay.yaml
```

Run Blend state sync locally:

```sh
go run ./cmd/lightgate-blend-state-sync run -config blend-state-sync.yaml
```

Relay pins a semantic release of `github.com/daccred/lidapters`. The root workspace `go.work` selects the sibling checkout during local cross-repository development without committing a relative `replace`.

This repository does not start the full infrastructure stack. Run it independently against existing Postgres and NATS services, or use `docker compose up --build` from `lightgate-runtime`.

## Reserve index metadata contract

Position legs written to Blend activity rows carry `metadata.reserve_index` under an explicit nullable contract. For newly folded rows:

- a Blend pool position leg whose `(pool, asset)` matches a folded reserve guarantees `metadata.reserve_index`;
- zero is a valid matched index and is never used as an unknown sentinel;
- backstop and other unmatched legs omit the key rather than inventing zero;
- historical rows do not gain the field until replayed.

If consumer behavior requires the field on historical rows, that is a separately bounded replay task, not part of this contract.

See [relay_control_flow.md](relay_control_flow.md) for the relay and adapter execution flow.

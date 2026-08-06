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

## V1 bounded activity recovery (#99)

`recover-activities` consumes an immutable decoder manifest for one exact
inclusive Bronze or CDP range. The manifest must name the decoder source and
code SHA, enumerate the admitted exact activity families, and contain complete
`blend_activities` rows. The command rejects rows outside the range, duplicate
identities, unknown families, live cursor names, and immutable-identity content
conflicts. Migration `025_activity_recovery_runs.sql` provides the dedicated
run/rollback metadata.

Always dry-run first:

```sh
GOWORK=off go run ./cmd/recover-activities \
  --gold-dsn "$LIGHTGATE_GOLD_DSN" \
  --manifest evidence/activity-recovery-candidates.json \
  --output evidence/activity-recovery-dry-run.json \
  --cursor activity_recovery_v1_06 \
  --dry-run
```

Apply uses the same command without `--dry-run`. It writes only
`blend_activities`, `activity_recovery_runs`, `activity_recovery_rows`, and the
dedicated cursor. It never invokes the normal gold writer. The report records
every full activity identity, content hash, pre-existing row, and newly inserted
row. A rerun is idempotent. Rollback is content-gated and deletes only rows
recorded as newly inserted:

```sh
GOWORK=off go run ./cmd/recover-activities \
  --gold-dsn "$LIGHTGATE_GOLD_DSN" \
  --cursor activity_recovery_v1_06 \
  --rollback <run-id>
```

Stop on a manifest/range/family error, duplicate identity, existing-row
conflict, lock refusal, or rollback content drift. Keep the `Closes #99`
disposition gated on the production apply and Orion serving evidence.

## V1 full-tuple position census (#64)

`reconcile-positions` compares immutable on-chain and candidate-gold JSON
exports at one common positive ledger. Each leg identity is exactly
`(address, contract, asset, position_type)`; every row also carries exact amount,
active status, and the common boundary. Both inputs require immutable
provenance. Output is identity-sorted JSON with `matched`,
`missing_from_gold`, `stale_in_gold`, `amount_mismatch`, and `unresolved`.

```sh
GOWORK=off go run ./cmd/reconcile-positions \
  --on-chain evidence/on-chain-legs-L.json \
  --gold evidence/candidate-gold-legs-L.json \
  --output evidence/position-census-L.json \
  --fail-on-residual=true
```

Exit `0` means every active leg matched and `unresolved=0`; exit `2` means the
report was written but contains a residual. The command is read-only and emits
no SQL. The historical 320/316 cohort is investigation-only and must not be
used as either input or as an insertion manifest. Keep `Closes #64` gated on a
fresh production-scale zero census at the approved boundary.

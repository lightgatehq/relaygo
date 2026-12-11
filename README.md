# relaygo

The Lightgate relay: a standalone relay and Blend state-sync service.

```sh
git clone https://github.com/lightgatehq/relaygo.git
```

This repo owns adapter registration, routing, live NATS consumption, replay from raw Postgres tables, Orion writes, cursors, adapter health, quarantine events, and Blend state snapshots. Blend math lives in `github.com/lightgatehq/lidapters`.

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

Relay pins a semantic release of `github.com/lightgatehq/lidapters`. The root workspace `go.work` selects the sibling checkout during local cross-repository development without committing a relative `replace`.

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

`recover-activities` first generates, then consumes, an immutable decoder
manifest for one exact inclusive Bronze or CDP range. Generation uses the
relay's existing ordered source → raw-meta decoder → fold → transform path.
Activity-manifest mode bypasses protocol/discovery/adapter-health/freshness,
snapshot/config/quarantine, checkpoint, and cursor persistence; it emits only
canonical activity candidates. Bronze gaps and CDP missing objects or sequence
mismatches fail the run.

Copy `examples/relay.activity-recovery.example.yaml`, pin `[L_floor,L_end]`, the deployed
network/registry, and a dedicated `activity_recovery_*` lock/cursor. A range
starting above ledger 1 requires an existing complete fold checkpoint at
exactly `L_floor-1` under a separately named validated live fold cursor. The
generator refuses the recovery cursor as a seed source, an absent/earlier
checkpoint, silent range widening, or empty prior state.

Generate the candidate manifest:

```sh
export RELAY_SHA="$(git rev-parse HEAD)"
GOWORK=off go run ./cmd/recover-activities \
  --generate-config relay.activity-recovery.yaml \
  --seed-checkpoint $((L_floor - 1)) \
  --seed-cursor relay_blend_mainnet \
  --run-id v1-06-mainnet-YYYYMMDD \
  --code-sha "$RELAY_SHA" \
  --families supply,supply_collateral,withdraw_collateral,claim,new_auction,fill_auction,delete_auction,set_status,set_reserve,queue_set_reserve,cancel_set_reserve,update_pool,set_admin,gulp,gulp_emissions,reserve_emission_update,defaulted_debt \
  --output evidence/activity-recovery-candidates.json
sha256sum evidence/activity-recovery-candidates.json
```

For a range beginning at ledger 1, omit both seed flags. For CDP, use the same
command with a config derived from `examples/relay.cdp.example.yaml`; CDP mode opens no
Bronze handle. The manifest records source, exact bounds, code SHA, fold-config
fingerprint, exact seed cursor/checkpoint, deterministically sorted identities,
and exact per-family counts. Duplicate identities, unknown families,
quarantined events, and incomplete coverage are fatal.

Migration `025_activity_recovery_runs.sql` provides dedicated run/rollback
metadata. Apply rejects rows outside the range, duplicate identities, unknown
families, live cursor names, and immutable-identity content conflicts.

Always dry-run first:

```sh
GOWORK=off go run ./cmd/recover-activities \
  --gold-dsn "$LIGHTGATE_GOLD_DSN" \
  --manifest evidence/activity-recovery-candidates.json \
  --output evidence/activity-recovery-dry-run.json \
  --cursor activity_recovery_v1_06 \
  --dry-run
```

Apply uses the same command without `--dry-run` and with the generated manifest.
Before any mutation it preflights every manifest identity. Writes then commit in
durable bounded batches; rerunning the identical command resumes at the recorded
`next_index`. `--batch-size` is fixed per run, `--max-batches` pauses an
invocation at a batch boundary, and `--max-inserted` stops exactly at the
cumulative insertion threshold. Raise a threshold and rerun to continue. Apply
writes only
`blend_activities`, `activity_recovery_runs`, `activity_recovery_rows`, and the
dedicated cursor. It never invokes the normal gold writer. The report records
every full activity identity, content hash, pre-existing row, and newly inserted
row. A completed rerun is idempotent. Rollback locks both recovery metadata and
target activity rows, content-gates each deletion, and requires exactly one
deleted row per recorded insertion. The same transaction marks the run
`rolled_back`, timestamps it, and preserves its manifest/progress/row audit;
that terminal run ID can never resume:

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
Rows with a missing, non-positive, or mismatched per-row boundary are rejected
as `unresolved`; the tool never overwrites them with the input boundary.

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

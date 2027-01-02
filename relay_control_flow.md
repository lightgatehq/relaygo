# Lightgate Relay Control Flow (and Blend Adapter Registration)

This document is a *code-reading guide* for `lightgate-relay`. It traces **execution order**, **file-to-file control flow**, and **failure modes**, and then drills into **how the Blend adapter is registered and invoked**.

Primary references in this repo:

- `lightgate-relay/cmd/lightgate-relay/main.go`
- `lightgate-relay/internal/relay/*`
- `internal/lidapters/*`

---

## 1) What is “lightgate-relay”?

At a high level, the relay is middleware that:

1. **Collects a ledger’s raw contract events** (either by *replay* from Postgres, or *live* via JetStream “ledger closed” notifications + Postgres reads),
2. **Routes raw contract events to one or more protocol adapters** (currently: Blend),
3. **Runs adapter transforms** to produce normalized protocol output (activities, positions, etc.),
4. **Persists adapter output** into “Orion” tables in Postgres (plus quarantine + adapter health + cursor).

The relay’s per-ledger behavior is designed to be:

- **Atomic per ledger**: adapter outputs + cursor update are written in a single DB transaction (see `lightgate-relay/internal/store/orion/store.go`).
- **Replayable / idempotent**: writes use `ON CONFLICT ... DO UPDATE` to allow safe replays.

---

## 1.1) Upstream pipeline context (Ingester + Outbox)

Even though this document focuses on the relay, the relay’s inputs (especially in live mode) depend on correctness guarantees upstream.

### Contract-event completeness is enforced at outbox time

File: `lightgate-relay/internal/outbox/events.go`

When the ingester persists a ledger, it builds outbox envelopes from the in-memory `models.LedgerEnvelope` via `outbox.BuildRawEnvelopes(...)`. For `contract_event` envelopes, it now **fails fast** unless each raw contract event has:

- `tx_hash` (`RawContractEvent.TransactionHash`)
- `contract_id` (`RawContractEvent.ContractID`)
- `topic` (`RawContractEvent.Topic`)

If any of these are missing/blank, `BuildRawEnvelopes` returns an error instead of emitting an incomplete envelope. This is intentionally strict because relay routing/decoding assumes these fields exist.

### Deterministic message IDs are part of the contract

File: `lightgate-relay/internal/outbox/events.go`

Outbox `message_id` values are computed by hashing stable parts (subject + ledger/tx/event identifiers). This enables:

- deterministic retries in the publish path, and
- more stable debugging of event streams.

### Fixture ingestion now exercises the “ingestion topic JSON” decode path

File: `lightgate-ingest/internal/source/source_fixture/source.go`

The fixture source emits contract events shaped to resemble ingestion output:

- `Topic` is a Soroban-style JSON blob containing `topics` / `topics_xdr` / `data` / `data_xdr`
- `Raw` contains a Blend-like JSON payload for the “fixture payload” decode path

This gives you end-to-end coverage that the relay/router/adapter can consume the ingestion-shaped topic JSON format, not only synthetic fixtures.

---

## 2) Entry points and “first files to read”

### Binary entry point

- **Relay binary**: `lightgate-relay/cmd/lightgate-relay/main.go`
  - Dispatches to:
    - `runRelay(...)` (default, and also `run` subcommand)
    - `runMigrate(...)` (`migrate` subcommand)

### Relay runtime core

- `lightgate-relay/internal/relay/service.go` — the main loop(s)
  - `Service.Run(ctx)` dispatches into:
    - `runReplay(ctx)` when `cfg.Mode == "replay"`
    - `runLive(ctx)` when `cfg.Mode == "live"`
  - `processBundle(ctx, bundle)` is the per-ledger pipeline shared by replay/live.

### Routing and adapter registration

- `lightgate-relay/internal/relay/registry.go` — constructs the in-process registry of enabled adapters
- `lightgate-relay/internal/relay/router.go` — routes raw contract events to an adapter (or quarantine)

### Data sources and persistence

- `lightgate-relay/internal/db/raw_relay.go` — assembles a `RawLedgerBundle` from raw tables
- `lightgate-relay/internal/store/orion/store.go` — persists normalized output + cursor updates

### Blend-specific pieces

- `lightgate-relay/internal/relay/state/*` — optional Blend state snapshot reader (`db|fixture_db|none`, default is `db`)
- `internal/lidapters/*` — Blend adapter transform, decoding, V2 math, quarantines

---

## 3) Control-flow map (file-to-file)

This is the “happy path” call chain for the relay. Think of it as the execution order you follow while code reading.

### 3.1 Startup and wiring

1. `lightgate-relay/cmd/lightgate-relay/main.go:main()`
2. `runRelay(args)`
3. `lightgate-relay/internal/config/relay.go:LoadRelay(configPath)`
   - Reads YAML from disk, expands environment variables, applies defaults, validates required fields.
4. `lightgate-relay/internal/db/repository.go:db.New(ctx, cfg.Storage.Postgres)`
   - Opens a pgxpool, pings Postgres.
5. `lightgate-relay/internal/relay/registry.go:relay.NewRegistry(cfg.Registry, repo.Pool())`
   - Builds the adapter registry (Blend registration happens here).
6. `lightgate-relay/internal/relay/router.go:relay.NewRouter(registry)`
7. `lightgate-relay/internal/store/orion/store.go:orion.New(repo.Pool())`
8. Observability servers:
   - `lightgate-relay/internal/observability/relay_metrics.go:NewRelayMetrics(promReg)`
   - `lightgate-relay/internal/observability/server.go:StartMetricsServer(...)`
   - `lightgate-relay/internal/observability/server.go:StartHealthServer(...)`
9. Construct `relay.Service{...}` and call:
   - `lightgate-relay/internal/relay/service.go:(*Service).Run(ctx)`

### 3.2 Replay mode control flow

File: `lightgate-relay/internal/relay/service.go`

1. `Service.Run(ctx)` → `runReplay(ctx)`
2. `runReplay(ctx)` chooses `(startLedger, endLedger)`:
   - Prefer config values (`cfg.Replay.StartLedger`, `cfg.Replay.EndLedger`) when > 0
   - Otherwise:
     - Read “cursor start” via `cursorStart(ctx)` (queries `cursors` table by `cfg.Cursor.Name`)
     - Read “latest raw ledger” via `Repo.LatestRawLedger(ctx)` (queries `raw_ledgers`)
3. Replay loop:
   - Calls `Repo.ListRawLedgerBundles(ctx, current, endLedger, batchSize)`
   - Iterates returned bundles and calls `processBundle(ctx, bundle)` for each

### 3.3 Live mode control flow

File: `lightgate-relay/internal/relay/service.go`

1. `Service.Run(ctx)` → `runLive(ctx)`
2. `runLive(ctx)`:
   - Creates a NATS/JetStream subscriber (`watermill-nats`)
   - Subscribes to `lightgate-relay/internal/outbox/events.go:outbox.SubjectLedgerClosed`
3. Message loop:
   - `json.Unmarshal(msg.Payload, &outbox.Envelope)` → extracts `env.LedgerSeq`
   - Reads the full ledger bundle from Postgres:
     - `Repo.GetRawLedgerBundle(ctx, env.LedgerSeq)` → (delegates to `ListRawLedgerBundles`)
   - Calls `processBundle(ctx, bundle)`
   - If success: `msg.Ack()`
   - If failure: `msg.Nack()` (and the message is expected to be redelivered by the broker)

---

## 4) The per-ledger pipeline: `processBundle`

File: `lightgate-relay/internal/relay/service.go`

`processBundle(ctx, bundle)` is the core “one ledger in → normalized writes out” function.

### Step A: Route raw contract events

- Calls `routed := s.Router.RouteRawContractEvents(bundle)`
  - Output:
    - `routed.ByAdapter`: `map[adapterID][]RawEventEnvelope`
    - `routed.Quarantine`: quarantine events created by the router (unregistered contracts, etc.)

### Step B: For each adapter group → optionally read state → transform

For each `(adapterID, events)` in `routed.ByAdapter`:

1. Look up registration: `reg, ok := s.Registry.Get(adapterID)`
   - If not found: skip (currently shouldn’t happen for router-produced IDs).
2. Optional ledger state snapshot:
   - If `reg.BlendState != nil`, call `reg.BlendState.ReadLedgerState(ctx, bundle.LedgerSeq)`
   - The returned `*contracts.LedgerState` is passed into the adapter.
3. Run adapter transform:
   - `output, err := reg.Adapter.Transform(contracts.TransformInput{...})`
4. Collect quarantines for metrics (does *not* fail the ledger).
5. Append an `orion.AdapterLedgerWrite` containing:
   - `AdapterID`, `Protocol`, `Version`, `ContractsTracked`, protocol write-config (display name/indexing/status/position types), and `TransformOutput`

### Step C: Persist everything in one DB transaction

Calls:

- `s.Store.PersistLedger(ctx, cursorName, cursorKind, ledgerSeq, closeTime, writes, routed.Quarantine)`

This single call writes:

- Orion protocol/domain tables (`protocols`, `contracts`, `assets`, `reserves`, `blend_activities`, `positions`, `blend_position_snapshots`, `position_summaries`)
- Quarantine table (`adapter_quarantine_events`) for both:
  - adapter-generated quarantine events, and
  - router-generated quarantine events
- Adapter health updates (`adapter_health`) for adapters that successfully wrote output
- Cursor update (`cursors`) for the configured cursor name

### Step D: Update in-memory metrics and health

After a successful DB commit, the relay updates:

- Prometheus metrics (`RelayMetrics`)
- In-memory health state returned by `/healthz`

These updates happen after persistence, so “health says ledger X” corresponds to “cursor ledger X was committed”.

---

## 5) Routing details: `internal/relay/router.go`

### 5.1 What the router receives

The router works on a `*db.RawLedgerBundle` from `lightgate-relay/internal/db/raw_relay.go`, specifically:

- `bundle.ContractEvents` (raw contract events) are the primary input for adapter routing.

### 5.2 Envelope normalization

For each raw contract event row, the router constructs a `contracts.RawEventEnvelope` with:

- `SchemaVersion`: `outbox.SchemaVersion` (`"v1"`)
- `Subject`: `outbox.SubjectContractEvent`
- Ledger/tx/event identifiers
- `Topic` and `RawEvent` payloads from raw tables
- Metadata including `source_name`

This envelope is what adapters consume.

### 5.3 `resolveAdapter` rules (current behavior)

Routing is determined by `resolveAdapter(evt)`:

1. **Schema guard**:
   - If `evt.SchemaVersion != outbox.SchemaVersion`, router returns `nil` (event won’t be routed).
2. **Explicit or discovered contract match**:
   - For each `reg := range registry.All()`:
     - if `evt.ContractID` exists in the registration's static seed ids, route to that registration.
     - for Blend, the registration also refreshes discovered ids from `discovered_contracts` (renamed from `discovered_contracts` in migration 008); those discovered ids are treated as authoritative matches too.
There is no third rule. Registry identity is the only thing that routes an
event; an unrecognised contract is quarantined, never attributed.

If no registration matches, the router **quarantines** the event with:

- `Reason: "unregistered_contract"`
- `AdapterID: "relay-router"`

Important: router quarantine is treated as *data-quality output*, not a hard error.

### 5.4 Review notes / pitfalls

- **Never keyword-match the topic envelope.**
  - `Topic` is the whole event serialized as JSON and embeds base64 `topics_xdr`
    and `data_xdr`. A substring search over it finds keywords inside base64 by
    chance — this is what routed two unrelated events into `blend_activities`
    (relay.lightgate.xyz#140). Read the decoded `topics` symbols instead.
- **A heuristic must never produce a serving row.**
  - `plausibleBlendCandidate` matches decoded event symbols against Blend's
    on-chain vocabulary and can only send an event to quarantine.
- **Blend routing is authoritative through seeds + discovered ids.**
  - `ContractTypes`, `V2WasmHashes`, and `FactoryContract` are still stored in registration, but the production path is static seed ids plus `discovered_contracts`. A live-but-unregistered pool is quarantined as `unregistered_blend_candidate` and ratified through discovery, not guessed at.

---

## 6) Registry details: `internal/relay/registry.go`

The registry is where the relay decides “which adapters exist” and “what they care about”.

### 6.1 Registry construction

`relay.NewRegistry(cfg, pool)` builds:

- `byAdapterID map[string]*AdapterRegistration`
- `all []*AdapterRegistration` (iteration order = registration order)

Currently, the only built-in adapter is Blend, under `cfg.Blend`.

### 6.2 Blend registration (high level)

If `cfg.Blend.Enabled`:

1. Convert YAML lists to trimmed sets:
   - `cfg.Blend.V2WasmHashes []string` → `map[string]struct{}`
   - `cfg.Blend.ContractIDs []string` → `map[string]struct{}`
2. Construct the Blend adapter instance:
   - `lidapters.New(lidapters.Config{...})`
3. Select the Blend state reader (see §7):
   - `state_source: db` → `state.NewBlendSnapshotStateReader(pool, ttl)` (production snapshot hydration)
   - `state_source: fixture_db` → `state.NewBlendFixtureStateReader(pool, ttl)`
   - `state_source: none` → `state.NoopBlendStateReader{}`
4. Build a DB-backed Blend contract resolver that refreshes discovered ids from `discovered_contracts`.
5. Build an `AdapterRegistration` and `r.add(reg)`

### 6.3 What is stored in `AdapterRegistration`

The registration contains:

- Identity:
  - `ProtocolID` (e.g. `"blend"`)
  - `AdapterID` (e.g. `"blend"`)
- Protocol write-config (passed through to Orion writes):
  - display name, indexing mode, activity feed flag, protocol status, supported position types
- Routing hints:
  - `ContractIDs` (static seed set used by router)
  - `ContractResolver` (refreshes discovered Blend contract ids from Postgres)
  - `ContractTypes` (not currently used by router)
  - `FactoryContract` placeholder (future)
- Adapter runtime:
  - `Adapter` (implements `ProtocolAdapter`)
  - `BlendState` (ledger state snapshot reader)
- Adapter config hints:
  - `V2WasmHashes` (used by adapter math when state snapshots are present)

Registry also provides a convenience counter:

- `AdapterRegistration.ContractsTracked()` returns the unique count of tracked contracts (used to populate `adapter_health.contracts_tracked` on both success and failure paths).

---

## 7) Blend state snapshots: `internal/relay/state/*`

The relay can optionally supply a ledger-pinned state snapshot to the Blend adapter.

This is **not** the raw event stream; it is supplemental state for exactly ledger N.

### 7.1 Interface

File: `lightgate-relay/internal/relay/state/blend_reader.go`

```go
type BlendStateReader interface {
  ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contracts.LedgerState, error)
}
```

### 7.2 Snapshot DB reader (`state_source: db`)

File: `lightgate-relay/internal/relay/state/blend_reader.go`

- Reads from table `relay_blend_state_snapshots`
- Query requires an exact snapshot for the event ledger:
  - `WHERE ledger_seq = $1`
- Caches results in memory by `ledgerSeq` with a TTL (same cache behavior as fixtures).

**Retired.** This described the cross-binary state-sync path, where a separate `lightgate-blend-state-sync` binary wrote `relay_blend_state_snapshots` and `relay_blend_contract_data_entries` for the relay to read back. State folding moved in-process and took both the writer and the reader with it. The tables were dropped from serving gold in August 2026 and from the migration set in 027; nothing populates or reads them. Retained here only so the older description is not mistaken for current behaviour.

For the mainnet-first live suite, this is a hard dependency: if a routed Blend event ledger has no exact snapshot row, the relay fails that ledger instead of silently reusing an older snapshot.

Schema note:

- Snapshot and internal state-sync tables are created by the relay migrations under `lightgate-relay/migrations`.

### 7.3 Fixture DB reader (`state_source: fixture_db`)

File: `lightgate-relay/internal/relay/state/blend_reader.go`

- Reads from table `relay_blend_state_fixtures`
- Query requires an exact fixture for the ledger:
  - `WHERE ledger_seq = $1`
- Caches results in memory by `ledgerSeq` with a TTL.

**Failure mode:** if the query returns “no rows” (no fixtures exist), it returns an error. In the relay, this is treated as a *hard adapter failure* (see §10).

### 7.4 No-op reader (`state_source: none`)

File: `lightgate-relay/internal/relay/state/noop.go`

- Always returns `(nil, nil)`
- This effectively disables state-driven math paths in the Blend adapter.

---

## 8) Blend adapter control flow: `internal/lidapters/*`

The Blend adapter lives in `internal/lidapters` and is imported by the relay registry.

### 8.1 Adapter entry points

- Constructor: `internal/lidapters/adapter.go:New(cfg)`
- Transform: `internal/lidapters/adapter.go:(*Adapter).Transform(input)`

### 8.2 Transform pipeline (high level)

File: `internal/lidapters/adapter.go`

`Transform(input)`:

1. Initializes an empty `TransformOutput` with pre-sized slices.
2. For each `RawEventEnvelope` in `input.Events`:
   - `decoded := decodeEvent(evt)` (`internal/lidapters/decode.go`)
   - If `decoded.isBlend` is false: skip
   - If it “looks like Blend” but cannot be classified:
     - Emit a `QuarantineEvent` (unknown shape) and continue
   - Else:
     - Emit an `Activity` with stable, deterministic ID
3. If `input.State != nil`:
   - Calls `a.computeState(input, out)` (`internal/lidapters/math.go`)
   - This enriches output with:
     - `Contracts`, `Reserves`, `Positions`, `Summaries`
   - If `input.State == nil`, this is a no-op.

Note: the normalized output schema has evolved:

- `Activity` now supports optional fields like `asset_symbol`, `share_type`, and `counterparty` (see `internal/lidapters/contracts/types.go`).
- `Position` includes typed `Q4WEntries` for backstop queue entries (also in `types.go`).

### 8.3 Event decoding (`decodeEvent`)

File: `internal/lidapters/decode.go`

Decoding is layered, with progressive enrichment:

1. Sets `isBlend` via `looksBlend(evt)` (substring heuristics on `ContractID + Topic`)
2. Tries multiple decoding sources:
   - Fixture-style JSON embedded in `evt.RawEvent`
   - Ingest-style JSON in `evt.Topic` (topic-as-JSON)
   - Soroban XDR `ContractEvent` in `evt.RawEvent` (source of truth)
3. If classification fails:
   - `reason = "unknown_blend_event_shape"`
4. Fills missing “direction” based on activity type.
5. Back-fills address/asset IDs by regex extraction from the topic string when needed.

**Important:** decoding failures do not throw errors; unknown shapes become quarantine output.

### 8.4 State math (`computeState`)

File: `internal/lidapters/math.go`

`computeState` only runs when `input.State != nil`.

Key steps:

1. Normalize pools:
   - `resolvePool(poolState)` decides whether the pool’s `WasmHash` is supported.
   - Unsupported hashes:
     - do **not** error
     - emit a quarantine event (`Reason: "unknown_wasm_hash"`)
2. Normalize reserves:
   - `normalizeReserve(...)` parses decimals and computes rates/apy/utilization.
   - **This can error** if raw numeric strings cannot be parsed or if scalar is zero.
3. Derive user positions and summaries:
   - Emits `Positions` and `PositionSummaries`
   - When oracle prices are missing, it emits positions with metadata flagging `price_unavailable` and keeps summaries partial.
4. Backstop math:
   - Uses state snapshot fields to compute additional positions/activities metadata for backstop participants.

Metadata conventions you’ll see in output:

- Canonical oracle price key: `oracle_price_usd` (legacy `oracle_price` is still present for compatibility).
- Backstop metadata keys include `blnd_component`, `usdc_component`, and `q4w_unlock_at`.

---

## 9) Persistence control flow: `internal/store/orion/store.go`

`Store.PersistLedger(...)` is the “write everything for this ledger” unit.

### 9.1 Transaction boundaries

`PersistLedger`:

1. Begins a pgx transaction.
2. For each adapter write:
   - Upserts protocol metadata (`protocols`) using write-config (display name, indexing mode, activity feed, supported position types, status)
   - Upserts contracts (`contracts`)
   - Upserts assets + reserves (`assets`, `reserves`) using canonical price + tags + reserve config metadata when present
   - Inserts activities (`blend_activities`) with nullable optional fields (asset symbol, share type, counterparty)
   - Upserts positions (`positions`)
   - Inserts position snapshots (`blend_position_snapshots`)
   - Upserts summaries (`position_summaries`)
   - Inserts quarantines (`adapter_quarantine_events`)
   - Upserts adapter health as `healthy` (`adapter_health`), including `contracts_tracked`
3. Inserts router-level quarantines.
4. Upserts the relay cursor row (`cursors`) for the configured cursor name.
5. Commits the transaction.

If any DB statement fails, the transaction is rolled back and `PersistLedger` returns an error.

If an adapter fails before persistence (state read or transform), the relay calls `Store.MarkAdapterFailure(...)`, which records `adapter_health.status = degraded` and persists the same `contracts_tracked` count for accuracy in operational dashboards.

### 9.1.1 Typed position metadata (`q4w_entries`)

Positions and snapshots persist metadata as JSON. For backstop queue entries, the relay now prefers a **typed** representation:

- Adapter emits typed `Position.Q4WEntries` (`internal/lidapters/contracts/types.go`)
- Store writes a JSON array under metadata key `q4w_entries` (via `mapJSONAny`) in:
  - `positions.metadata`
  - `blend_position_snapshots.metadata`

This avoids double-encoding queue entries as a stringified JSON blob.

### 9.2 Idempotency strategy

Most writes are `INSERT ... ON CONFLICT ... DO UPDATE`.

This is what enables:

- running multiple relay instances over the same ledger range, and
- replaying the same range multiple times,

without producing duplicates.

### 9.3 Cursor semantics

The relay cursor is persisted in `cursors`:

- Keyed by `cfg.Cursor.Name`
- Always updated after the ledger’s outputs are written

This is why replay mode can resume deterministically:

- If ledger *N* fails during processing, the cursor remains at *N-1*
- A subsequent replay run (with `start_ledger <= 0`) starts from `cursor + 1`

---

## 10) Errors and points of failure (by stage)

This section is written to support manual review: it tells you *where* an error originates, *how it propagates*, and whether it is treated as **fatal** (stops replay / causes NACK loops) or as **data output** (quarantine).

### 10.1 Startup failures (fatal)

Origin → behavior:

- `LoadRelay` cannot read config file → `os.Exit(1)` in `runRelay`
- YAML cannot be parsed / env expansion produces invalid YAML → `os.Exit(1)`
- Missing `storage.postgres.connection_string` → `os.Exit(1)`
- `mode` not `replay` or `live` → `os.Exit(1)`
- Postgres DSN invalid / pool creation fails / ping fails → `os.Exit(1)`
- Registry creation fails:
  - Blend adapter constructor returns error (missing required fields) → `os.Exit(1)`
  - Unsupported `state_source` → `os.Exit(1)`

Related upstream (ingester/outbox) failures that can prevent relay progress:

- Outbox envelope build fails due to missing `tx_hash` / `contract_id` / `topic` on a raw contract event → ingester fails ledger persistence and no “ledger closed” message should be emitted for that ledger.

### 10.2 Replay mode failures

Replay is “fail-fast”: most errors abort the run immediately by returning an error from `Service.Run`.

Common sources:

- Cursor query errors (`cursorStart`) → abort replay
- Raw bundle query errors (`ListRawLedgerBundles`) → abort replay
- Adapter state read errors (`BlendState.ReadLedgerState`) → abort replay (and marks adapter degraded)
- Adapter transform errors (`Adapter.Transform`) → abort replay (and marks adapter degraded)
- Persistence errors (`Store.PersistLedger`) → abort replay

### 10.3 Live mode failures

Live mode is “message-driven”: errors are handled per message and the relay continues its loop, but the broker may redeliver the message.

Per-message error handling in `runLive`:

- Cannot decode message envelope (`json.Unmarshal`) → `msg.Nack()` and continue
- Cannot load bundle from Postgres (`Repo.GetRawLedgerBundle`) → `msg.Nack()` and continue
- `processBundle` fails (state read / transform / persistence) → `msg.Nack()` and continue

**Operational consequence:** a persistent failure for a given ledger can cause a *redelivery loop* for that ledger’s “ledger closed” message until the underlying issue is fixed.

### 10.4 Quarantine vs. hard failure (intent boundaries)

The code draws a sharp line between:

- **Quarantine**: “We saw something unexpected, but we can still safely move the cursor forward.”
  - Examples:
    - router sees an unregistered contract (`Reason: "unregistered_contract"`)
    - Blend decoder sees an unknown event shape (`Reason: "unknown_blend_event_shape"`)
    - Blend state math sees an unknown wasm hash (`Reason: "unknown_wasm_hash"`)
- **Hard failure**: “We cannot safely continue; stop (replay) / NACK (live).”
  - Examples:
    - missing Blend snapshot state when `state_source: db`
    - missing or invalid Blend state fixtures when `state_source: fixture_db`
    - numeric parsing failures in state math (`mustParseDecimal`)
    - DB schema / enum / constraint failures during persistence

When reviewing changes, it’s useful to ask for each new “unknown case”:

- Should it be quarantined (safe to continue)?
- Or should it fail fast (to avoid silent corruption)?

### 10.5 Subtle failure points worth code review attention

- **State fixture availability**
  - Default relay config uses `state_source: db` (see `internal/config/relay.go` defaults).
  - If `relay_blend_state_snapshots` has no exact row for the routed Blend event ledger, the state reader returns an error and the relay fails the ledger.
  - Demo/local flows can use `state_source: fixture_db` and seed `relay_blend_state_fixtures` instead.
  - If `relay_blend_state_fixtures` has no rows, the state reader returns an error and the relay fails any ledger it tries to process.
- **Cursor kind casting**
  - `upsertCursor` casts `cursorKind` via `$2::cursor_kind`.
  - If `cfg.Cursor.Kind` is not one of the DB enum values, persistence fails at runtime.
- **Non-deterministic map iteration order**
  - `processBundle` iterates `for adapterID, events := range routed.ByAdapter`.
  - With multiple adapters that write overlapping rows, write order could matter. Today the registry only builds Blend, so this is low risk, but it becomes important once additional adapters are registered.
- **Heuristic routing**
  - If contract IDs are not configured, Blend routing relies on substring heuristics on `Topic`/`ContractID`.
  - Changes in ingest topic formatting can change routing outcomes without any compiler signal.

---

## 11) Focus: How the Blend adapter “registers” with the relay

Blend does not “self-register” at runtime. Registration is relay-owned and centralized in the registry constructor.

### 11.1 The configuration surface

File: `lightgate-relay/internal/config/relay.go`

The Blend registry section is:

```yaml
registry:
  blend:
    enabled: true
    adapter_id: blend
    protocol_id: blend
    state_source: db           # or "fixture_db" or "none"
    state_cache_ttl: 60s
    contract_ids: [...]
```

Contract builds are not configured here. They are approved only in the
checked-in allow-list `internal/contractversions/allowlist.yaml`; the retired
keys `allow_unknown_v2`, `v2_wasm_hashes`, `aquarius.pool_wasm_hashes`,
`aquarius.allow_unknown_wasm` and `soroswap.pair_wasm_hashes` are startup
errors.

#### Contract-version enforcement

Every contract a protocol folds is bound to a role (pool, oracle, feed,
backstop, comet, factory, router, share token, asset, vault) and the
allow-list approves builds per role. A Stellar Asset Contract is approved
only per named token (`stellar_asset: true` with `contract:`).

- **Verified builds.** Each ledger, before the adapter decodes anything, the
  projector checks every instance write (its build must be approved for the
  contract's role) and every other write (its contract must have a verified
  build: an instance write in the same ledger, or one carried from earlier).
  Verified builds ride the fold state, fold checkpoints and chunk seeds, and
  are persisted per ledger in `relay_contract_builds`. A write to a contract
  with no verified build refuses as `missing_version`.
- **Builds tied to the cursor write.** Every write of the main cursor also
  writes the builds marker `<cursor>:contract_builds`, in the same
  transaction: at the cursor's ledger, with `bound_generation` set to the
  cursor row's `xmin` (migration 035). A restart (or a checkpoint restore)
  loads the builds in force at its resume point (`relay_contract_builds` as
  of that ledger) and trusts them only if the marker is bound to the cursor
  as it stands: the same ledger and the same `xmin`. Any later write of the
  cursor row by any image (one before enforcement included, even one that
  folds forward to exactly the marker's ledger) gives the row a new `xmin`;
  a pg_dump/pg_restore rewrites every row. Both read as a gap. `VACUUM
  FULL`, `CLUSTER`, freezing, a physical replica and a CNPG failover keep
  the `xmin`, so they do not. A marker written by an earlier enforcing image
  has no `bound_generation` and reads as a gap once (the first start reads
  the builds again). Otherwise (gold advanced by a relay without enforcement, a
  checkpoint from one) the range is not trusted and never skipped:
  - with the ledger lake configured (`replay.source: cdp`, the `replay.cdp` datastore) and a range of at
    most 20,000 ledgers, every ledger of (marker, resume point] is read from
    the lake: a contract with no instance change there keeps its stored
    build, a changed one takes its last write (then checked against the
    list), a removed one has none;
  - otherwise every watched contract is read again as a ledger entry at the
    resume point (see Seeding). A stored build that cannot be verified is
    removed at the resume point (a tombstone in `relay_contract_builds`), so
    the first write that depends on it refuses and holds its protocol. A
    failed endpoint does not fail the start: the protocols that need a build
    hold, the others fold on.
  A pinned start (`replay.start_ledger`) folds from empty state and verifies
  its own builds: the builds stored before it are removed at start-1, so a
  later start or a hold's catch-up never restores a build from before the
  skipped range, and a hold the pinned run records survives the next start.
  A protocol held at a frontier F with a pinned start after F+1 is not
  folded by that run: it stays held at F (`pinned_start_after_frontier`),
  and its frontier never moves over (F, start), which nothing folded. A
  refusal at a resume point holds from the ledger after the existing
  frontier when that is behind the cursor, for the same reason.
- **Contract-build migration step.** `lightgate-relay -seed-contract-builds`
  (relay stopped; `LIGHTGATE_RPC_URL` required) reads every watched
  contract's instance at the committed cursor, checks it against the list,
  writes the builds with the marker at the cursor in one transaction, and
  prints a JSON report (`stored`, `seeded`, `unverified` or `refused` per
  contract). It does not fold or move the cursor. Run it once before the
  first enforcing start on existing gold. Exit codes (RULE.md): 0 when every
  contract is verified; 4 when a build is refused (those protocols hold at
  start, or the pools exclude); 1 when the step itself failed (database,
  config); 2 for a usage error; 3 when none is refused but some are
  unverified, an endpoint that is down, partial or behind included (the
  report names the cause per contract): it names them, they carry no trusted
  build, and the first write that depends on one refuses and holds its
  protocol. With the ledger lake configured a contract written after the
  cursor (a price feed rewrites its instance every round) is read from the
  lake at the cursor, so a healthy protocol is not left unverified.
- **Seeding.** With `LIGHTGATE_RPC_URL` set, a contract seen without a
  verified build has its instance read as a ledger entry; the build is
  accepted only if the endpoint's latest ledger is at or past the ledger
  being folded, the entry was last modified at or before it, and it passes
  the same gate. An entry modified after the ledger says nothing about it:
  with the ledger lake configured, the ledgers (ledger-1000, ledger] are read
  and the contract's last instance write there is its build at the ledger
  (older than the window: unverified). A failed read is retried (0.2 s, 1 s,
  3 s); if it still fails, nothing is seeded, the writes refuse as
  `missing_version` and only the protocols that needed the read are held.
- **Pool exclusion.** A refusal that is one pool's alone excludes that pool
  instead of holding the protocol: a discovered pool not yet ratified
  (its own build, or any write of it), the share token of such an AMM pool,
  and a reserve asset refused as unknown or wrong role (every pool listing
  it is excluded, configured pools included, with the assets only excluded
  pools list). A missing asset build excludes only if every pool listing it
  is unratified. A discovered pool whose address the gate already binds to
  another role (a pool listed it as a reserve before it was deployed)
  excludes that pool and every pool listing it, instead of failing the fold.
  A configured pool excluded over a reserve asset is recorded as
  `configured pool <P> excluded over reserve asset <A> at ledger <L>`:
  `/healthz` reads `status: unhealthy` with `configured_excluded` (still
  200 unless `?configured=fail` or `?excluded=fail`, so a liveness probe
  does not restart the relay), the relay logs an error, and the incident
  job files it as urgent. A pool excluded while it was discovered that is
  later configured (`contract_ids`) holds its own protocol from the next
  start (`configured_contract_excluded`) until a pinned re-fold readmits it.
  Any other refusal holds the protocol: the shared contracts
  (factory, router, manager, backstop, oracle and feeds, vault, stake,
  comet) and a configured or ratified pool's own build. The excluded
  contracts' changes are dropped before the gate and the adapter see them,
  and the ledger is folded again without them; the exclusion persists in
  `relay_contract_exclusions` at its ledger, rides the fold state and
  checkpoints, and is hydrated as of the resume point. Visible as
  `excluded_contracts` and `excluded_count` in `/healthz` (status `degraded`;
  `/healthz?excluded=fail` answers 503 while any contract is excluded), the
  incident job's `contract-excluded` issue, `lightgate_relay_contract_excluded{adapter_id,contract}`
  and a warning. An excluded pool's gold stays as of the ledger before the
  exclusion: no row is written for it after that ledger, so nothing
  unverified reaches gold, and its earlier rows were folded under an
  approved build. A chunk that excludes a contract does not reconcile the
  main cursor (later chunks started without it); fold that range serially.
- **Backfill after approval.** Approve the build or asset in a reviewed
  release, then run a pinned re-fold of the protocol from at or before the
  exclusion ledger. The re-fold folds the pool's writes under the new list
  (the exclusions recorded inside its range are not in its starting state);
  anything the new list still refuses is excluded again. The exclusion
  stays on record until the re-fold reaches both the cursor it started
  below and the exclusion ledger; it is then lifted (tombstoned) only if the
  pool has rows: a record of it written by the re-fold or already in gold
  at or before that cursor, or the pool in the folded state. Otherwise it stays excluded and the relay logs an error:
  approval alone never readmits. A run that stops earlier lifts nothing. A
  chunked re-fold does not readmit (its children start without the
  exclusions to decide); run the re-fold serially.
- **Hold.** A refusal holds that protocol only. Before the hold takes
  effect, every folded ledger is committed and the frontier (the last ledger
  the protocol folded) is recorded in one transaction: cursor
  `<cursor>:version_hold:<adapter>`, its `relay_fold_freshness` row, and a
  `protocol_cursor_bindings` row (`live_tail`) naming that cursor (a
  binding it replaces is kept in the hold's metadata and restored when the
  hold clears). If that
  fails, nothing is marked, the fold stops, and the ledger is re-folded and
  refused again. Discoveries of the refused ledger are not recorded.
- **Visibility.** `/healthz` reads `status: degraded` with
  `version_refusals` and `held_frontiers` (200; `?held=fail` answers 503),
  the protocol's `adapter_health` row is degraded and names the refusal
  behind the marker `version_hold frontier=<F>`, and
  `lightgate_relay_contract_version_refused{adapter_id}` is 1. When every protocol is held the
  main cursor stops at the last ledger anything folded. Readers that want a
  protocol's own freshness resolve it through `protocol_cursor_bindings`.
- **Recovery.** On resume, a held protocol is caught up alone over
  (frontier, cursor] once its build is approved, then rejoins and its hold
  rows are deleted; refused again, it stays held. A catch-up that fails for
  another reason holds only that protocol (`catch_up_failed`). A pinned
  re-fold (`replay.start_ledger` at or before frontier+1) deletes the hold
  rows once it commits past the frontier with the protocol healthy.
- **Rollback during a hold.** A relay without enforcement does not honour the
  hold: it folds the protocol past the frontier, and the gold it writes over
  (frontier, then] may be incomplete or come from an unchecked build. The
  next enforcing start detects this (the protocol's `adapter_health` row is
  past the frontier and is not the hold's own row, which is at frontier+1
  and carries `version_hold frontier=<F>`; any status, degraded included),
  holds the protocol as `hold_overrun`, and does
  not catch it up. Rebuild the range with a pinned re-fold from the
  frontier.
- **Image and config change together.** An image before enforcement reads
  an enforcing config without complaint, folds Blend with no v2 build list,
  writes no Blend positions and still moves the cursor. So every config
  carries `config_generation` (1 from enforcement on; absent = 0) and the
  image runs only its own (`config.ImageConfigGeneration`, also the image
  label `org.lightgate.relay.config-generation`): the enforcing image
  refuses any other config at start. The other direction (an old image)
  cannot check, so rollout and rollback go through
  `scripts/relay-release.sh apply --image IMG --config FILE ...`: it reads
  both generations, refuses a mismatch with exit 2 before touching the
  cluster, then creates a ConfigMap named after the config's hash and
  patches the Deployment once, image and config volume in the same pod
  template. A rollback is the same command with the old image and the old
  config.
- **Building without a go.work.** The enforcing relay needs lidapters with
  the `versions` package (the enforcement branch, not v0.12.1). Once that
  commit is tagged (say `vX.Y.Z`):

  ```
  go mod edit -require=github.com/orion/lightgate-relay/internal/lidapters@vX.Y.Z
  GOWORK=off go mod tidy
  GOWORK=off go build ./... && GOWORK=off go test ./...
  ```

  and commit go.mod and go.sum; the Dockerfile's `go mod download` then
  fetches the tag and no `replace` or go.work is involved. Before the tag,
  a local build can point at a checkout with
  `go mod edit -replace=github.com/orion/lightgate-relay/internal/lidapters=../lidapters` (never
  committed). Proven offline with the enforcement commit served as a tag
  from a file module proxy (`GOPROXY=file://...`, `GOWORK=off`).

Defaults matter:

- `Registry.Blend.Enabled` defaults to `true`
- `state_source` defaults to `db`

So unless you explicitly disable it (or set `state_source: none`), Blend will be registered and the relay will attempt to read snapshot state from Postgres.

### 11.2 Registration wiring sequence

File: `lightgate-relay/internal/relay/registry.go`

The registration path is:

1. `NewRegistry(cfg.Registry, pool)` checks `cfg.Blend.Enabled`
2. Sanitizes config lists into `map[string]struct{}` sets
3. Constructs the Blend adapter instance:
   - `lidapters.New(lidapters.Config{AdapterID, Protocol, AllowUnknownV2, V2WasmHashes})`
4. Selects the Blend state reader:
   - `db` → exact snapshot table reader (`relay_blend_state_snapshots`, generated by `lightgate-blend-state-sync`)
   - `fixture_db` → DB-backed fixture reader
   - `none` → no-op reader (always returns nil state)
5. Creates `AdapterRegistration{...}` and calls `r.add(reg)`

At this point the relay has:

- an adapter instance (`reg.Adapter`)
- a state reader (`reg.BlendState`)
- routing hints (`reg.ContractIDs`, `reg.ProtocolID`)

### 11.3 How registration affects routing

File: `lightgate-relay/internal/relay/router.go`

Registration is “consumed” by the router in two ways:

1. **Exact contract match**: `evt.ContractID` exists in `reg.ContractIDs`
2. **Blend heuristic match**: if `reg.ProtocolID == "blend"` and the topic contains `blend|backstop|pool`

So registration’s two most important routing knobs are:

- `protocol_id` (enables the Blend heuristic path)
- `contract_ids` (authoritative routing)

### 11.4 How registration affects execution

File: `lightgate-relay/internal/relay/service.go`

During `processBundle`:

1. Router chooses `adapterID` based on registry data
2. Service does `reg := Registry.Get(adapterID)`
3. Service reads state snapshot via `reg.BlendState.ReadLedgerState(...)`
4. Service calls `reg.Adapter.Transform(TransformInput{Events, State, ...})`
5. Service persists output under `ProtocolID` and `AdapterID`

This means:

- `AdapterID` is used for health, quarantines, and metrics label values.
- `ProtocolID` is used as the logical protocol partition in Orion tables.

---

## 12) Suggested manual code review “walk order”

If you want to manually review the relay with maximum leverage, a good order is:

1. `lightgate-relay/cmd/lightgate-relay/main.go` — startup wiring and subcommands
2. `lightgate-relay/internal/config/relay.go` — config defaults (especially Blend defaults)
3. `lightgate-relay/internal/relay/service.go` — replay/live mode loops and `processBundle`
4. `lightgate-relay/internal/relay/router.go` — routing logic + quarantine
5. `lightgate-relay/internal/relay/registry.go` — adapter registration and state source selection
6. `lightgate-relay/internal/relay/state/*` — state reader and its failure behavior
7. `internal/lidapters/adapter.go` + `decode.go` — what becomes activity vs quarantine
8. `internal/lidapters/math.go` + `decimal.go` — when state math can error
9. `lightgate-relay/internal/store/orion/store.go` — transactionality, upserts, cursor writes

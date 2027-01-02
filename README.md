# relaygo

The Lightgate streaming engine for Stellar DeFi state. It reads Stellar ledgers,
folds protocol state through in-memory adapters, and maintains a
Postgres/TimescaleDB read-model ("gold") that the Orion API serves. Protocol
decoding and state math live in the adapter packages under
[`internal/lidapters`](internal/lidapters/README.md), which were the separate
`github.com/orion/lightgate-relay/internal/lidapters` module until they moved into this repository
with their history (the copy here is the module at commit `9c994fa`); the rest of the repo owns the pipeline — sources, routing,
the ordered fold, contract discovery, gold writes, cursors, and observability.

## Pipeline

```
bronze ledger log (Postgres, raw_ledgers) ──┐
                                            ├─► decode ─► fold (in-memory state) ─► gold (Postgres/Timescale)
public CDP ledger datastore (S3)          ──┘
```

Every run is the same ordered fold: decode a ledger's close-meta into contract
events and contract-data changes, route them to the registered protocol
adapters, apply state in ledger order, and emit gold rows (positions,
activities, snapshots, protocol config). A named gold cursor records progress,
and an advisory lock guarantees a single writer per cursor. Long replays
persist fold checkpoints so a restart resumes instead of refolding from the
floor.

Three ways to run it, all config — a scenario is a config file, not a
different binary:

| Mode | Config | What it does |
|------|--------|--------------|
| live tail | `mode: live` | follows the bronze log as the ingest writes it; NATS only signals new ledgers — ledger bytes always come from bronze |
| bounded replay | `mode: replay`, `replay.source: bronze` (default) | refolds a pinned `[start_ledger, end_ledger]` window from bronze, overwriting gold for that range |
| CDP replay | `mode: replay`, `replay.source: cdp` | same bounded fold, reading straight from the public Stellar ledger datastore on S3 — no bronze database at all, gold DSN required explicitly |

Bronze (`raw_ledgers`) is written and migrated by the Lightgate ingest, not by
this repo. The relay only reads it. In single-database setups the gold DSN can
be left unset and falls back to the bronze connection.

## Protocol coverage

One registry block per protocol in the config; each is independently
enableable.

| Wing | Protocol | What it tracks |
|------|----------|----------------|
| `blend` | Blend V2 lending | pools, reserves, oracle prices (Reflector feed rounds replayed through each pool's aggregator), backstop and its Comet LP valuation, user positions and health factors, emissions, activity feed |
| `aquarius` | Aquarius AMM (constant-product, stable, and concentrated-liquidity pools, classified by WASM hash) | pools, LP positions via share-token balances, swap/deposit/withdraw/claim activities, reward snapshots |
| `soroswap` | Soroswap (Uniswap-V2-style pairs) | factory-discovered pairs, LP positions (each pair is its own SEP-41 LP token), pair activity feed |
| `fxdao` | FxDAO CDP vaults | vault state folded from contract-data deltas; the contract emits no events by design, so this wing is snapshot-only with no activity feed |

## Quickstart

Requirements: Go 1.26+, Postgres with TimescaleDB (the gold schema uses
hypertables), and NATS when running the live tail. Replays need no NATS; a CDP
replay needs no bronze database either.

```sh
git clone https://github.com/lightgatehq/relaygo.git
cd relaygo
make build        # produces bin/relay.lightgate.bin
make test         # unit tests; DB-backed suites need RELAY_TEST_DATABASE_URL (TimescaleDB)
```

Set the connection environment the config interpolates:

```sh
export LIGHTGATE_POSTGRES_DSN="postgres://..."   # bronze: the ledger log
export LIGHTGATE_GOLD_DSN="postgres://..."       # gold: the served read-model
export LIGHTGATE_NATS_URL="nats://..."           # live mode only
export LIGHTGATE_NATS_STREAM="..."               # live mode only
```

Apply the gold schema migrations (from `migrations/`, applied in order):

```sh
go run ./cmd/lightgate-relay migrate -config relay.yaml
```

Run the fold:

```sh
go run ./cmd/lightgate-relay run -config relay.yaml
```

`relay.yaml` at the repo root is an annotated mainnet config (bronze replay of
a pinned window, Blend wing enabled) — start there and adjust the mode, window,
and registry. `/metrics` and `/healthz` listen on the ports under
`observability` (defaults 9092 and 8082). Setting `LIGHTGATE_RPC_URL` lets the
gold writer resolve token decimals from the token contract itself; without it,
an asset whose decimals cannot be established stays out of the registry rather
than being registered at a guessed scale.

`make docker-build` builds the same binary into a container image.

## Pinned vs discovered contracts

The registry is honest about what it can find on its own and what it cannot:

- **Pools are discoverable.** Each ledger's close-meta is scanned for factory
  deploy events (Blend PoolFactory `deploy`, Aquarius router `add_pool`,
  Soroswap factory `new_pair`). You can also pin pools up front under
  `contract_ids`, each with an optional `deploy_ledger_pin`.
- **Everything else is pinned.** Oracles, price feeds, backstops, and Comet LPs
  (Blend), share tokens (Aquarius), routers and factories themselves — all are
  static, up-front config. The projector filters contract data through adapter
  ownership *before* decode, so a contract learned mid-fold would silently miss
  its earlier writes; oracles additionally deploy before their pools and
  outside the factories, so they are never auto-discovered.

### Discovery → ratification

A discovered pool is recorded in the gold `discovered_contracts` table with
`live = false` and `first_seen_ledger` set to its deploy ledger. It is tracked
from that moment, but it is not served until **ratified** (`live = true`):

```sql
UPDATE discovered_contracts
SET live = true, ratified_by = '<operator>', ratified_at = now()
WHERE contract_id = 'C...';
```

Setting `discovery.auto_ratify: true` ratifies discoveries without a human,
but only once the protocol's admission floor holds — for Blend, the pool's
folded config must name an oracle and that oracle must already be
adapter-owned, so valuations can never fold null prices. Until then the
discovery stays pending and is re-evaluated after every folded ledger.

## Adding a protocol or a pool

- **A pool of an existing protocol**: append it to the wing's `contract_ids`
  (pin the deploy ledger if you know it exactly) or let factory discovery pick
  it up and ratify it. Remember the pinned-contract rule above for anything the
  pool depends on (its oracle, share token, …).
- **A new protocol**: the decoder and state fold are implemented as an adapter
  package under `internal/lidapters`; the relay then adds a registry config
  block, routing registration, and gold migrations for the wing's tables. The
  four existing wings are the reference implementations.

## Configuration reference

- [`relay.yaml`](relay.yaml) — annotated mainnet config: replay window, storage
  DSNs, queue, cursor, the full Blend registry block, observability ports.
- [`examples/`](examples/README.md) — reference configs for non-default modes:
  CDP replay and bounded activity recovery.
- [`blend-state-sync.yaml`](blend-state-sync.yaml) — input for the
  `discover-pools` subcommand (factory contracts + RPC endpoint).
- [`env.example`](env.example) — the full environment surface as deployed.
- [`relay_control_flow.md`](relay_control_flow.md) — the relay and adapter
  execution flow, end to end.

## Operational tools

`cmd/lightgate-relay` has three subcommands: `run` (default), `migrate`, and
`discover-pools` (one-shot factory enumeration via a ledger-pinned
`GetLedgerEntries` endpoint; prints a `contract_ids` snippet to paste into the
config). The sibling commands are operational, not part of the serving path:

| Command | Purpose |
|---------|---------|
| `recover-activities` | bounded, manifest-driven activity backfill: generate an immutable candidate manifest for an exact ledger range, dry-run it, apply it in resumable batches, roll it back — see `examples/relay.activity-recovery.example.yaml` |
| `reconcile-positions` | read-only census comparing an on-chain position export against a gold export at one pinned ledger; exits non-zero on residuals |
| `backfill-entries` | one-shot history repair for `blend_position_entries` holders whose writes predate the live-fold fix |
| `schema-drift` | read-only check that a live database has the schema these migrations build (`-strict` also fails on extras) |
| `seed-gold` | folds the committed synthetic bronze fixture through the real pipeline into a target database (static testnet seeding) |
| `testsummary` | test-output filter that makes DB-gated skipped tests visible instead of silently green |

## Data contract notes

Blend activity rows carry `metadata.reserve_index` under an explicit nullable
contract: a pool position leg whose `(pool, asset)` matches a folded reserve
always carries the index (zero is a valid index, never an unknown sentinel);
backstop and other unmatched legs omit the key rather than inventing zero; and
historical rows only gain the field when their range is replayed.

## License

Apache-2.0 — see [LICENSE](LICENSE).

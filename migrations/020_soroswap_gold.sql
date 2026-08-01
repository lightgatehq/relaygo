-- 020 Soroswap gold: pair / position snapshots + activities.
--
-- FROZEN under docs/gold-ddl/CONTRACT.md: this file is copied
-- character-exactly into the streaming relay's migrations/ as
-- 020_soroswap_gold.sql. Never edit after the freeze — a missing column or
-- label is a numbered follow-up migration, not an edit here.
--
-- Soroswap is a Uniswap-V2 clone: the pair contract IS its own LP token
-- (constant-product only, no reward machinery, no tick ranges, fees
-- auto-compound into reserves), so this file carries none of the
-- stable/concentrated/reward columns 019 needs. Same grammar otherwise:
-- append-only snapshot hypertables, current state as a view, exact on-chain
-- event names, quantity columns nullable with no default (absent-not-zero).
--
-- Idempotent (CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW /
-- create_hypertable if_not_exists) to match the glob+sort+Exec migration
-- runner, which re-Execs every file each run.

-- =============================================================================
-- soroswap_pair_snapshots -- one row per pair per fold write (reserves,
-- LP-token total supply, fee switches)
-- =============================================================================

CREATE TABLE IF NOT EXISTS soroswap_pair_snapshots (
    time                  TIMESTAMPTZ NOT NULL,
    protocol              TEXT NOT NULL,
    contract              TEXT NOT NULL,
    -- The pair-discovery authority (the Soroswap factory address).
    router_contract       TEXT,
    pool_hash             TEXT,
    wasm_hash             TEXT,
    pool_type             TEXT NOT NULL,
    -- Ordered [token0, token1]:
    -- [{"asset_id": "C...", "decimals": 7, "reserve_raw": "123"}, ...].
    -- Raw amounts are decimal strings inside the JSON (i128-safe).
    tokens                JSONB,
    total_shares          NUMERIC(40, 0),
    fee_fraction          NUMERIC(40, 0),
    protocol_fee_fraction NUMERIC(40, 0),
    ledger                BIGINT NOT NULL,
    metadata              JSONB,
    CONSTRAINT soroswap_pool_type_vocabulary CHECK (
        pool_type IN ('constant_product')
    )
);

SELECT create_hypertable('soroswap_pair_snapshots', 'time', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_soroswap_pair_snapshots_dedupe
    ON soroswap_pair_snapshots (time, ledger, contract);
CREATE INDEX IF NOT EXISTS idx_soroswap_pair_snapshots_contract
    ON soroswap_pair_snapshots (contract, ledger DESC);

-- =============================================================================
-- soroswap_position_snapshots -- one row per position component per fold
-- write. Soroswap positions decompose into lp_principal components only:
-- the owner's LP-token balance on the pair, decomposed per underlying asset.
-- =============================================================================

CREATE TABLE IF NOT EXISTS soroswap_position_snapshots (
    time             TIMESTAMPTZ NOT NULL,
    address          TEXT NOT NULL,
    protocol         TEXT NOT NULL,
    contract         TEXT NOT NULL,
    component_kind   TEXT NOT NULL,
    asset_id         TEXT NOT NULL,
    amount           NUMERIC(40, 0),
    share_amount     NUMERIC(40, 0),
    usd_value        NUMERIC(40, 18),
    -- Bare NUMERIC (no typmod): an uncapped ratio, following the blend gold
    -- widening precedent for rate columns.
    apr              NUMERIC,
    ledger           BIGINT NOT NULL,
    metadata         JSONB,
    CONSTRAINT soroswap_component_kind_vocabulary CHECK (
        component_kind IN ('lp_principal')
    )
);

SELECT create_hypertable('soroswap_position_snapshots', 'time', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_soroswap_position_snapshots_dedupe
    ON soroswap_position_snapshots (
        time, ledger, address, contract, component_kind, asset_id
    );
CREATE INDEX IF NOT EXISTS idx_soroswap_position_snapshots_lookup
    ON soroswap_position_snapshots (address, contract, ledger DESC);

-- =============================================================================
-- soroswap_positions_current -- VIEW: the latest snapshot row per component
-- identity. A closed component's terminal row is its zero/absent-amount
-- snapshot; current-state is a projection, never a second write path.
-- =============================================================================

CREATE OR REPLACE VIEW soroswap_positions_current AS
SELECT DISTINCT ON (address, contract, component_kind, asset_id)
    time,
    address,
    protocol,
    contract,
    component_kind,
    asset_id,
    amount,
    share_amount,
    usd_value,
    apr,
    ledger,
    metadata
FROM soroswap_position_snapshots
ORDER BY address, contract, component_kind, asset_id, ledger DESC;

-- =============================================================================
-- soroswap_activities -- the activity feed, one row per pair contract event,
-- stored under its EXACT on-chain event name. The vocabulary is the complete
-- pair event set from the pinned soroswap/core sources
-- (contracts/pair/src/event.rs); additions require a numbered follow-up
-- migration, never an edit here.
-- =============================================================================

CREATE TABLE IF NOT EXISTS soroswap_activities (
    id            BIGSERIAL,
    address       TEXT NOT NULL,
    protocol      TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    contract      TEXT NOT NULL,
    -- Single-asset payloads land in asset_id/amount; two-legged payloads
    -- (deposit/withdraw/swap legs) carry their ordered per-token legs in
    -- metadata and leave these NULL (absent-not-zero, never a fabricated
    -- aggregate).
    asset_id      TEXT,
    amount        NUMERIC(40, 0),
    share_amount  NUMERIC(40, 0),
    usd_value     NUMERIC(40, 18),
    metadata      JSONB,
    tx_hash       TEXT NOT NULL,
    ledger        BIGINT NOT NULL,
    event_index   INT NOT NULL,
    timestamp     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, timestamp),
    CONSTRAINT soroswap_activity_type_vocabulary CHECK (
        activity_type IN ('deposit', 'swap', 'withdraw', 'sync', 'skim')
    )
);

SELECT create_hypertable('soroswap_activities', 'timestamp', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_soroswap_activities_tx_event_ts
    ON soroswap_activities (tx_hash, event_index, timestamp);
CREATE INDEX IF NOT EXISTS idx_soroswap_activities_address_ts
    ON soroswap_activities (address, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_soroswap_activities_type
    ON soroswap_activities (activity_type, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_soroswap_activities_ledger
    ON soroswap_activities (ledger);

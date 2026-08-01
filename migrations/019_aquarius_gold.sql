-- 019 Aquarius gold: pool / position / reward snapshots + activities.
--
-- FROZEN under docs/gold-ddl/CONTRACT.md: this file is copied
-- character-exactly into the streaming relay's migrations/ as
-- 019_aquarius_gold.sql. Never edit after the freeze — a missing column or
-- label is a numbered follow-up migration, not an edit here.
--
-- Grammar follows the blend gold precedent: append-only snapshot hypertables
-- keyed on ledger close time, current state as a view (DISTINCT ON latest
-- ledger per identity), exact on-chain event names in the activity feed.
-- Quantity columns are NULLABLE WITH NO DEFAULT: an absent on-chain value is
-- SQL NULL, never a fabricated zero (absent-not-zero).
--
-- Idempotent (CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW /
-- create_hypertable if_not_exists) to match the glob+sort+Exec migration
-- runner, which re-Execs every file each run.

-- =============================================================================
-- aquarius_pool_snapshots -- one row per pool per fold write (pool-global
-- state: reserves, shares, fees, concentrated frame, AQUA reward config)
-- =============================================================================

CREATE TABLE IF NOT EXISTS aquarius_pool_snapshots (
    time                     TIMESTAMPTZ NOT NULL,
    protocol                 TEXT NOT NULL,
    contract                 TEXT NOT NULL,
    router_contract          TEXT,
    pool_hash                TEXT,
    wasm_hash                TEXT,
    pool_type                TEXT NOT NULL,
    -- Ordered array of the pool's token reserves, on-chain token order:
    -- [{"asset_id": "C...", "decimals": 7, "reserve_raw": "123"}, ...].
    -- Raw amounts are decimal strings inside the JSON (i128-safe).
    tokens                   JSONB,
    total_shares             NUMERIC(40, 0),
    fee_fraction             NUMERIC(40, 0),
    protocol_fee_fraction    NUMERIC(40, 0),
    -- Stable pools only; NULL for constant_product and concentrated.
    amplification            NUMERIC(40, 0),
    -- Concentrated pools only; NULL for the share-based types.
    tick_spacing             INTEGER,
    sqrt_price_x96           NUMERIC(80, 0),
    current_tick             INTEGER,
    active_liquidity         NUMERIC(40, 0),
    fee_growth_global_0_x128 NUMERIC(80, 0),
    fee_growth_global_1_x128 NUMERIC(80, 0),
    -- Checkpointed AQUA reward machinery (PoolRewardConfig / PoolRewardData /
    -- WorkingSupply instance keys); NULL when the pool has no reward config.
    reward_tps               NUMERIC(40, 0),
    reward_expired_at        NUMERIC(40, 0),
    reward_accumulated       NUMERIC(40, 0),
    reward_last_time         NUMERIC(40, 0),
    working_supply           NUMERIC(40, 0),
    reward_token             TEXT,
    ledger                   BIGINT NOT NULL,
    metadata                 JSONB,
    CONSTRAINT aquarius_pool_type_vocabulary CHECK (
        pool_type IN ('constant_product', 'stable', 'concentrated')
    )
);

SELECT create_hypertable('aquarius_pool_snapshots', 'time', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_aquarius_pool_snapshots_dedupe
    ON aquarius_pool_snapshots (time, ledger, contract);
CREATE INDEX IF NOT EXISTS idx_aquarius_pool_snapshots_contract
    ON aquarius_pool_snapshots (contract, ledger DESC);

-- =============================================================================
-- aquarius_position_snapshots -- one row per position COMPONENT per fold
-- write. component_kind is the decomposition axis: lp_principal (share-based
-- principal), range_principal (concentrated, tick-bounded), unclaimed_fee.
-- Tick bounds are NOT NULL exactly when the component is range_principal.
-- =============================================================================

CREATE TABLE IF NOT EXISTS aquarius_position_snapshots (
    time             TIMESTAMPTZ NOT NULL,
    address          TEXT NOT NULL,
    protocol         TEXT NOT NULL,
    contract         TEXT NOT NULL,
    component_kind   TEXT NOT NULL,
    asset_id         TEXT NOT NULL,
    amount           NUMERIC(40, 0),
    share_amount     NUMERIC(40, 0),
    tick_lower       INTEGER,
    tick_upper       INTEGER,
    usd_value        NUMERIC(40, 18),
    -- Bare NUMERIC (no typmod): an uncapped ratio, following the blend gold
    -- widening precedent for rate columns.
    apr              NUMERIC,
    ledger           BIGINT NOT NULL,
    metadata         JSONB,
    CONSTRAINT aquarius_component_kind_vocabulary CHECK (
        component_kind IN ('lp_principal', 'range_principal', 'unclaimed_fee')
    ),
    CONSTRAINT aquarius_tick_bounds_iff_range CHECK (
        (component_kind = 'range_principal'
            AND tick_lower IS NOT NULL AND tick_upper IS NOT NULL)
        OR (component_kind <> 'range_principal'
            AND tick_lower IS NULL AND tick_upper IS NULL)
    )
);

SELECT create_hypertable('aquarius_position_snapshots', 'time', if_not_exists => TRUE);

-- Dedupe key includes the tick bounds so distinct range positions of one
-- owner in one pool stay distinct rows; the COALESCE only ever applies to
-- non-range kinds, whose bounds are NULL by constraint.
CREATE UNIQUE INDEX IF NOT EXISTS ux_aquarius_position_snapshots_dedupe
    ON aquarius_position_snapshots (
        time, ledger, address, contract, component_kind, asset_id,
        COALESCE(tick_lower, 0), COALESCE(tick_upper, 0)
    );
CREATE INDEX IF NOT EXISTS idx_aquarius_position_snapshots_lookup
    ON aquarius_position_snapshots (address, contract, ledger DESC);

-- =============================================================================
-- aquarius_positions_current -- VIEW: the latest snapshot row per component
-- identity. A closed component's terminal row is its zero/absent-amount
-- snapshot; current-state is a projection, never a second write path.
-- =============================================================================

CREATE OR REPLACE VIEW aquarius_positions_current AS
SELECT DISTINCT ON (address, contract, component_kind, asset_id, tick_lower, tick_upper)
    time,
    address,
    protocol,
    contract,
    component_kind,
    asset_id,
    amount,
    share_amount,
    tick_lower,
    tick_upper,
    usd_value,
    apr,
    ledger,
    metadata
FROM aquarius_position_snapshots
ORDER BY address, contract, component_kind, asset_id, tick_lower, tick_upper,
         ledger DESC;

-- =============================================================================
-- aquarius_reward_snapshots -- one row per (owner, pool, reward token)
-- accrual checkpoint (AQUA emissions and any later incentive kinds).
-- =============================================================================

CREATE TABLE IF NOT EXISTS aquarius_reward_snapshots (
    time             TIMESTAMPTZ NOT NULL,
    address          TEXT NOT NULL,
    protocol         TEXT NOT NULL,
    contract         TEXT NOT NULL,
    reward_contract  TEXT,
    reward_token     TEXT NOT NULL,
    reward_kind      TEXT NOT NULL,
    amount           NUMERIC(40, 0),
    usd_value        NUMERIC(40, 18),
    ledger           BIGINT NOT NULL,
    metadata         JSONB,
    CONSTRAINT aquarius_reward_kind_vocabulary CHECK (
        reward_kind IN ('aqua', 'incentive')
    )
);

SELECT create_hypertable('aquarius_reward_snapshots', 'time', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_aquarius_reward_snapshots_dedupe
    ON aquarius_reward_snapshots (time, ledger, address, contract, reward_token, reward_kind);
CREATE INDEX IF NOT EXISTS idx_aquarius_reward_snapshots_lookup
    ON aquarius_reward_snapshots (address, contract, ledger DESC);

-- =============================================================================
-- aquarius_activities -- the activity feed, one row per contract event,
-- stored under its EXACT on-chain event name (the blend lesson: substring
-- classification silently quarantined real events; exact names or nothing).
-- The vocabulary below is the union of the event names cited from the
-- AquaToken/soroban-amm sources and observed on-chain across wasm eras; the
-- per-wasm era map is deployment data and may only ADD names via a numbered
-- follow-up migration.
-- =============================================================================

CREATE TABLE IF NOT EXISTS aquarius_activities (
    id            BIGSERIAL,
    address       TEXT NOT NULL,
    protocol      TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    contract      TEXT NOT NULL,
    -- Single-asset payloads land in asset_id/amount; multi-asset payloads
    -- (deposit/withdraw legs) carry their ordered per-token legs in metadata
    -- and leave these NULL (absent-not-zero, never a fabricated aggregate).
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
    CONSTRAINT aquarius_activity_type_vocabulary CHECK (
        activity_type IN (
            -- pool-level LP ops (liquidity_pool_events vocabulary)
            'deposit_liquidity', 'withdraw_liquidity', 'trade',
            'update_reserves', 'pool_state',
            -- router-level ops (liquidity_pool_router events vocabulary)
            'deposit', 'withdraw', 'swap', 'add_pool', 'claim',
            -- reward / fee ops observed across wasm eras
            'claim_reward', 'claim_fees', 'config_rewards',
            -- concentrated range mutation
            'position_update'
        )
    )
);

SELECT create_hypertable('aquarius_activities', 'timestamp', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_aquarius_activities_tx_event_ts
    ON aquarius_activities (tx_hash, event_index, timestamp);
CREATE INDEX IF NOT EXISTS idx_aquarius_activities_address_ts
    ON aquarius_activities (address, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_aquarius_activities_type
    ON aquarius_activities (activity_type, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_aquarius_activities_ledger
    ON aquarius_activities (ledger);

-- Lightgate relay-owned Orion schema and Blend state inputs.
-- Apply after ingest raw schema when running relay standalone.

CREATE EXTENSION IF NOT EXISTS timescaledb;

DO $$ BEGIN
    CREATE TYPE activity_type AS ENUM (
        'deposit', 'withdraw', 'borrow', 'repay', 'liquidation',
        'claim_rewards', 'flash_loan', 'bad_debt',
        'swap', 'add_liquidity', 'remove_liquidity', 'mint', 'burn',
        'contract_status_change'
    );
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE position_type AS ENUM (
        'collateral', 'supply', 'liability', 'lp', 'backstop', 'vault'
    );
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE contract_status AS ENUM (
        'active', 'frozen', 'admin_frozen', 'on_ice', 'deprecated'
    );
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE adapter_status AS ENUM ('healthy', 'degraded', 'down');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE cursor_kind AS ENUM ('event_tail', 'event_backfill', 'storage_poll');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE asset_type AS ENUM ('native', 'classic', 'soroban');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE price_source AS ENUM ('pool_oracle', 'dex_ratio', 'external_feed');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE contract_type AS ENUM ('pool', 'backstop', 'factory', 'oracle', 'pair', 'vault');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE indexing_mode AS ENUM ('event_driven', 'storage_poll');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
    CREATE TYPE protocol_status AS ENUM ('supported', 'provisional', 'deprecated');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

-- =============================================================================
-- Relay-owned Orion schema
-- =============================================================================

CREATE TABLE IF NOT EXISTS activities (
    id BIGSERIAL PRIMARY KEY,
    address TEXT NOT NULL,
    protocol TEXT NOT NULL,
    activity_type activity_type NOT NULL,
    contract TEXT NOT NULL,
    asset_id TEXT,
    asset_symbol TEXT,
    amount NUMERIC(40, 0),
    usd_value NUMERIC(40, 18),
    share_amount NUMERIC(40, 0),
    share_type TEXT,
    counterparty TEXT,
    metadata JSONB,
    tx_hash TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    event_index INT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    UNIQUE (tx_hash, event_index),
    CONSTRAINT lifecycle_synthetic_identity CHECK (
        activity_type <> 'contract_status_change'
        OR (address = contract AND tx_hash = 'status:' || contract || ':' || ledger AND event_index = 0)
    )
);

CREATE INDEX IF NOT EXISTS idx_activities_address_ts ON activities (address, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_activities_protocol_ts ON activities (protocol, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_activities_type ON activities (protocol, activity_type, timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_activities_tx ON activities (tx_hash);
CREATE INDEX IF NOT EXISTS idx_activities_ledger ON activities (ledger);

CREATE TABLE IF NOT EXISTS positions (
    address TEXT NOT NULL,
    protocol TEXT NOT NULL,
    contract TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    position_type position_type NOT NULL,
    share_amount NUMERIC(40, 0) NOT NULL,
    asset_amount NUMERIC(40, 0) NOT NULL,
    usd_value NUMERIC(40, 18),
    apy NUMERIC(12, 8),
    metadata JSONB,
    ledger BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, protocol, contract, asset_id, position_type),
    CONSTRAINT vault_null_price_is_explicit CHECK (
        position_type <> 'vault'
        OR usd_value IS NOT NULL
        OR (metadata ->> 'price_unavailable') = 'true'
    )
);

CREATE INDEX IF NOT EXISTS idx_positions_address ON positions (address);
CREATE INDEX IF NOT EXISTS idx_positions_protocol ON positions (protocol, address);
CREATE INDEX IF NOT EXISTS idx_positions_ledger ON positions (ledger);

CREATE TABLE IF NOT EXISTS position_summaries (
    address TEXT NOT NULL,
    protocol TEXT NOT NULL,
    health_factor NUMERIC(40, 18),
    net_apy NUMERIC(12, 8) NOT NULL DEFAULT 0,
    borrow_limit_pct NUMERIC(12, 8),
    borrow_cap_usd NUMERIC(40, 18),
    deposited_usd NUMERIC(40, 18) NOT NULL DEFAULT 0,
    borrowed_usd NUMERIC(40, 18) NOT NULL DEFAULT 0,
    effective_collateral_usd NUMERIC(40, 18) NOT NULL DEFAULT 0,
    effective_liability_usd NUMERIC(40, 18) NOT NULL DEFAULT 0,
    net_apy_weight_usd NUMERIC(40, 18) NOT NULL DEFAULT 0,
    liquidation_price NUMERIC(40, 18),
    metadata JSONB,
    ledger BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, protocol)
);

CREATE INDEX IF NOT EXISTS idx_position_summaries_address ON position_summaries (address);

CREATE TABLE IF NOT EXISTS contracts (
    address TEXT PRIMARY KEY,
    protocol TEXT NOT NULL,
    contract_type contract_type NOT NULL,
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    wasm_hash TEXT,
    status contract_status NOT NULL DEFAULT 'active',
    status_updated_at TIMESTAMPTZ,
    position_types position_type[] NOT NULL DEFAULT '{}'::position_type[],
    discovered_at_ledger BIGINT,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_contracts_protocol ON contracts (protocol, status);
CREATE INDEX IF NOT EXISTS idx_contracts_type ON contracts (contract_type);

CREATE TABLE IF NOT EXISTS assets (
    contract_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    name TEXT,
    decimals SMALLINT NOT NULL,
    asset_type asset_type NOT NULL,
    issuer TEXT,
    tags TEXT[] NOT NULL DEFAULT '{}',
    price_usd NUMERIC(40, 18),
    price_source price_source,
    price_updated_at TIMESTAMPTZ,
    price_ledger BIGINT,
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_assets_symbol ON assets (symbol);
CREATE INDEX IF NOT EXISTS idx_assets_tags ON assets USING GIN (tags);

CREATE TABLE IF NOT EXISTS protocols (
    id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    indexing_mode indexing_mode NOT NULL,
    has_activity_feed BOOLEAN NOT NULL,
    adapter_id TEXT NOT NULL,
    supported_position_types position_type[] NOT NULL DEFAULT '{}'::position_type[],
    status protocol_status NOT NULL DEFAULT 'supported',
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reserves (
    protocol TEXT NOT NULL,
    contract TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    total_supplied NUMERIC(40, 0),
    total_borrowed NUMERIC(40, 0),
    utilization NUMERIC(12, 8),
    supply_apy NUMERIC(12, 8),
    borrow_apy NUMERIC(12, 8),
    supply_cap NUMERIC(40, 0),
    borrow_cap NUMERIC(40, 0),
    c_factor NUMERIC(12, 8),
    l_factor NUMERIC(12, 8),
    oracle_contract TEXT,
    reserve_config JSONB,
    metadata JSONB,
    ledger BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (protocol, contract, asset_id)
);

CREATE INDEX IF NOT EXISTS idx_reserves_protocol ON reserves (protocol);

CREATE TABLE IF NOT EXISTS adapter_health (
    adapter_id TEXT PRIMARY KEY,
    status adapter_status NOT NULL,
    contracts_tracked INT NOT NULL DEFAULT 0,
    last_sync_ledger BIGINT,
    last_sync_at TIMESTAMPTZ,
    version TEXT NOT NULL,
    error TEXT,
    error_count_1h INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cursors (
    name TEXT PRIMARY KEY,
    kind cursor_kind NOT NULL,
    ledger BIGINT,
    event_index INT NOT NULL DEFAULT 0,
    paging_token TEXT,
    polled_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT cursor_kind_shape CHECK (
        (kind IN ('event_tail', 'event_backfill') AND ledger IS NOT NULL)
        OR
        (kind = 'storage_poll' AND polled_at IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS adapter_quarantine_events (
    id TEXT PRIMARY KEY,
    adapter_id TEXT NOT NULL,
    ledger_seq BIGINT NOT NULL,
    tx_hash TEXT NOT NULL,
    event_index INT NOT NULL,
    contract_id TEXT,
    reason TEXT NOT NULL,
    raw_event BYTEA,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_adapter_quarantine_ledger ON adapter_quarantine_events (ledger_seq);
CREATE INDEX IF NOT EXISTS idx_adapter_quarantine_adapter ON adapter_quarantine_events (adapter_id, ledger_seq DESC);

CREATE TABLE IF NOT EXISTS position_snapshots (
    time TIMESTAMPTZ NOT NULL,
    address TEXT NOT NULL,
    protocol TEXT NOT NULL,
    contract TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    position_type position_type NOT NULL,
    share_amount NUMERIC(40, 0),
    asset_amount NUMERIC(40, 0),
    usd_value NUMERIC(40, 18),
    apy NUMERIC(12, 8),
    ledger BIGINT,
    metadata JSONB
);

SELECT create_hypertable('position_snapshots', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_snapshots_address_time ON position_snapshots (address, time DESC);
CREATE INDEX IF NOT EXISTS idx_snapshots_protocol_time ON position_snapshots (protocol, time DESC);
CREATE UNIQUE INDEX IF NOT EXISTS ux_position_snapshots_dedupe
    ON position_snapshots (time, ledger, address, protocol, contract, asset_id, position_type);

-- =============================================================================
-- Relay adapter state inputs
-- =============================================================================

CREATE TABLE IF NOT EXISTS relay_blend_state_fixtures (
    ledger_seq BIGINT PRIMARY KEY,
    state_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS relay_blend_state_snapshots (
    ledger_seq BIGINT PRIMARY KEY,
    state_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS relay_blend_state_sync_checkpoints (
    pipeline TEXT PRIMARY KEY,
    last_ledger BIGINT NOT NULL,
    last_snapshot_ledger BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS relay_blend_contract_data_entries (
    contract_id TEXT NOT NULL,
    key_hash TEXT NOT NULL,
    key_xdr TEXT NOT NULL,
    key_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    durability TEXT NOT NULL,
    value_xdr TEXT,
    value_json JSONB NOT NULL DEFAULT 'null'::jsonb,
    last_ledger_seq BIGINT NOT NULL,
    last_change_type TEXT NOT NULL,
    live BOOLEAN NOT NULL DEFAULT true,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (contract_id, key_hash, durability)
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_contract_data_live
    ON relay_blend_contract_data_entries (live, contract_id, durability);

CREATE INDEX IF NOT EXISTS idx_relay_blend_contract_data_last_ledger
    ON relay_blend_contract_data_entries (last_ledger_seq DESC);

CREATE TABLE IF NOT EXISTS relay_blend_discovered_contracts (
    contract_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    first_seen_ledger BIGINT NOT NULL,
    last_seen_ledger BIGINT NOT NULL,
    live BOOLEAN NOT NULL DEFAULT true,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_discovered_contracts_kind
    ON relay_blend_discovered_contracts (kind, live, last_seen_ledger DESC);

CREATE TABLE IF NOT EXISTS relay_blend_state_sync_failures (
    id BIGSERIAL PRIMARY KEY,
    pipeline TEXT NOT NULL,
    ledger_seq BIGINT,
    error_text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_state_sync_failures_pipeline
    ON relay_blend_state_sync_failures (pipeline, created_at DESC);

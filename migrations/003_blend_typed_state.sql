-- Typed Blend current state used by scoped relay hydration.

CREATE TABLE IF NOT EXISTS relay_blend_typed_pools (
    contract_id TEXT PRIMARY KEY,
    state_json JSONB NOT NULL,
    last_ledger_seq BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS relay_blend_typed_reserves (
    pool_contract_id TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    state_json JSONB NOT NULL,
    last_ledger_seq BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (pool_contract_id, asset_id)
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_typed_reserves_pool
    ON relay_blend_typed_reserves (pool_contract_id);

CREATE TABLE IF NOT EXISTS relay_blend_typed_user_positions (
    address TEXT NOT NULL,
    pool_contract_id TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    position_type TEXT NOT NULL,
    state_json JSONB NOT NULL,
    last_ledger_seq BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, pool_contract_id, asset_id, position_type)
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_typed_user_positions_address
    ON relay_blend_typed_user_positions (address, pool_contract_id);

CREATE TABLE IF NOT EXISTS relay_blend_typed_backstop_pools (
    pool_contract_id TEXT PRIMARY KEY,
    state_json JSONB NOT NULL,
    last_ledger_seq BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS relay_blend_typed_backstop_positions (
    address TEXT NOT NULL,
    pool_contract_id TEXT NOT NULL,
    state_json JSONB NOT NULL,
    last_ledger_seq BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, pool_contract_id)
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_typed_backstop_positions_address
    ON relay_blend_typed_backstop_positions (address, pool_contract_id);

CREATE TABLE IF NOT EXISTS relay_blend_typed_deltas (
    ledger_seq BIGINT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    live BOOLEAN NOT NULL,
    state_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ledger_seq, entity_type, entity_key)
);

CREATE INDEX IF NOT EXISTS idx_relay_blend_typed_deltas_entity
    ON relay_blend_typed_deltas (entity_type, entity_key, ledger_seq DESC);

-- 007 adapter config snapshots (generated from the adapter ConfigSchema manifest).
--
-- Low-frequency, adapter-owned config persisted append-on-change and reloaded
-- on cold start so a relay restart resumes with its config (oracle asset->index
-- map, pool/reserve config) already in place instead of folding from an empty
-- prior. The relay writes only (entity_key, ledger, payload, removed); the STORED
-- generated columns are a pure function of payload and back SQL analytics.
--
-- Regenerate with orion.RenderConfigDDL(reg.ConfigSchema()); a drift test asserts
-- this file matches the live manifest. Idempotent (IF NOT EXISTS) to match the
-- glob+sort+Exec migration runner.

CREATE TABLE IF NOT EXISTS blend_oracle_config (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    decimals int GENERATED ALWAYS AS (NULLIF(payload->>'decimals','')::int) STORED,
    asset_count int GENERATED ALWAYS AS (CASE WHEN jsonb_typeof(payload->'assets') = 'array' THEN jsonb_array_length(payload->'assets') ELSE 0 END) STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE blend_oracle_config ADD COLUMN IF NOT EXISTS decimals int GENERATED ALWAYS AS (NULLIF(payload->>'decimals','')::int) STORED;
ALTER TABLE blend_oracle_config ADD COLUMN IF NOT EXISTS asset_count int GENERATED ALWAYS AS (CASE WHEN jsonb_typeof(payload->'assets') = 'array' THEN jsonb_array_length(payload->'assets') ELSE 0 END) STORED;
CREATE INDEX IF NOT EXISTS blend_oracle_config_reload ON blend_oracle_config (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_blend_oracle_config_decimals ON blend_oracle_config (decimals);
CREATE OR REPLACE VIEW blend_oracle_asset AS
SELECT entity_key AS oracle_id, ledger, removed,
       (asset->>'asset_id') AS asset_id,
       NULLIF(asset->>'index','')::int AS asset_index
FROM blend_oracle_config
CROSS JOIN LATERAL jsonb_array_elements(
  CASE WHEN jsonb_typeof(payload->'assets')='array' THEN payload->'assets' ELSE '[]'::jsonb END
) AS asset;

CREATE TABLE IF NOT EXISTS blend_oracle_price (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    oracle_id text GENERATED ALWAYS AS (payload->>'oracle_id') STORED,
    asset_index int GENERATED ALWAYS AS (NULLIF(payload->>'asset_index','')::int) STORED,
    price_raw numeric GENERATED ALWAYS AS (NULLIF(payload->>'price_raw','')::numeric) STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE blend_oracle_price ADD COLUMN IF NOT EXISTS oracle_id text GENERATED ALWAYS AS (payload->>'oracle_id') STORED;
ALTER TABLE blend_oracle_price ADD COLUMN IF NOT EXISTS asset_index int GENERATED ALWAYS AS (NULLIF(payload->>'asset_index','')::int) STORED;
ALTER TABLE blend_oracle_price ADD COLUMN IF NOT EXISTS price_raw numeric GENERATED ALWAYS AS (NULLIF(payload->>'price_raw','')::numeric) STORED;
CREATE INDEX IF NOT EXISTS blend_oracle_price_reload ON blend_oracle_price (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_blend_oracle_price_oracle ON blend_oracle_price (oracle_id);
CREATE INDEX IF NOT EXISTS idx_blend_oracle_price_index ON blend_oracle_price (oracle_id, asset_index);
CREATE OR REPLACE VIEW blend_oracle_price_scaled AS
SELECT p.oracle_id, p.asset_index, p.ledger, p.removed, p.price_raw,
       CASE WHEN o.decimals IS NULL THEN NULL
            ELSE p.price_raw / power(10::numeric, o.decimals) END AS price_scaled
FROM blend_oracle_price p
LEFT JOIN LATERAL (
    SELECT decimals FROM blend_oracle_config c
    WHERE c.entity_key = p.oracle_id AND c.ledger <= p.ledger AND NOT c.removed
    ORDER BY c.ledger DESC LIMIT 1
) o ON true;

CREATE TABLE IF NOT EXISTS blend_pool_config (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status text GENERATED ALWAYS AS (payload->>'status') STORED,
    backstop_take_rate numeric GENERATED ALWAYS AS (NULLIF(payload->>'take_rate','')::numeric / 1e7) STORED,
    oracle_ref text GENERATED ALWAYS AS (payload->>'oracle') STORED,
    backstop_ref text GENERATED ALWAYS AS (payload->>'backstop') STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE blend_pool_config ADD COLUMN IF NOT EXISTS status text GENERATED ALWAYS AS (payload->>'status') STORED;
ALTER TABLE blend_pool_config ADD COLUMN IF NOT EXISTS backstop_take_rate numeric GENERATED ALWAYS AS (NULLIF(payload->>'take_rate','')::numeric / 1e7) STORED;
ALTER TABLE blend_pool_config ADD COLUMN IF NOT EXISTS oracle_ref text GENERATED ALWAYS AS (payload->>'oracle') STORED;
ALTER TABLE blend_pool_config ADD COLUMN IF NOT EXISTS backstop_ref text GENERATED ALWAYS AS (payload->>'backstop') STORED;
CREATE INDEX IF NOT EXISTS blend_pool_config_reload ON blend_pool_config (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_blend_pool_config_status ON blend_pool_config (status);
CREATE INDEX IF NOT EXISTS idx_blend_pool_config_oracle_ref ON blend_pool_config (oracle_ref);

CREATE TABLE IF NOT EXISTS blend_reserve_config (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    pool_id text GENERATED ALWAYS AS (payload->>'pool_id') STORED,
    asset_id text GENERATED ALWAYS AS (payload->>'asset_id') STORED,
    reserve_index int GENERATED ALWAYS AS (NULLIF(payload->>'index','')::int) STORED,
    c_factor numeric GENERATED ALWAYS AS (NULLIF(payload->>'c_factor','')::numeric / 1e7) STORED,
    l_factor numeric GENERATED ALWAYS AS (NULLIF(payload->>'l_factor','')::numeric / 1e7) STORED,
    util_target numeric GENERATED ALWAYS AS (NULLIF(payload->>'util_target','')::numeric / 1e7) STORED,
    max_util numeric GENERATED ALWAYS AS (NULLIF(payload->>'max_util','')::numeric / 1e7) STORED,
    r_base numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_base','')::numeric / 1e7) STORED,
    r_one numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_one','')::numeric / 1e7) STORED,
    r_two numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_two','')::numeric / 1e7) STORED,
    r_three numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_three','')::numeric / 1e7) STORED,
    supply_cap numeric GENERATED ALWAYS AS (NULLIF(payload->>'supply_cap','')::numeric) STORED,
    reactivity numeric GENERATED ALWAYS AS (NULLIF(payload->>'reactivity','')::numeric / 1e7) STORED,
    enabled boolean GENERATED ALWAYS AS (NULLIF(payload->>'enabled','')::boolean) STORED,
    supply_emis_eps numeric GENERATED ALWAYS AS (NULLIF(payload->>'supply_emis_eps','')::numeric) STORED,
    supply_emis_expiration bigint GENERATED ALWAYS AS (NULLIF(payload->>'supply_emis_expiration','')::bigint) STORED,
    borrow_emis_eps numeric GENERATED ALWAYS AS (NULLIF(payload->>'borrow_emis_eps','')::numeric) STORED,
    borrow_emis_expiration bigint GENERATED ALWAYS AS (NULLIF(payload->>'borrow_emis_expiration','')::bigint) STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS pool_id text GENERATED ALWAYS AS (payload->>'pool_id') STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS asset_id text GENERATED ALWAYS AS (payload->>'asset_id') STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS reserve_index int GENERATED ALWAYS AS (NULLIF(payload->>'index','')::int) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS c_factor numeric GENERATED ALWAYS AS (NULLIF(payload->>'c_factor','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS l_factor numeric GENERATED ALWAYS AS (NULLIF(payload->>'l_factor','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS util_target numeric GENERATED ALWAYS AS (NULLIF(payload->>'util_target','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS max_util numeric GENERATED ALWAYS AS (NULLIF(payload->>'max_util','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS r_base numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_base','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS r_one numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_one','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS r_two numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_two','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS r_three numeric GENERATED ALWAYS AS (NULLIF(payload->>'r_three','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS supply_cap numeric GENERATED ALWAYS AS (NULLIF(payload->>'supply_cap','')::numeric) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS reactivity numeric GENERATED ALWAYS AS (NULLIF(payload->>'reactivity','')::numeric / 1e7) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS enabled boolean GENERATED ALWAYS AS (NULLIF(payload->>'enabled','')::boolean) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS supply_emis_eps numeric GENERATED ALWAYS AS (NULLIF(payload->>'supply_emis_eps','')::numeric) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS supply_emis_expiration bigint GENERATED ALWAYS AS (NULLIF(payload->>'supply_emis_expiration','')::bigint) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS borrow_emis_eps numeric GENERATED ALWAYS AS (NULLIF(payload->>'borrow_emis_eps','')::numeric) STORED;
ALTER TABLE blend_reserve_config ADD COLUMN IF NOT EXISTS borrow_emis_expiration bigint GENERATED ALWAYS AS (NULLIF(payload->>'borrow_emis_expiration','')::bigint) STORED;
CREATE INDEX IF NOT EXISTS blend_reserve_config_reload ON blend_reserve_config (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_blend_reserve_config_pool ON blend_reserve_config (pool_id);
CREATE INDEX IF NOT EXISTS idx_blend_reserve_config_asset ON blend_reserve_config (asset_id);
CREATE INDEX IF NOT EXISTS idx_blend_reserve_config_enabled ON blend_reserve_config (enabled);

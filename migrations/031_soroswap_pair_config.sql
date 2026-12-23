-- 031 adapter config snapshots (generated from the adapter ConfigSchema manifest).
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

CREATE TABLE IF NOT EXISTS soroswap_pair_config (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    pool_type text GENERATED ALWAYS AS (payload->>'PoolType') STORED,
    wasm_hash text GENERATED ALWAYS AS (payload->>'WasmHash') STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE soroswap_pair_config ADD COLUMN IF NOT EXISTS pool_type text GENERATED ALWAYS AS (payload->>'PoolType') STORED;
ALTER TABLE soroswap_pair_config ADD COLUMN IF NOT EXISTS wasm_hash text GENERATED ALWAYS AS (payload->>'WasmHash') STORED;
CREATE INDEX IF NOT EXISTS soroswap_pair_config_reload ON soroswap_pair_config (entity_key, ledger DESC);

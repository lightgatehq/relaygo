-- 030 adapter config snapshots (generated from the adapter ConfigSchema manifest).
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

CREATE TABLE IF NOT EXISTS relay_contract_builds (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    protocol text GENERATED ALWAYS AS (payload->>'protocol') STORED,
    contract_id text GENERATED ALWAYS AS (payload->>'contract') STORED,
    executable text GENERATED ALWAYS AS (payload->>'executable') STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE relay_contract_builds ADD COLUMN IF NOT EXISTS protocol text GENERATED ALWAYS AS (payload->>'protocol') STORED;
ALTER TABLE relay_contract_builds ADD COLUMN IF NOT EXISTS contract_id text GENERATED ALWAYS AS (payload->>'contract') STORED;
ALTER TABLE relay_contract_builds ADD COLUMN IF NOT EXISTS executable text GENERATED ALWAYS AS (payload->>'executable') STORED;
CREATE INDEX IF NOT EXISTS relay_contract_builds_reload ON relay_contract_builds (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS relay_contract_builds_protocol ON relay_contract_builds (protocol);

CREATE TABLE IF NOT EXISTS relay_contract_exclusions (
    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    protocol text GENERATED ALWAYS AS (payload->>'protocol') STORED,
    contract_id text GENERATED ALWAYS AS (payload->>'contract') STORED,
    reason text GENERATED ALWAYS AS (payload->>'reason') STORED,
    PRIMARY KEY (entity_key, ledger)
);
ALTER TABLE relay_contract_exclusions ADD COLUMN IF NOT EXISTS protocol text GENERATED ALWAYS AS (payload->>'protocol') STORED;
ALTER TABLE relay_contract_exclusions ADD COLUMN IF NOT EXISTS contract_id text GENERATED ALWAYS AS (payload->>'contract') STORED;
ALTER TABLE relay_contract_exclusions ADD COLUMN IF NOT EXISTS reason text GENERATED ALWAYS AS (payload->>'reason') STORED;
CREATE INDEX IF NOT EXISTS relay_contract_exclusions_reload ON relay_contract_exclusions (entity_key, ledger DESC);
CREATE INDEX IF NOT EXISTS relay_contract_exclusions_protocol ON relay_contract_exclusions (protocol);

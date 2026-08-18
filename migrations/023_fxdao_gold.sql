-- 021 FXDAO gold: vault snapshots + current view. Snapshot-only surface.
--
-- FROZEN under docs/gold-ddl/CONTRACT.md: this file is copied
-- character-exactly into the streaming relay's migrations/ as
-- 023_fxdao_gold.sql. Never edit after the freeze — a missing column is a
-- numbered follow-up migration, not an edit here.
--
-- There is deliberately NO fxdao_activities table: the vaults contract emits
-- zero contract events by design (no publish call in its source), so an
-- activity feed would have to be synthesized from operations — excluded from
-- this surface. Vault state folds from contract_data deltas only. The
-- protocol's history is finished (last state-mutating write at ledger
-- 62,645,363); these tables hold that closed book, not a live feed.
--
-- Same grammar as 019/020: append-only snapshot hypertable, current state as
-- a view, quantity columns nullable with no default (absent-not-zero). USD
-- valuations are honest-null: they stay NULL unless the oracle price layout
-- is confirmed — collateral, debt and the contract-math ratio are the raw
-- served facts.
--
-- Idempotent (CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW /
-- create_hypertable if_not_exists) to match the glob+sort+Exec migration
-- runner, which re-Execs every file each run.

-- =============================================================================
-- fxdao_vault_snapshots -- one row per vault per fold write. A vault is
-- keyed by (owner address, denomination) on one vaults contract; a genuine
-- on-chain vault deletion writes a terminal status='closed' row.
-- =============================================================================

CREATE TABLE IF NOT EXISTS fxdao_vault_snapshots (
    time             TIMESTAMPTZ NOT NULL,
    address          TEXT NOT NULL,
    protocol         TEXT NOT NULL,
    contract         TEXT NOT NULL,
    denomination     TEXT NOT NULL,
    -- The vault's on-chain sort index (u128 contract value), stored raw.
    vault_index      NUMERIC(40, 0),
    collateral       NUMERIC(40, 0),
    debt             NUMERIC(40, 0),
    -- deposit_ratio from the contract's own math
    -- (currency_rate * collateral / debt), raw u128 scale; NULL when the
    -- oracle rate needed to compute it is unavailable.
    ratio            NUMERIC(40, 0),
    collateral_usd   NUMERIC(40, 18),
    debt_usd         NUMERIC(40, 18),
    -- 'active' (vault entry live or archived-but-owned on-chain) or 'closed'
    -- (the entry was genuinely deleted this ledger or earlier). Never
    -- re-derived from amounts alone.
    status           TEXT NOT NULL,
    ledger           BIGINT NOT NULL,
    metadata         JSONB,
    CONSTRAINT fxdao_vault_status_vocabulary CHECK (
        status IN ('active', 'closed')
    )
);

SELECT create_hypertable('fxdao_vault_snapshots', 'time', if_not_exists => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS ux_fxdao_vault_snapshots_dedupe
    ON fxdao_vault_snapshots (time, ledger, address, contract, denomination);
CREATE INDEX IF NOT EXISTS idx_fxdao_vault_snapshots_lookup
    ON fxdao_vault_snapshots (address, contract, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_fxdao_vault_snapshots_denomination
    ON fxdao_vault_snapshots (denomination, ledger DESC);

-- =============================================================================
-- fxdao_vaults_current -- VIEW: the latest snapshot row per vault identity.
-- A deleted vault's terminal row is its status='closed' snapshot;
-- current-state is a projection, never a second write path.
-- =============================================================================

CREATE OR REPLACE VIEW fxdao_vaults_current AS
SELECT DISTINCT ON (address, contract, denomination)
    time,
    address,
    protocol,
    contract,
    denomination,
    vault_index,
    collateral,
    debt,
    ratio,
    collateral_usd,
    debt_usd,
    status,
    ledger,
    metadata
FROM fxdao_vault_snapshots
ORDER BY address, contract, denomination, ledger DESC;

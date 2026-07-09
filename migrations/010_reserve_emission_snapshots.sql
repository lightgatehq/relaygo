-- 010 blend_reserve_emission_snapshots -- per-reserve-side emission history.
--
-- Blend emissions are decoded into raw eps/expiration (relay#26): per pool,
-- per reserve asset, per side (supply=b-token / borrow=d-token). Twin of
-- blend_reserve_snapshots (migration 004/008) — same per-ledger,
-- change-only-write, DISTINCT ON current-view shape — keyed one level finer
-- (protocol, contract, asset_id, side) since a reserve's two sides emit
-- independently and a side with no active on-chain config never gets a row
-- (absent, never a fabricated eps=0).
--
-- emission_apy is nullable and, for now, always NULL: deriving it needs the
-- emitted token's USD price, which no feed in this system provides yet. The
-- column exists so a future price feed can populate it without a migration.
--
-- Idempotent (CREATE ... IF NOT EXISTS) to match the glob+sort+Exec runner.

CREATE TABLE IF NOT EXISTS blend_reserve_emission_snapshots (
    observed_at   TIMESTAMPTZ     NOT NULL,
    protocol      TEXT            NOT NULL,
    contract      TEXT            NOT NULL,
    asset_id      TEXT            NOT NULL,
    side          TEXT            NOT NULL CHECK (side IN ('supply', 'borrow')),
    eps           NUMERIC(40, 0),
    expiration    TIMESTAMPTZ,
    emission_apy  NUMERIC(12, 8),
    metadata      JSONB,
    ledger        BIGINT          NOT NULL,
    PRIMARY KEY (protocol, contract, asset_id, side, ledger)
);

CREATE INDEX IF NOT EXISTS idx_blend_reserve_emission_snapshots_lookup
    ON blend_reserve_emission_snapshots (protocol, contract, asset_id, side, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_blend_reserve_emission_snapshots_observed_at
    ON blend_reserve_emission_snapshots (protocol, observed_at DESC);

CREATE OR REPLACE VIEW blend_reserve_emission_snapshots_current AS
SELECT DISTINCT ON (protocol, contract, asset_id, side)
    protocol,
    contract,
    asset_id,
    side,
    eps,
    expiration,
    emission_apy,
    metadata,
    ledger,
    observed_at
FROM blend_reserve_emission_snapshots
ORDER BY protocol, contract, asset_id, side, ledger DESC;

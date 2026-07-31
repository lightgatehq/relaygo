-- 018 blend_user_emission_snapshots -- per-user emission accrual history (relay#26).
--
-- lidapters v0.11.0 surfaces the pool's UserEmis(UserReserveKey) entries as
-- TransformOutput.UserEmissions: one entry per (address, pool, reserve token)
-- carrying the user's checkpointed unclaimed BLND (accrued) and last accrued
-- emission index (14-dp raw). This table is the gold fold of that surface —
-- the per-user twin of blend_reserve_emission_snapshots (migration 010): same
-- per-ledger, change-only-write, DISTINCT ON current-view shape, keyed by the
-- raw reserve_token_id (res_token_id = reserve_index*2 + side), which is
-- always present on-chain even when the pool's reserve list cannot yet
-- resolve it to an asset.
--
-- asset_id is nullable: the adapter resolves it from the pool's reserve list
-- when known and leaves it "" (NULL here) when unresolvable — never guessed.
-- emission_index / accrued are decoded chain state verbatim; an absent
-- on-chain entry produces no row at all, never a zero-filled one.
--
-- Idempotent (CREATE ... IF NOT EXISTS) to match the glob+sort+Exec runner.

CREATE TABLE IF NOT EXISTS blend_user_emission_snapshots (
    observed_at       TIMESTAMPTZ     NOT NULL,
    address           TEXT            NOT NULL,
    protocol          TEXT            NOT NULL,
    contract          TEXT            NOT NULL,  -- the pool
    reserve_token_id  INT             NOT NULL,  -- raw res_token_id (reserve_index*2 + side)
    asset_id          TEXT,                      -- NULL when unresolvable, never guessed
    side              TEXT            NOT NULL CHECK (side IN ('supply', 'borrow')),
    emission_index    NUMERIC(40, 0),
    accrued           NUMERIC(40, 0),
    metadata          JSONB,
    ledger            BIGINT          NOT NULL,
    PRIMARY KEY (address, protocol, contract, reserve_token_id, ledger)
);

CREATE INDEX IF NOT EXISTS idx_blend_user_emission_snapshots_lookup
    ON blend_user_emission_snapshots (address, protocol, contract, reserve_token_id, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_blend_user_emission_snapshots_pool
    ON blend_user_emission_snapshots (protocol, contract, ledger DESC);

CREATE OR REPLACE VIEW blend_user_emission_snapshots_current AS
SELECT DISTINCT ON (address, protocol, contract, reserve_token_id)
    address,
    protocol,
    contract,
    reserve_token_id,
    asset_id,
    side,
    emission_index,
    accrued,
    metadata,
    ledger,
    observed_at
FROM blend_user_emission_snapshots
ORDER BY address, protocol, contract, reserve_token_id, ledger DESC;

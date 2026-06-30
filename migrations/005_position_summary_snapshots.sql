-- 005 position summary snapshots: the per-account valuation/health snapshot.
--
-- position_summaries (the per-account roll-up: health factor, deposited/borrowed
-- USD, borrow limit, liquidation price) is the third valued gold entity, but it
-- was the only one without a per-ledger snapshot twin and a current view. This
-- migration adds them, matching the reserve_snapshots / position_snapshots grain:
--
--   * position_summary_snapshots -- one row per (address, protocol, ledger).
--       A PLAIN table, not a hypertable: observed_at (ledger close time) is OUT
--       of the primary key, so the row a fold produces depends only on the ledger
--       range and the code version -- there is no time-in-key latent time.Now()
--       determinism trap, and re-folding the same ledger is byte-identical.
--   * position_summary_snapshots_current -- "current" is the latest ledger per
--       account, served as a DISTINCT ON view over the snapshot history (never a
--       separately-upserted table) so the read path stays deterministic.
--
-- Idempotent (CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW) to match the
-- glob+sort+Exec migration runner, which re-Execs every file each run.

-- =============================================================================
-- position_summary_snapshots -- per-ledger per-account valuation/health history
-- =============================================================================
-- Columns mirror the live position_summaries roll-up PLUS observed_at (ledger
-- close time, never in the key). PK (address, protocol, ledger) -> plain grain.

CREATE TABLE IF NOT EXISTS position_summary_snapshots (
    observed_at                TIMESTAMPTZ NOT NULL,
    address                    TEXT NOT NULL,
    protocol                   TEXT NOT NULL,
    deposited_usd              NUMERIC(40,18) NOT NULL,
    borrowed_usd               NUMERIC(40,18) NOT NULL,
    effective_collateral_usd   NUMERIC(40,18) NOT NULL,
    effective_liability_usd    NUMERIC(40,18) NOT NULL,
    net_apy                    NUMERIC(12,8) NOT NULL,
    net_apy_weight_usd         NUMERIC(40,18) NOT NULL,
    health_factor              NUMERIC(12,8),
    borrow_limit_pct           NUMERIC(12,8),
    borrow_cap_usd             NUMERIC(40,18),
    liquidation_price          NUMERIC(40,18),
    metadata                   JSONB,
    ledger                     BIGINT NOT NULL,
    PRIMARY KEY (address, protocol, ledger)
);

-- The lookup index matches the current view's DISTINCT ON / ORDER BY so the
-- latest-per-account read is an index SkipScan, not a full sort.
CREATE INDEX IF NOT EXISTS idx_position_summary_snapshots_lookup
    ON position_summary_snapshots (address, protocol, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_position_summary_snapshots_observed_at
    ON position_summary_snapshots (protocol, observed_at DESC);

CREATE OR REPLACE VIEW position_summary_snapshots_current AS
SELECT DISTINCT ON (address, protocol) *
FROM position_summary_snapshots
ORDER BY address, protocol, ledger DESC;

-- =============================================================================
-- Relax the position_snapshots 90-day retention (migration 002)
-- =============================================================================
-- position_snapshots now backs the position_snapshots_current view (migration
-- 004). A time-truncating retention policy can drop the last snapshot of a key
-- that has not changed in 90 days, and the current view would then silently lose
-- that account -- "current" is whatever survives, not the true latest. Remove the
-- policy so a current-backing snapshot table is never time-truncated. With the
-- writers emitting a snapshot only when a key's state changes, growth stays
-- bounded without retention; aged-chunk compression is the mainnet-scale answer.

SELECT remove_retention_policy('position_snapshots', if_exists => TRUE);

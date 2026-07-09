-- 010 blend_backstop_snapshots -- per-ledger pool-level backstop total (relay#25).
--
-- Column-for-column the pool-level twin of blend_reserve_snapshots (migration
-- 004/008): one row per (protocol, contract, ledger), contract being the POOL
-- the backstop protects (not the backstop contract itself, which rides in its
-- own column). Backs a DISTINCT ON current view, same T2-7 grain as every other
-- snapshot table: observed_at stays OUT of the key so the append is
-- deterministic = f(ledger_range, code_version), no time.Now() dependency.
--
-- This is the AGGREGATE across every depositor (total LP shares/tokens, the
-- aggregate shares queued for withdrawal) — never a substitute for a user's own
-- backstop deposit, which already rides on blend_position_snapshots with
-- position_type = 'backstop'. usd_value is nullable: LP-token pricing
-- (BLND/USDC component + oracle price) is not wired yet, so it stays NULL
-- rather than a fabricated zero, same rule as every other valued gold column.
--
-- Idempotent (CREATE ... IF NOT EXISTS) to match the glob+sort+Exec runner.

CREATE TABLE IF NOT EXISTS blend_backstop_snapshots (
    observed_at        TIMESTAMPTZ     NOT NULL,
    protocol           TEXT            NOT NULL,
    contract           TEXT            NOT NULL,  -- the pool this backstop protects
    backstop_contract  TEXT            NOT NULL,
    shares             NUMERIC(40, 0),
    lp_tokens          NUMERIC(40, 0),
    q4w_shares         NUMERIC(40, 0),
    q4w_pct            NUMERIC(20, 10),
    blnd_amount        NUMERIC(40, 0),
    usdc_amount        NUMERIC(40, 0),
    usd_value          NUMERIC(40, 18),
    metadata           JSONB,
    ledger             BIGINT          NOT NULL,
    PRIMARY KEY (protocol, contract, ledger)
);

CREATE INDEX IF NOT EXISTS idx_blend_backstop_snapshots_lookup
    ON blend_backstop_snapshots (protocol, contract, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_blend_backstop_snapshots_observed_at
    ON blend_backstop_snapshots (protocol, observed_at DESC);

CREATE OR REPLACE VIEW blend_backstop_snapshots_current AS
SELECT DISTINCT ON (protocol, contract)
    protocol,
    contract,
    backstop_contract,
    shares,
    lp_tokens,
    q4w_shares,
    q4w_pct,
    blnd_amount,
    usdc_amount,
    usd_value,
    metadata,
    ledger,
    observed_at
FROM blend_backstop_snapshots
ORDER BY protocol, contract, ledger DESC;

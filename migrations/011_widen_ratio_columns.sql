-- 011 widen unbounded-ratio columns: NUMERIC(12,8) -> NUMERIC (no typmod).
--
-- WHY: position_summary_snapshots.health_factor was NUMERIC(12,8) — max
-- 9,999.99999999 — but the fold's health factor is effective_collateral /
-- effective_liability, truncated to 18 dp and UNCAPPED (lidapters
-- blend/math.go): the first dust-liability position (tiny borrow against real
-- collateral) produces HF >= 10^4 and the persist dies with `numeric field
-- overflow (SQLSTATE 22003)`. Measured, twice on testnet (ledger 151,878,
-- both reruns) and once on mainnet (cursor 56,721,239) — a deterministic
-- fold-killer, not an edge case.
--
-- WHY plain NUMERIC and not NUMERIC(20,8): every column below is a ratio
-- whose denominator the chain lets approach zero, so ANY precision bound is
-- an invented cap the same dust math can pierce (a 10^-14-USD effective
-- liability under 10^6 USD collateral is ~10^20). Unconstrained NUMERIC
-- cannot overflow; values stay exactly what the fold emits — no clamping, no
-- invented semantics. Dropping the typmod is binary-coercible, so the ALTERs
-- are catalog-only (no table rewrite), safe online.
--
-- NOT widened, deliberately:
--   c_factor / l_factor          -- ResConfig u32 / 1e7: encoding-bounded <= 429.5
--   q4w_pct                      -- share-of-shares, protocol-bounded <= 1 (already NUMERIC(20,10))
--   b_rate / d_rate / *_usd / caps -- already NUMERIC(40,*)
--
-- Idempotent for the apply-every-file migrate loop: each ALTER runs only while
-- the column still carries a typmod (numeric_precision IS NOT NULL). The
-- *_current views over these tables block ALTER TYPE, so they are dropped
-- first and recreated VERBATIM from their defining migrations (005/008/010) —
-- which also re-CREATE OR REPLACE them ahead of this file on every rerun.

DROP VIEW IF EXISTS position_summary_snapshots_current;
DROP VIEW IF EXISTS blend_position_snapshots_current;
DROP VIEW IF EXISTS blend_reserve_snapshots_current;
DROP VIEW IF EXISTS blend_reserve_emission_snapshots_current;

DO $$
DECLARE
    col RECORD;
BEGIN
    FOR col IN
        SELECT * FROM (VALUES
            ('position_summary_snapshots',       'health_factor'),
            ('position_summary_snapshots',       'borrow_limit_pct'),
            ('position_summary_snapshots',       'net_apy'),
            ('blend_position_snapshots',         'apy'),
            ('blend_reserve_snapshots',          'utilization'),
            ('blend_reserve_snapshots',          'supply_apy'),
            ('blend_reserve_snapshots',          'borrow_apy'),
            ('blend_reserve_emission_snapshots', 'emission_apy')
        ) AS t(table_name, column_name)
    LOOP
        IF EXISTS (
            SELECT 1 FROM information_schema.columns c
            WHERE c.table_schema = 'public'
              AND c.table_name   = col.table_name
              AND c.column_name  = col.column_name
              AND c.numeric_precision IS NOT NULL
        ) THEN
            EXECUTE format('ALTER TABLE %I ALTER COLUMN %I TYPE NUMERIC', col.table_name, col.column_name);
        END IF;
    END LOOP;
END $$;

-- Recreate the dropped views exactly as their defining migrations do
-- (005_position_summary_snapshots.sql, 008_blend_prefix_and_discovery.sql,
-- 010_reserve_emission_snapshots.sql).

CREATE OR REPLACE VIEW position_summary_snapshots_current AS
SELECT DISTINCT ON (address, protocol) *
FROM position_summary_snapshots
ORDER BY address, protocol, ledger DESC;

CREATE OR REPLACE VIEW blend_position_snapshots_current AS
SELECT DISTINCT ON (address, protocol, contract, asset_id, position_type)
    address,
    protocol,
    contract,
    asset_id,
    position_type,
    share_amount,
    asset_amount,
    usd_value,
    apy,
    ledger,
    time,
    metadata
FROM blend_position_snapshots
ORDER BY address, protocol, contract, asset_id, position_type, ledger DESC;

CREATE OR REPLACE VIEW blend_reserve_snapshots_current AS
SELECT DISTINCT ON (protocol, contract, asset_id)
    protocol,
    contract,
    asset_id,
    total_supplied,
    total_borrowed,
    utilization,
    supply_apy,
    borrow_apy,
    supply_cap,
    borrow_cap,
    c_factor,
    l_factor,
    b_rate,
    d_rate,
    oracle_contract,
    reserve_config,
    metadata,
    ledger,
    observed_at
FROM blend_reserve_snapshots
ORDER BY protocol, contract, asset_id, ledger DESC;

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
    observed_at,
    emission_index,
    emission_last_time
FROM blend_reserve_emission_snapshots
ORDER BY protocol, contract, asset_id, side, ledger DESC;

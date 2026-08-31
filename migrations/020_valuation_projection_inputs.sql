-- 020_valuation_projection_inputs.sql — V1-09 additive valuation semantics
-- (relay#60; packet D-05/D-09/D-13/D-16).
--
-- Two additive changes, no repurposed columns, no backfill of old rows:
--
-- 1. relay_fold_freshness.last_indexed_at: the committed ledger CLOSE
--    TIMESTAMP of last_indexed_ledger, written atomically with the gold
--    batch's cursor advance (inside PersistLedgersBounded's transaction, not
--    the coverage ticker's wall-clock path). It is the only timestamp the
--    read-time liability projection may target (D-05): chain-derived,
--    reproducible, never wall clock. NULL on rows committed before this
--    migration — honestly absent, not backfilled with a write time.
--
-- 2. blend_reserve_snapshots.accrual_last_time: ResData.last_time (the
--    reserve's interest-accrual checkpoint, unix seconds) promoted from the
--    metadata JSON blob to a first-class exact column. Together with the
--    existing d_rate/b_rate/reserve_config columns it is the full input set
--    Blend's Reserve::load recurrence needs at read time. The change-only
--    writer includes it in the comparison set, so a pure accrual checkpoint
--    lands a row even when no other economic column moved. NULL means
--    absent-on-chain (or pre-020 vintage) — never 0 (D-09). The frozen
--    _current view is untouched (see the note at the view below); the
--    projection surface is the additive blend_reserve_accrual_current view.

ALTER TABLE relay_fold_freshness
    ADD COLUMN IF NOT EXISTS last_indexed_at TIMESTAMPTZ;

ALTER TABLE blend_reserve_snapshots
    ADD COLUMN IF NOT EXISTS accrual_last_time BIGINT;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'blend_reserve_snapshots'
          AND column_name = 'accrual_last_time'
          AND data_type <> 'bigint'
    ) THEN
        RAISE EXCEPTION 'blend_reserve_snapshots.accrual_last_time exists with a non-BIGINT type';
    END IF;
END $$;

-- The pre-existing blend_reserve_snapshots_current view is deliberately NOT
-- recreated: every historical migration re-Execs on each migrate run, and any
-- view column added to it here would make the older CREATE OR REPLACE VIEWs
-- (008/011, which lack the column) fail on re-apply by "dropping" it. D-13's
-- additive posture instead gives the projection surface its own view; old
-- readers of the frozen view see zero change.
CREATE OR REPLACE VIEW blend_reserve_accrual_current AS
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
    accrual_last_time,
    oracle_contract,
    reserve_config,
    metadata,
    ledger,
    observed_at
FROM blend_reserve_snapshots
ORDER BY protocol, contract, asset_id, ledger DESC;

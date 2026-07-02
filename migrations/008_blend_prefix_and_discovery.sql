-- 008 blend-prefix the Blend gold snapshot surface + generalize discovery.
--
-- Multi-protocol foundation (Wave 2/3): the three Blend-scoped gold tables and
-- their current views take a blend_ prefix so a second protocol's tables can sit
-- beside them, and the Blend-specific discovered-contracts registry becomes the
-- protocol-agnostic discovered_contracts with a ratification audit trail
-- (protocol, ratified_by, ratified_at). position_summary_snapshots(_current)
-- stays UNRENAMED — the Orion read side was renamed against the 3-table scope.
--
-- RENAME semantics: indexes, the Timescale hypertable machinery (chunks,
-- retention policy) and view bindings all follow the renamed relation by OID, so
-- history/data are untouched. This file only renames + adds columns; the code
-- that writes/reads the new names ships in the same wave.
--
-- Idempotent to match the glob+sort+Exec migration runner, which re-Execs every
-- file each run. Renames are guarded on "old exists AND new does not". Because a
-- re-run also re-Execs migrations 001/002/004 (which recreate the OLD names as
-- empty strays once the real tables are renamed), this file additionally drops a
-- stray old-name view unconditionally (views hold no data) and a stray old-name
-- table only when it is EMPTY — a populated old-name table is never dropped.

-- =============================================================================
-- discovered_contracts -- protocol-agnostic discovery registry + ratification
-- =============================================================================

DO $$
BEGIN
    IF to_regclass('relay_blend_discovered_contracts') IS NOT NULL
       AND to_regclass('discovered_contracts') IS NULL THEN
        ALTER TABLE relay_blend_discovered_contracts RENAME TO discovered_contracts;
    END IF;
END $$;

-- The emptiness check is a NESTED IF on purpose: PL/pgSQL plans the whole IF
-- expression before evaluating it, so referencing the old-name table in the
-- same expression as its to_regclass guard fails with 42P01 once the table is
-- gone. The inner statement is only planned when the outer guard passes.
DO $$
BEGIN
    IF to_regclass('discovered_contracts') IS NOT NULL
       AND to_regclass('relay_blend_discovered_contracts') IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM relay_blend_discovered_contracts LIMIT 1) THEN
            DROP TABLE relay_blend_discovered_contracts;
        END IF;
    END IF;
END $$;

ALTER TABLE discovered_contracts ADD COLUMN IF NOT EXISTS protocol TEXT NOT NULL DEFAULT 'blend';
ALTER TABLE discovered_contracts ADD COLUMN IF NOT EXISTS ratified_by TEXT;
ALTER TABLE discovered_contracts ADD COLUMN IF NOT EXISTS ratified_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_discovered_contracts_protocol_live
    ON discovered_contracts (protocol, live, last_seen_ledger DESC);

-- =============================================================================
-- blend_ prefix -- tables first (views follow their base tables by OID)
-- =============================================================================

DO $$
BEGIN
    IF to_regclass('activities') IS NOT NULL
       AND to_regclass('blend_activities') IS NULL THEN
        ALTER TABLE activities RENAME TO blend_activities;
    END IF;
END $$;

DO $$
BEGIN
    IF to_regclass('position_snapshots') IS NOT NULL
       AND to_regclass('blend_position_snapshots') IS NULL THEN
        -- TimescaleDB hypertable parent; chunks and the retention policy follow.
        ALTER TABLE position_snapshots RENAME TO blend_position_snapshots;
    END IF;
END $$;

DO $$
BEGIN
    IF to_regclass('reserve_snapshots') IS NOT NULL
       AND to_regclass('blend_reserve_snapshots') IS NULL THEN
        ALTER TABLE reserve_snapshots RENAME TO blend_reserve_snapshots;
    END IF;
END $$;

-- =============================================================================
-- blend_ prefix -- the two DISTINCT ON current views (migration 004)
-- =============================================================================
-- Recreated under the new name rather than ALTER VIEW ... RENAME'd: a re-Exec'd
-- migration 004 recreates the OLD-name view bound to a recreated stray OLD-name
-- table, and renaming that stray would produce a blend_-named view reading the
-- wrong (empty) table. Views hold no data, so drop-old + CREATE OR REPLACE-new
-- (the exact 004 definition, re-based onto the renamed tables) converges to the
-- same end state on every run.

DROP VIEW IF EXISTS position_snapshots_current;
DROP VIEW IF EXISTS reserve_snapshots_current;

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

-- =============================================================================
-- re-run stray cleanup -- old-name TABLES recreated by re-Exec'd 001/004.
-- (Old-name views are already dropped unconditionally above.)
-- =============================================================================

-- Same nested-IF shape as the discovered_contracts stray drop above (plan-time
-- 42P01 avoidance): the emptiness probe only plans when the stray exists.
DO $$
BEGIN
    IF to_regclass('blend_activities') IS NOT NULL
       AND to_regclass('activities') IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM activities LIMIT 1) THEN
            DROP TABLE activities;
        END IF;
    END IF;
    IF to_regclass('blend_position_snapshots') IS NOT NULL
       AND to_regclass('position_snapshots') IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM position_snapshots LIMIT 1) THEN
            DROP TABLE position_snapshots;
        END IF;
    END IF;
    IF to_regclass('blend_reserve_snapshots') IS NOT NULL
       AND to_regclass('reserve_snapshots') IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM reserve_snapshots LIMIT 1) THEN
            DROP TABLE reserve_snapshots;
        END IF;
    END IF;
END $$;

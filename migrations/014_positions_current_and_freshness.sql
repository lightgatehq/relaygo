-- 014: split current from history (dirty-set emission, Refs the tombstone/
-- dirty-emission handoff) + fold freshness metadata.
--
-- Dirty-set emission (a folded ledger now writes only the (address, pool)
-- pairs lidapters' per-ledger dirty set reports touched, not every user in
-- state) means a plain DISTINCT ON scan over the append-only
-- blend_position_snapshots hypertable is no longer a cheap "this ledger's
-- current row" read at mainnet scale — it is a scan back across however many
-- ledgers since a quiet key last moved. blend_positions_current is a real,
-- point-lookup-keyed current-state table, replacing that scan; each row is
-- replaced atomically per (address, contract) in one statement (an upsert for
-- a dirty UPSERT pair, a close for a dirty REMOVAL pair — never both in the
-- same statement for the same key).
--
-- blend_position_snapshots is UNCHANGED and stays the append-only history —
-- a genuine removal still gets a zero-amount, status=closed tombstone row
-- there (same table, same change-only writer), it just also flips the
-- current-state row.
--
-- blend_position_snapshots_current is repointed from the DISTINCT-ON-over-
-- history view to blend_positions_current, under the SAME view name, so
-- orion-api's existing unconditional SQL against it needs no change.
--
-- Idempotent (CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW) to match the
-- glob+sort+Exec migration runner, which re-Execs every file each run.

-- =============================================================================
-- blend_positions_current -- one row per (address, protocol, contract,
-- asset_id, position_type), replaced atomically per user+pool
-- =============================================================================

CREATE TABLE IF NOT EXISTS blend_positions_current (
    address           TEXT NOT NULL,
    protocol          TEXT NOT NULL,
    contract          TEXT NOT NULL,
    asset_id          TEXT NOT NULL,
    position_type     position_type NOT NULL,
    share_amount      NUMERIC(40, 0) NOT NULL DEFAULT 0,
    asset_amount      NUMERIC(40, 0) NOT NULL DEFAULT 0,
    usd_value         NUMERIC(40, 18),
    -- apy: bare NUMERIC (no typmod), matching migration 011's widening of
    -- blend_position_snapshots.apy -- an uncapped ratio (see 011's rationale).
    apy               NUMERIC,
    -- status: 'active' (still on-chain, including an archived/TTL-lapsed
    -- dormant holding -- see the `archived` column) or 'closed' (a genuine
    -- on-chain removal this ledger or an earlier one). NEVER re-derived from
    -- amounts alone: a legitimately zero-balance active position (e.g. a
    -- fully-repaid liability whose Positions entry the pool has not yet
    -- pruned) must not read as closed.
    status            TEXT NOT NULL DEFAULT 'active',
    -- archived mirrors blend/contracts.UserReservePosition.Archived: a TTL
    -- lapse or network eviction (CAP-0062), restorable, still on-chain owned.
    -- NOT a removal -- archived rows stay status='active' (spec item 5).
    archived           BOOLEAN NOT NULL DEFAULT FALSE,
    closed_at_ledger  BIGINT,
    ledger            BIGINT NOT NULL,
    metadata          JSONB,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, protocol, contract, asset_id, position_type),
    CONSTRAINT blend_positions_current_status CHECK (status IN ('active', 'closed'))
);

CREATE INDEX IF NOT EXISTS idx_blend_positions_current_address
    ON blend_positions_current (address);
CREATE INDEX IF NOT EXISTS idx_blend_positions_current_protocol
    ON blend_positions_current (protocol, address);
CREATE INDEX IF NOT EXISTS idx_blend_positions_current_contract
    ON blend_positions_current (protocol, contract, address);

-- =============================================================================
-- blend_position_snapshots_current -- view name PRESERVED, repointed
-- =============================================================================
-- Same column shape (plus a literal `time` alias so a caller reading the
-- append-only view's `time` column keeps compiling); rows are now sourced
-- from blend_positions_current, not a DISTINCT ON over history.

DROP VIEW IF EXISTS blend_position_snapshots_current;

CREATE VIEW blend_position_snapshots_current AS
SELECT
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
    updated_at AS time,
    metadata
FROM blend_positions_current;

-- =============================================================================
-- relay_fold_freshness -- last_indexed_ledger / chain_tip_ledger / lag
-- =============================================================================
-- Written every coverage-refresh tick (watchCoverage's ticker; see
-- service.go's refreshCoverage), so the API can derive seconds_behind_network
-- from ledger lag instead of a row's updated_at, which drifts with fold
-- throughput rather than tracking the chain.

CREATE TABLE IF NOT EXISTS relay_fold_freshness (
    cursor_name         TEXT PRIMARY KEY,
    last_indexed_ledger BIGINT NOT NULL,
    chain_tip_ledger    BIGINT,
    ledger_lag          BIGINT,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

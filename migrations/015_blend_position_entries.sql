-- 015: blend_position_entries — entry-write enrollment registry (Refs #81).
--
-- Gold visibility for position holders was leg-driven: a wallet only ever
-- appeared in the served tables through the per-(asset, position_type) legs
-- its Positions entry decodes to. A holder whose entry nets to EMPTY maps at
-- every ledger close (flash/arb-style integrators) yields zero legs, so it
-- never surfaced anywhere — 19 on-chain Positions holders with zero gold rows.
-- This table is the ENTRY-WRITE enrollment surface: one row per
-- (address, protocol, pool contract) whose Positions ledger entry has ever
-- been written, fed from the fold's per-ledger dirty set regardless of whether
-- the entry decodes to any legs.
--
-- status is the entry's last adjudicated disposition:
--   'live'     — entry present on-chain (possibly with empty maps)
--   'archived' — entry went not-live via TTL lapse or network eviction
--                (CAP-0062); restorable, still owned — NOT closed. Status is
--                adjudicated from on-ledger changes, so a TTL that lapses
--                with no subsequent write reads 'live' until the network's
--                eviction of the entry is observed.
--   'removed'  — entry explicitly deleted on-chain (LEDGER_ENTRY_REMOVED)
-- Rows are never deleted: 'removed' is a status, so history stays queryable
-- and a re-created entry flips back to 'live' with first_seen_ledger kept.
--
-- Plain table, not a hypertable: ~38k rows of current state, not time-series.
-- Idempotent (IF NOT EXISTS) to match the glob+sort+Exec migration runner.

CREATE TABLE IF NOT EXISTS blend_position_entries (
    address           TEXT NOT NULL,
    protocol          TEXT NOT NULL,
    contract          TEXT NOT NULL,          -- pool contract
    first_seen_ledger BIGINT NOT NULL,
    last_write_ledger BIGINT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('live', 'archived', 'removed')),
    status_ledger     BIGINT NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (address, protocol, contract)
);

CREATE INDEX IF NOT EXISTS idx_blend_position_entries_status
    ON blend_position_entries (protocol, status);

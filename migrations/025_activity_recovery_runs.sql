-- 025 dedicated bookkeeping for bounded activity-only recovery (relay #99).
-- This metadata is intentionally separate from the live fold cursor and all
-- served read-model tables.

CREATE TABLE IF NOT EXISTS activity_recovery_runs (
    run_id TEXT PRIMARY KEY,
    cursor_name TEXT NOT NULL,
    start_ledger BIGINT NOT NULL,
    end_ledger BIGINT NOT NULL,
    source TEXT NOT NULL,
    code_sha TEXT NOT NULL,
    manifest JSONB NOT NULL,
    report JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (start_ledger > 0),
    CHECK (end_ledger >= start_ledger),
    CHECK (cursor_name LIKE 'activity_recovery_%')
);

CREATE TABLE IF NOT EXISTS activity_recovery_rows (
    run_id TEXT NOT NULL REFERENCES activity_recovery_runs(run_id) ON DELETE RESTRICT,
    tx_hash TEXT NOT NULL,
    event_index INTEGER NOT NULL,
    activity_timestamp TIMESTAMPTZ NOT NULL,
    row_hash TEXT NOT NULL,
    newly_inserted BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, tx_hash, event_index, activity_timestamp)
);

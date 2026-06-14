-- Follow-up retention policies for storage-heavy append-only tables.
--
-- position_snapshots is the only Timescale hypertable today. Keep raw snapshots
-- for 90 days by default; longer-term aggregation can be added separately.

SELECT add_retention_policy(
    'position_snapshots',
    INTERVAL '90 days',
    if_not_exists => TRUE
);

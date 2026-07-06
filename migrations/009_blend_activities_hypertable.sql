-- 009 blend_activities -> TimescaleDB hypertable (operator decision: queried
-- time-series gold tables become hypertables; blend_position_snapshots already
-- is one, from migration 001).
--
-- Scope is blend_activities ONLY:
--   * position_summary_snapshots stays a plain table (still deferred).
--   * transaction_decodes stays a plain table — it has no writer yet; hypertable
--     it when a writer lands.
--
-- TimescaleDB requires every UNIQUE/PRIMARY KEY index to include the
-- partitioning column, so hypertabling forces two pieces of constraint surgery
-- BEFORE create_hypertable:
--   * the upsert dedupe key UNIQUE (tx_hash, event_index) widens to
--     (tx_hash, event_index, timestamp). Semantically safe: a transaction exists
--     in exactly one ledger, and timestamp is that ledger's close time, so the
--     widened key identifies the same row set. (The synthetic status-change
--     activities encode their ledger in tx_hash, so they are ledger-bound too.)
--     The store's insertActivities ON CONFLICT target moves in the same wave.
--   * the bare BIGSERIAL PRIMARY KEY (id) widens to (id, timestamp). id stays
--     sequence-assigned (unique in practice); only the enforced key changes.
--
-- Chunk interval: the 7-day TimescaleDB default is deliberately LEFT in place
-- (testnet baseline). The mainnet baseline is 1 day, applied at mainnet
-- provisioning via set_chunk_time_interval (affects new chunks only) — network-
-- specific intervals are NOT baked into this migration.
--
-- Idempotent to match the glob+sort+Exec migration runner (every file re-Execs
-- each run). The constraint surgery is catalog-driven rather than name-guessing:
-- the unique constraint's backing index kept its pre-008 name
-- (activities_tx_hash_event_index_key) through the table rename, and re-Exec'd
-- 001 strays can leave suffixed variants, so constraints are found by their
-- column lists. blend_activities is guaranteed to exist here: 008 sorts first
-- and either renames activities or has already done so.

-- Widen the dedupe key: drop every UNIQUE constraint on exactly
-- (tx_hash, event_index), whatever it is named.
DO $$
DECLARE
    con record;
BEGIN
    FOR con IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = 'blend_activities'::regclass
          AND c.contype = 'u'
          AND (
              SELECT array_agg(a.attname::text ORDER BY k.ord)
              FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
              JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
          ) = ARRAY['tx_hash', 'event_index']
    LOOP
        EXECUTE format('ALTER TABLE blend_activities DROP CONSTRAINT %I', con.conname);
    END LOOP;
END $$;

-- Widen the primary key to include the partitioning column: (id) -> (id, timestamp).
DO $$
DECLARE
    pk record;
BEGIN
    SELECT c.conname,
           (
               SELECT array_agg(a.attname::text ORDER BY k.ord)
               FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
               JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
           ) AS cols
    INTO pk
    FROM pg_constraint c
    WHERE c.conrelid = 'blend_activities'::regclass
      AND c.contype = 'p';
    IF pk.conname IS NOT NULL AND NOT ('timestamp' = ANY (pk.cols)) THEN
        EXECUTE format('ALTER TABLE blend_activities DROP CONSTRAINT %I', pk.conname);
        ALTER TABLE blend_activities ADD PRIMARY KEY (id, "timestamp");
    END IF;
END $$;

-- The widened upsert dedupe key insertActivities' ON CONFLICT resolves against.
CREATE UNIQUE INDEX IF NOT EXISTS ux_blend_activities_tx_event_ts
    ON blend_activities (tx_hash, event_index, "timestamp");

-- migrate_data: the table has existing rows on any already-cutover gold.
SELECT create_hypertable('blend_activities', 'timestamp', migrate_data => true, if_not_exists => TRUE);

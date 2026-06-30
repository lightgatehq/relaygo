-- 004 read-model freeze (D-19): materialize the per-ledger reserve history and
-- create-empty the gold read-model tables Orion issues unconditional SQL against.
--
-- D-19 freeze-flavor, per table (why MATERIALIZE vs CREATE-EMPTY):
--   * reserve_snapshots      -> MATERIALIZE. The store already holds the same
--       []Reserve each ledger (carrying r.LedgerSeq); appending to PK
--       (protocol,contract,asset_id,ledger) is the reserve twin of
--       positions->position_snapshots. It becomes the 2nd per-ledger gold
--       table the T2-7/D-05 orphan-sweep manages. Plain table (not a
--       hypertable): observed_at is OUT of the key, so there is no time-in-key
--       latent time.Now() determinism trap (resolved T2-7 grain).
--   * protocol_tvl_buckets   -> CREATE-EMPTY. tvl_usd is USD valuation (T2-8,
--       deferred); no aggregate producer this sprint. Created empty (not
--       skipped) because PgProtocolsRepo.get_tvl issues unconditional SQL
--       against it (protocols.rs fetch_tvl_rows / tvl_last_indexed_ledger) ->
--       a missing table 500s /tvl; empty -> partial_result=true.
--   * protocol_cursor_bindings -> CREATE-EMPTY. Static (protocol,purpose)->
--       cursor_name binding, zero writers; rides with TVL. Same unconditional
--       read in tvl_last_indexed_ledger -> 500s if absent, degrades if empty.
--   * transaction_decodes    -> CREATE-EMPTY. As of PR #20 (084c6ae) /transactions
--       has a Pg reader (PgTransactionsRepo SELECTs ledger/succeeded/close_time
--       from it, repo/transactions.rs); a missing table 500s. Decoded-txn
--       population is deferred write-side work, so it is created empty (returns
--       empty/404, never 500). Columns mirror the orion_schema.sql SSOT.
--
-- Idempotent (CREATE ... IF NOT EXISTS) to match the glob+sort+Exec runner.

-- =============================================================================
-- reserve_snapshots -- per-ledger reserve history (MATERIALIZE)
-- =============================================================================
-- Column-for-column the live `reserves` table PLUS b_rate / d_rate (the rate
-- accumulators D-10 emits) and observed_at (ledger close time, never in the
-- key). PK (protocol, contract, asset_id, ledger) -> T2-7 plain grain.

CREATE TABLE IF NOT EXISTS reserve_snapshots (
    observed_at      TIMESTAMPTZ     NOT NULL,
    protocol         TEXT            NOT NULL,
    contract         TEXT            NOT NULL,
    asset_id         TEXT            NOT NULL,
    total_supplied   NUMERIC(40, 0),
    total_borrowed   NUMERIC(40, 0),
    utilization      NUMERIC(12, 8),
    supply_apy       NUMERIC(12, 8),
    borrow_apy       NUMERIC(12, 8),
    supply_cap       NUMERIC(40, 0),
    borrow_cap       NUMERIC(40, 0),
    c_factor         NUMERIC(12, 8),
    l_factor         NUMERIC(12, 8),
    b_rate           NUMERIC(40, 18),
    d_rate           NUMERIC(40, 18),
    oracle_contract  TEXT,
    reserve_config   JSONB,
    metadata         JSONB,
    ledger           BIGINT          NOT NULL,
    PRIMARY KEY (protocol, contract, asset_id, ledger)
);

CREATE INDEX IF NOT EXISTS idx_reserve_snapshots_lookup
    ON reserve_snapshots (protocol, contract, asset_id, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_reserve_snapshots_observed_at
    ON reserve_snapshots (protocol, observed_at DESC);

-- =============================================================================
-- protocol_tvl_buckets -- TVL time-buckets (CREATE-EMPTY, T2-8 deferred)
-- =============================================================================

CREATE TABLE IF NOT EXISTS protocol_tvl_buckets (
    protocol      TEXT            NOT NULL,
    resolution    TEXT            NOT NULL,   -- 1h, 1d, 1w, ...
    bucket_start  TIMESTAMPTZ     NOT NULL,
    tvl_usd       NUMERIC(40, 18) NOT NULL,
    ledger        BIGINT,
    source        TEXT            NOT NULL,
    partial       BOOLEAN         NOT NULL DEFAULT FALSE,
    metadata      JSONB,
    updated_at    TIMESTAMPTZ     NOT NULL DEFAULT now(),
    PRIMARY KEY (protocol, resolution, bucket_start)
);

CREATE INDEX IF NOT EXISTS idx_protocol_tvl_buckets_lookup
    ON protocol_tvl_buckets (protocol, resolution, bucket_start DESC);

CREATE INDEX IF NOT EXISTS idx_protocol_tvl_buckets_ledger
    ON protocol_tvl_buckets (protocol, ledger DESC);

-- =============================================================================
-- protocol_cursor_bindings -- static (protocol,purpose)->cursor (CREATE-EMPTY)
-- =============================================================================

CREATE TABLE IF NOT EXISTS protocol_cursor_bindings (
    protocol      TEXT  NOT NULL,
    purpose       TEXT  NOT NULL,   -- live_tail, backfill, storage_poll, oracle, tvl
    cursor_name   TEXT  NOT NULL,
    metadata      JSONB,
    PRIMARY KEY (protocol, purpose)
);

CREATE INDEX IF NOT EXISTS idx_protocol_cursor_bindings_cursor
    ON protocol_cursor_bindings (cursor_name);

-- =============================================================================
-- transaction_decodes -- curated tx read model (CREATE-EMPTY; SSOT columns)
-- =============================================================================
-- Mirrors orion.lightgate.xyz/docs/orion_schema.sql exactly so the gold guard
-- (plan VII) asserts migrated == SSOT. summary is nullable in the SSOT.

CREATE TABLE IF NOT EXISTS transaction_decodes (
    tx_hash     TEXT          PRIMARY KEY,
    ledger      BIGINT        NOT NULL,
    close_time  TIMESTAMPTZ   NOT NULL,
    succeeded   BOOLEAN       NOT NULL,
    protocols   JSONB         NOT NULL DEFAULT '[]'::jsonb,
    summary     TEXT,
    decoded_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    metadata    JSONB
);

CREATE INDEX IF NOT EXISTS idx_transaction_decodes_ledger
    ON transaction_decodes (ledger DESC);

-- =============================================================================
-- T2-7 current-state grain views -- DISTINCT ON (identity) ORDER BY ledger DESC
-- =============================================================================
-- The resolved T2-7 grain is plain (identity, ledger): the per-ledger snapshot
-- tables keep full history, and "current" is the latest ledger per identity,
-- exposed as a view (never a separately-upserted *_current table) so the read
-- path stays deterministic = f(ledger_range, code_version).

CREATE OR REPLACE VIEW reserve_snapshots_current AS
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
FROM reserve_snapshots
ORDER BY protocol, contract, asset_id, ledger DESC;

CREATE OR REPLACE VIEW position_snapshots_current AS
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
FROM position_snapshots
ORDER BY address, protocol, contract, asset_id, position_type, ledger DESC;

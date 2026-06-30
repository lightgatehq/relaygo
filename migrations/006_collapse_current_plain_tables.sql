-- 006 collapse the current-state plain tables: current is now a view over history.
--
-- Each valued gold entity (positions, reserves, per-account summaries) used to be
-- written twice: once into a plain current-state table and once into a per-ledger
-- snapshot table. That double-write is gone. "Current" is now served exclusively by
-- the DISTINCT ON views over the snapshot tables — position_snapshots_current and
-- reserve_snapshots_current (migration 004) and position_summary_snapshots_current
-- (migration 005) — so the read path is the latest ledger per identity, derived
-- from history, never a separately-upserted table that can drift from its snapshots.
--
-- This migration retires the now-redundant plain tables. The current views read
-- from the *_snapshots tables, not these plain tables, so dropping them leaves the
-- views intact. The drop is a bare DROP (no CASCADE): if any unexpected dependency
-- still points at a plain table the migration fails loudly instead of silently
-- cascading away a dependent object.
--
-- Idempotent (DROP ... IF EXISTS) to match the glob+sort+Exec migration runner,
-- which re-Execs every file each run.

DROP TABLE IF EXISTS positions;
DROP TABLE IF EXISTS reserves;
DROP TABLE IF EXISTS position_summaries;

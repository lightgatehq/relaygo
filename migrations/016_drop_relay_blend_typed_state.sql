-- 016 drop the typed Blend state tables: dead schema with no writer or reader.
--
-- The six relay_blend_typed_* tables (migration 003) backed a cross-binary
-- state-sync path: a separate writer serialized typed pool/reserve/position
-- state into them and the relay hydrated back out of them across process
-- boundaries. That path was removed when state folding moved in-process, taking
-- the writer and the reader with it. Since then nothing in the tree references
-- these tables, and in a full-range mainnet gold database every one of them is
-- empty. They are pure residue.
--
-- This mirrors migration 006, which retired the earlier plain current-state
-- tables once their writers were gone. The drop is a bare DROP (no CASCADE): if
-- any unexpected dependency still points at one of these tables the migration
-- fails loudly rather than silently cascading away a dependent object. Each
-- table's indexes are dropped with it.
--
-- Idempotent (DROP ... IF EXISTS) to match the glob+sort+Exec migration runner,
-- which re-Execs every file each run.

DROP TABLE IF EXISTS relay_blend_typed_deltas;
DROP TABLE IF EXISTS relay_blend_typed_backstop_positions;
DROP TABLE IF EXISTS relay_blend_typed_backstop_pools;
DROP TABLE IF EXISTS relay_blend_typed_user_positions;
DROP TABLE IF EXISTS relay_blend_typed_reserves;
DROP TABLE IF EXISTS relay_blend_typed_pools;

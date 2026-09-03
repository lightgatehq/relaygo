-- 027 drop the five blend state-sync tables: dead schema with no writer,
-- no reader, and no deployment.
--
-- These date from migration 001 and backed the cross-binary state-sync path: a
-- separate lightgate-blend-state-sync binary replayed raw_meta, mirrored Soroban
-- contract-data changes into relay_blend_contract_data_entries, and wrote pool
-- state into relay_blend_state_snapshots, from which the relay hydrated across a
-- process boundary. That path was removed when state folding moved in-process,
-- taking both the writer and the reader with it — the same removal migration 016
-- already recorded for the typed-state tables it left behind.
--
-- This is the second half of that cleanup. Nothing in the tree references these
-- five: no Go code, and the only remaining mentions were prose in
-- relay_control_flow.md describing the retired path as though it were still an
-- operational requirement (corrected alongside this migration).
--
-- Serving gold does not have them. They were dropped from it directly on
-- 2026-08-30 as part of a serving-schema prune, which the migration set was
-- never updated to reflect — so a database provisioned from these migrations
-- built five tables that production had deliberately removed. Dropping them here
-- makes the migrations agree with the deployment rather than the other way
-- round.
--
-- Dropping rather than editing migration 001: an applied migration is a
-- historical record, and rewriting one leaves already-migrated databases holding
-- tables no later migration accounts for. Migration 016 set this precedent.
--
-- IF EXISTS throughout, so this is a no-op on a database that already lacks
-- them (serving gold) and idempotent under the re-run-every-file runner.

DROP TABLE IF EXISTS relay_blend_state_fixtures;
DROP TABLE IF EXISTS relay_blend_state_snapshots;
DROP TABLE IF EXISTS relay_blend_state_sync_checkpoints;
DROP TABLE IF EXISTS relay_blend_state_sync_failures;
DROP TABLE IF EXISTS relay_blend_contract_data_entries;

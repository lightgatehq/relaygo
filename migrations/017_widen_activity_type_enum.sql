-- 017 widen the activity_type enum to the exact on-chain contract event names.
--
-- The activity feed classified every contract event through a narrow substring
-- keyword matcher, so real Blend event names that matched no keyword
-- (fill_auction, new_auction, delete_auction, reserve_emission_update,
-- gulp_emissions, gulp, set_admin, update_pool, defaulted_debt, ...) were
-- silently quarantined before reaching blend_activities — liquidations, which
-- surface on-chain as fill_auction, never appeared in history (#65). The fix
-- stores each event under its own exact name (#75); this migration widens the
-- Postgres enum so those names are storable, and store.go's normalizeActivityType
-- allow-list is widened to match. Both gates must agree or the insert either
-- fails the enum cast or gets miscoerced to contract_status_change and then
-- fails the lifecycle_synthetic_identity CHECK constraint.
--
-- Purely ADDITIVE: this only adds new labels to the existing enum. No existing
-- value is renamed or removed, no row is rewritten, and nothing in this file
-- references a newly added value — Postgres forbids using an enum value in the
-- same transaction that added it, and the glob+sort+Exec runner sends this file
-- as one implicit transaction. IF NOT EXISTS keeps it idempotent under the
-- re-Exec-every-file runner.

ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'supply';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'supply_collateral';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'withdraw_collateral';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'claim';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'new_auction';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'fill_auction';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'delete_auction';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'set_status';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'set_reserve';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'queue_set_reserve';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'cancel_set_reserve';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'update_pool';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'set_admin';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'gulp';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'gulp_emissions';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'reserve_emission_update';
ALTER TYPE activity_type ADD VALUE IF NOT EXISTS 'defaulted_debt';

-- Rollback for 2026-07-reinstate-valid-restore-rows.sql (issue #101, sprint V1-01).
--
-- Deletes exactly the 52 reinstated rows, identified by the same
-- reinstatement-full-rows.csv. Run ONLY if the repair's postflight or a
-- downstream check fails. The DELETE is gated on a full-row content
-- verification: every one of the 52 rows present in blend_position_snapshots
-- must match the repair manifest on all 12 columns (IS NOT DISTINCT FROM so
-- NULLs compare correctly). If any row is missing or any column differs, the
-- rollback ABORTS for investigation — a partial or altered reinstatement is
-- diagnosed, never silently deleted.
--
-- Operator: psql "$GOLD_V2_DSN" -v ON_ERROR_STOP=1 -f migrations/data-fixes/2026-07-rollback-valid-restore-rows.sql
-- (from the data-fixes directory so the \copy path resolves). One
-- transaction; any RAISE aborts whole and deletes nothing.

BEGIN;

CREATE TEMP TABLE rollback_rows (time timestamptz, address text, protocol text,
  contract text, asset_id text, position_type position_type, share_amount numeric(40,0),
  asset_amount numeric(40,0), usd_value numeric(40,18), apy numeric(12,8),
  ledger bigint, metadata jsonb) ON COMMIT DROP;

\copy rollback_rows (time, address, protocol, contract, asset_id, position_type, share_amount, asset_amount, usd_value, apy, ledger, metadata) FROM 'reinstatement-full-rows.csv' WITH (FORMAT csv, HEADER true)

DO $$
DECLARE n integer; matched integer; mismatched integer; deleted integer;
BEGIN
  SELECT count(*) INTO n FROM rollback_rows;
  IF n <> 52 THEN RAISE EXCEPTION 'rollback input must carry exactly 52 rows, got %', n; END IF;

  -- Full-row content verification before any DELETE: all 52 reinstated
  -- rows must exist and match the repair manifest on every column.
  SELECT count(*) INTO matched
    FROM blend_position_snapshots s JOIN rollback_rows r
      ON s.address = r.address AND s.protocol = r.protocol AND s.contract = r.contract
     AND s.asset_id = r.asset_id AND s.position_type = r.position_type AND s.ledger = r.ledger;
  IF matched <> 52 THEN
    RAISE EXCEPTION 'rollback abort: % of the 52 reinstated rows are missing; investigate before deleting', 52 - matched;
  END IF;
  SELECT count(*) INTO mismatched
    FROM blend_position_snapshots s JOIN rollback_rows r
      ON s.address = r.address AND s.protocol = r.protocol AND s.contract = r.contract
     AND s.asset_id = r.asset_id AND s.position_type = r.position_type AND s.ledger = r.ledger
   WHERE NOT (s.time IS NOT DISTINCT FROM r.time
          AND s.share_amount IS NOT DISTINCT FROM r.share_amount
          AND s.asset_amount IS NOT DISTINCT FROM r.asset_amount
          AND s.usd_value IS NOT DISTINCT FROM r.usd_value
          AND s.apy IS NOT DISTINCT FROM r.apy
          AND s.metadata IS NOT DISTINCT FROM r.metadata);
  IF mismatched <> 0 THEN
    RAISE EXCEPTION 'rollback abort: % reinstated rows differ from the repair manifest content; investigate before deleting', mismatched;
  END IF;

  DELETE FROM blend_position_snapshots s USING rollback_rows r
   WHERE s.address = r.address AND s.protocol = r.protocol AND s.contract = r.contract
     AND s.asset_id = r.asset_id AND s.position_type = r.position_type AND s.ledger = r.ledger;
  GET DIAGNOSTICS deleted = ROW_COUNT;
  IF deleted <> 52 THEN RAISE EXCEPTION 'rollback expected exactly 52 rows deleted, got %', deleted; END IF;
END $$;

COMMIT;

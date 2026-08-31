-- Reinstate the 52 VALID_RESTORE evicted-window rows into served gold
-- (relay.lightgate.xyz#101, sprint V1-01). Source: pre-delete export
-- (D-13 approved candidate) extracted from the 2026-07-24 full-history dump of
-- the Go fold's gold_v2 and verified 52/52 share-exact against the chain
-- adjudication; per-row payload: reinstatement-full-rows.csv
-- (SHA-256 98db142c93da9d550fa6eee124d174ddeafde33a5cc23baac98ce1200a7bd158,
-- pinned in internal/store/orion/datafix_reinstatement_test.go).
--
-- Historical-only repair (D-07): INSERTs into blend_position_snapshots and
-- touches no current/summary/cursor/checkpoint table. Production starts with
-- all 58 retracted rows ABSENT; any pre-existing target identity, any input
-- duplicate, any count mismatch, or any post-insert digest mismatch RAISEs
-- and aborts the whole transaction (D-09) — rerun against an already-repaired
-- database aborts by refusal, never overwrites.
--
-- Operator-executed ONCE against mainnet gold_v2 (Go fold serving database,
-- `gold_v2` on the serving box). Never run by the migration runner. Run from
-- this directory so the \copy path resolves. Never run against testnet.

BEGIN;

CREATE TEMP TABLE reinstatement_rows (
  time          TIMESTAMPTZ NOT NULL,
  address       TEXT NOT NULL,
  protocol      TEXT NOT NULL,
  contract      TEXT NOT NULL,
  asset_id      TEXT NOT NULL,
  position_type position_type NOT NULL,
  share_amount  NUMERIC(40, 0),
  asset_amount  NUMERIC(40, 0),
  usd_value     NUMERIC(40, 18),
  apy           NUMERIC(12, 8),
  ledger        BIGINT,
  metadata      JSONB
) ON COMMIT DROP;

\copy reinstatement_rows (time, address, protocol, contract, asset_id, position_type, share_amount, asset_amount, usd_value, apy, ledger, metadata) FROM 'reinstatement-full-rows.csv' WITH (FORMAT csv, HEADER true)

DO $body$
DECLARE
  n integer;
  offenders text;
  digest_input text;
  digest_target text;
  -- Exact post-insert content digest over the 52 rows, canonical order
  -- (ledger, address, contract, asset_id, position_type); computed against
  -- the approved reinstatement-full-rows.csv.
  expected_digest constant text := '3479f72a87120d7cee780d935d051526';
BEGIN
  -- Guard 1: exactly 52 input rows loaded.
  SELECT count(*) INTO n FROM reinstatement_rows;
  IF n <> 52 THEN
    RAISE EXCEPTION 'reinstatement input must carry exactly 52 rows, got %', n;
  END IF;

  -- Guard 2: zero duplicate 6-coordinate identities in the input.
  SELECT string_agg(format('%s/%s/%s/%s/%s/%s', address, protocol, contract, asset_id, position_type, ledger), '; ')
    INTO offenders
    FROM (SELECT address, protocol, contract, asset_id, position_type, ledger
            FROM reinstatement_rows
           GROUP BY 1, 2, 3, 4, 5, 6
          HAVING count(*) > 1) d;
  IF offenders IS NOT NULL THEN
    RAISE EXCEPTION 'duplicate identities in reinstatement input: %', offenders;
  END IF;

  -- Guard 3 (conflict refusal, D-09): zero pre-existing exact 6-coordinate
  -- identities in the target table. Production must start with all 58
  -- retracted rows absent; a rerun against an already-repaired database
  -- aborts here instead of overwriting.
  SELECT string_agg(format('%s/%s/%s/%s/%s/%s', r.address, r.protocol, r.contract, r.asset_id, r.position_type, r.ledger), '; ')
    INTO offenders
    FROM reinstatement_rows r
   WHERE EXISTS (SELECT 1 FROM blend_position_snapshots s
                  WHERE s.address = r.address AND s.protocol = r.protocol
                    AND s.contract = r.contract AND s.asset_id = r.asset_id
                    AND s.position_type = r.position_type AND s.ledger = r.ledger);
  IF offenders IS NOT NULL THEN
    RAISE EXCEPTION 'pre-existing target identities conflict (aborting, no overwrite): %', offenders;
  END IF;

  -- Guard 4 (input content pin): the loaded rows must digest to the approved
  -- candidate's exact content digest before anything is written.
  SELECT md5(string_agg(row_text, E'\n' ORDER BY ledger, address, contract, asset_id, position_type))
    INTO digest_input
    FROM (SELECT concat_ws('|',
                   extract(epoch from time)::bigint::text,
                   address, protocol, contract, asset_id, position_type::text,
                   coalesce(share_amount::text, '<NULL>'),
                   coalesce(asset_amount::text, '<NULL>'),
                   coalesce(usd_value::text, '<NULL>'),
                   coalesce(apy::text, '<NULL>'),
                   coalesce(ledger::text, '<NULL>'),
                   coalesce(md5(metadata::text), '<NULL>')) AS row_text,
                 ledger, address, contract, asset_id, position_type
            FROM reinstatement_rows) c;
  IF digest_input <> expected_digest THEN
    RAISE EXCEPTION 'input content digest % does not match approved candidate digest %', digest_input, expected_digest;
  END IF;

  -- Reinstate: explicit all-12-column insert (D-05), history table only (D-07).
  INSERT INTO blend_position_snapshots
    (time, address, protocol, contract, asset_id, position_type,
     share_amount, asset_amount, usd_value, apy, ledger, metadata)
  SELECT time, address, protocol, contract, asset_id, position_type,
         share_amount, asset_amount, usd_value, apy, ledger, metadata
    FROM reinstatement_rows;
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n <> 52 THEN
    RAISE EXCEPTION 'expected exactly 52 rows inserted, got %', n;
  END IF;

  -- Guard 5 (post-insert exact digest, D-09): the rows now present in the
  -- target table at the 52 identities must digest to the same approved value.
  SELECT md5(string_agg(row_text, E'\n' ORDER BY ledger, address, contract, asset_id, position_type))
    INTO digest_target
    FROM (SELECT concat_ws('|',
                   extract(epoch from s.time)::bigint::text,
                   s.address, s.protocol, s.contract, s.asset_id, s.position_type::text,
                   coalesce(s.share_amount::text, '<NULL>'),
                   coalesce(s.asset_amount::text, '<NULL>'),
                   coalesce(s.usd_value::text, '<NULL>'),
                   coalesce(s.apy::text, '<NULL>'),
                   coalesce(s.ledger::text, '<NULL>'),
                   coalesce(md5(s.metadata::text), '<NULL>')) AS row_text,
                 s.ledger, s.address, s.contract, s.asset_id, s.position_type
            FROM blend_position_snapshots s
           WHERE EXISTS (SELECT 1 FROM reinstatement_rows r
                          WHERE r.address = s.address AND r.protocol = s.protocol
                            AND r.contract = s.contract AND r.asset_id = s.asset_id
                            AND r.position_type = s.position_type AND r.ledger = s.ledger)) c;
  IF digest_target <> expected_digest THEN
    RAISE EXCEPTION 'post-insert target digest % does not match approved candidate digest %', digest_target, expected_digest;
  END IF;
END
$body$;

COMMIT;

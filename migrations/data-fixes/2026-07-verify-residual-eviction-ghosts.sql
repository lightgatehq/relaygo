-- Verify the 6 GHOST evicted-window identities are ABSENT from served gold
-- (relay.lightgate.xyz#101, sprint V1-01). These rows are chain-proven
-- phantoms (adjudication-v2.manifest.json): they were deleted by the 2026-07
-- retraction and must never be reinstated. This artifact is the residual
-- check (D-08): it ASSERTS absence and never deletes — it carries no DELETE
-- and must not be turned into one. Any present ghost RAISEs and aborts.
--
-- Read-only. Operator-executed against mainnet gold_v2 (Go fold serving
-- database) immediately after the reinstatement repair, and reusable as a
-- standing integrity check. Never run by the migration runner.

BEGIN;

DO $body$
DECLARE
  present text;
BEGIN
  SELECT string_agg(format('%s/%s/%s/%s/%s/%s', g.address, g.protocol, g.contract, g.asset_id, g.position_type, g.ledger), '; ')
    INTO present
    FROM (VALUES
      ('GACMBVFG56MWHDW7FRWA6MYIVKQ77SUT3C4J24MI5UBBKVU2RAD2DFE2'::text, 'blend'::text,
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS'::text,
       'CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75'::text, 'liability'::position_type, 60065049::bigint),
      ('GACMBVFG56MWHDW7FRWA6MYIVKQ77SUT3C4J24MI5UBBKVU2RAD2DFE2', 'blend',
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
       'CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV', 'collateral', 60065049),
      ('GBOMDHO2SCHUGZD5ZNMOYB5JYCXGH7Y4AJOGJQK4KR5LBZ64RBDGKFDP', 'blend',
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
       'CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA', 'collateral', 60065049),
      ('GBVWJ5KBWJCFUCIKGIXBRXQURRNZVRSMDGTTRCO7GUUXIHUMFT5KLNWZ', 'blend',
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
       'CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK', 'collateral', 60065049),
      ('GCG7DFGUFGDOPG74T77MS5SVWKVCQFKDX6KP4HN2QWHMJYBSUWBFBYOV', 'blend',
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
       'CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA', 'collateral', 60065049),
      ('GD4BMPMTXZQZ24UNBYSYNX3KV5B5XVS37JKE3FZKUEOUNG36F6BS4R7L', 'blend',
       'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
       'CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK', 'collateral', 60065049)
    ) AS g(address, protocol, contract, asset_id, position_type, ledger)
   WHERE EXISTS (SELECT 1 FROM blend_position_snapshots s
                  WHERE s.address = g.address AND s.protocol = g.protocol
                    AND s.contract = g.contract AND s.asset_id = g.asset_id
                    AND s.position_type = g.position_type AND s.ledger = g.ledger);
  IF present IS NOT NULL THEN
    RAISE EXCEPTION 'residual eviction ghost(s) present in blend_position_snapshots (chain-proven phantoms; do NOT reinstate): %', present;
  END IF;
END
$body$;

COMMIT;

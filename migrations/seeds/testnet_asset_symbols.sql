-- SEED (testnet gold only) — curated asset symbols/names + the fixture pool's
-- display name. NOT a migration: the migrate runner and the test harnesses glob
-- migrations/*.sql only, so nothing under migrations/seeds/ ever auto-runs. An
-- operator applies this by hand against testnet gold.
--
-- Why: the fold cannot decode a token's SEP-41 symbol/name yet (full in-fold
-- decode is lidapters#8), so assets.symbol falls back to the raw contract
-- address. The store now PRESERVES curated symbol/name against that fallback
-- (and lets a real decoded value overwrite once lidapters#8 lands), which makes
-- this seed durable.
--
-- Provenance (do-not-guess sources, per asset):
--   * decimals=7 for all seven: already folded into gold from each reserve's
--     on-chain ResConfig.decimals — on-chain truth, restated here idempotently.
--   * XLM  CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC
--       the testnet native-lumen SAC — blend-utils testnet.contracts.json "XLM"
--       (scratchpad/blend-utils/testnet.contracts.json).
--   * USDC CD27OKO3KMPQRSV4QCUQYGI5MF2LXZYJMGPR4YD7OY5OM5YZHEEEJIB3
--   * wETH CDUGMSTQSBTTM6WL3TKZCUP2DIOT5ONTCDM4RS6IWETBWK7XQFM5HQJ6
--   * wBTC CAAXHU7DCSVVY3QB6LXUDRHJXUA26SOISXYS3FEI2Y2V3NESSETOUOOI
--       the canonical Blend-testnet mock-token deploys — blend-utils
--       testnet.contracts.json (these are the third-party pools' reserves).
--   * USDC CCYM3TPDGQODFOC2OQDND6C7SKHO3TWD37CYN35I6K66JO5X3SUANEHN
--   * wETH CDPTCZLFOHXEXNWT7NV7HYTAAJZJJK74A3FEHJMYJ5KXURU7YBCIE74O
--   * wBTC CDW3FDE5E3SDLUVVDE2MMJLSLCJ7Q3O7JQYJDRVFRAWCZRRVB5RTUJGP
--       the operator's own standard-fixture token deploys (2026-06-26) —
--       scratchpad/fixtures/blend/standard/deployments.yaml `tokens:` block,
--       the reserves of the served fixture pool below.
--   Names are set to the deploy symbols (these are mock tokens; the deploy
--   artifacts define no richer display name — inventing one would be a guess).
--
-- Idempotent: plain upserts; re-applying converges.

INSERT INTO assets (contract_id, symbol, name, decimals, asset_type)
VALUES
    ('CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC', 'XLM',  'Stellar Lumens', 7, 'soroban'),
    ('CD27OKO3KMPQRSV4QCUQYGI5MF2LXZYJMGPR4YD7OY5OM5YZHEEEJIB3', 'USDC', 'USDC', 7, 'soroban'),
    ('CDUGMSTQSBTTM6WL3TKZCUP2DIOT5ONTCDM4RS6IWETBWK7XQFM5HQJ6', 'wETH', 'wETH', 7, 'soroban'),
    ('CAAXHU7DCSVVY3QB6LXUDRHJXUA26SOISXYS3FEI2Y2V3NESSETOUOOI', 'wBTC', 'wBTC', 7, 'soroban'),
    ('CCYM3TPDGQODFOC2OQDND6C7SKHO3TWD37CYN35I6K66JO5X3SUANEHN', 'USDC', 'USDC', 7, 'soroban'),
    ('CDPTCZLFOHXEXNWT7NV7HYTAAJZJJK74A3FEHJMYJ5KXURU7YBCIE74O', 'wETH', 'wETH', 7, 'soroban'),
    ('CDW3FDE5E3SDLUVVDE2MMJLSLCJ7Q3O7JQYJDRVFRAWCZRRVB5RTUJGP', 'wBTC', 'wBTC', 7, 'soroban')
ON CONFLICT (contract_id) DO UPDATE SET
    symbol = EXCLUDED.symbol,
    name = EXCLUDED.name,
    decimals = EXCLUDED.decimals;

-- Fixture pool display name. contracts.name feeds Orion's pool_name
-- (orion.lightgate.xyz src/repo/blend_pg.rs: c.name AS contract_name ->
-- pool_name). Source: scratchpad/fixtures/blend/standard/deployments.yaml
-- (`pool: TestnetV2`, pool_v2 = CANNO5…) — the on-chain pool instance's
-- sym:Name for stock fixture deploys. UPDATE only: the fold creates the row;
-- this never inserts a contracts row with fabricated registry fields.
UPDATE contracts
SET name = 'TestnetV2'
WHERE address = 'CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU';

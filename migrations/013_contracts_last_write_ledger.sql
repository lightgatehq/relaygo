-- 013: contracts.last_write_ledger — the recency column the chunked replay's
-- ledger-guarded contracts upsert compares against, so the highest-ledger
-- write wins regardless of chunk commit order (parity gate C2, Refs #32).
-- Deterministic: always the highest ledger whose fold emitted the contract,
-- serial or chunked. NULL on legacy rows; the guard COALESCEs it to 0 so the
-- first post-migration write adopts the row.
ALTER TABLE contracts ADD COLUMN IF NOT EXISTS last_write_ledger BIGINT;

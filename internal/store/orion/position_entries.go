package orion

// blend_position_entries maintenance (migration 015, Refs #81) — the
// entry-write enrollment registry. Every (address, pool) pair the fold's
// per-ledger dirty set reports touched gets a row here, INDEPENDENT of whether
// the entry decodes to any (asset, position_type) legs. That is the point: a
// Positions entry whose maps are empty at every ledger close yields zero legs,
// so its holder never reaches blend_position_snapshots / blend_positions_current
// — this table is the only gold surface that records the entry exists at all.

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// PositionEntryWrite is one adjudicated Positions-entry observation for one
// (address, protocol, pool contract): the ledger it was observed at and the
// entry's status as of that ledger ('live', 'archived' or 'removed').
type PositionEntryWrite struct {
	Address   string
	Protocol  string
	Contract  string
	LedgerSeq int64
	Status    string
}

// positionEntryUpsertSQL is the shared monotonic upsert: first_seen_ledger
// only ever moves down (LEAST), last_write_ledger only ever moves up
// (GREATEST), and status only advances when the observation is at or past the
// recorded status_ledger. Re-folding an already-persisted ledger (crash
// recovery), out-of-order chunk commits, and a backfill run before OR after
// the live fold has started writing all compose idempotently under these
// guards.
const positionEntryUpsertSQL = `
	INSERT INTO blend_position_entries AS t
		(address, protocol, contract, first_seen_ledger, last_write_ledger, status, status_ledger)
	VALUES ($1, $2, $3, $4, $4, $5, $4)
	ON CONFLICT (address, protocol, contract) DO UPDATE SET
		first_seen_ledger = LEAST(t.first_seen_ledger, EXCLUDED.first_seen_ledger),
		last_write_ledger = GREATEST(t.last_write_ledger, EXCLUDED.last_write_ledger),
		status            = CASE WHEN EXCLUDED.status_ledger >= t.status_ledger THEN EXCLUDED.status ELSE t.status END,
		status_ledger     = GREATEST(t.status_ledger, EXCLUDED.status_ledger),
		updated_at        = now()`

// upsertPositionEntries applies one ledger's entry writes inside the caller's
// transaction. Deliberately row-wise, not vectorized: dirty sets are tiny per
// ledger, and the rows must ride the same atomic commit as the cursor advance.
func upsertPositionEntries(ctx context.Context, tx pgx.Tx, entries []PositionEntryWrite) error {
	for _, e := range entries {
		if _, err := tx.Exec(ctx, positionEntryUpsertSQL,
			e.Address, e.Protocol, e.Contract, e.LedgerSeq, e.Status); err != nil {
			return err
		}
	}
	return nil
}

// UpsertPositionEntries commits entry writes in one transaction of its own —
// the backfill tool's write path (cmd/backfill-entries). Same monotonic upsert
// as the per-ledger persist path, so backfill and live fold compose in any
// order.
func (s *Store) UpsertPositionEntries(ctx context.Context, entries []PositionEntryWrite) error {
	if len(entries) == 0 {
		return nil
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := upsertPositionEntries(ctx, tx, entries); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

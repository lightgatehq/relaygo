package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/orion/lightgate-relay/internal/models"
)

// RawLedgerBundle is one bronze ledger loaded for folding: identity, close
// time, the raw close-meta XDR, and — when requested — the decomposed
// transaction, operation, and contract event rows.
type RawLedgerBundle struct {
	LedgerSeq  int64
	LedgerHash string
	CloseTime  time.Time
	SourceName string
	// RawMeta is the ledger's full close-meta XDR (bronze `raw_ledgers.raw_meta`,
	// written by lightgate ingest). The in-process projector folds this directly
	// into typed state, replacing the deleted cross-process state-sync DB
	// round-trip — relay reads bronze in both modes, NATS only triggers.
	RawMeta        []byte
	Transactions   []models.RawTransaction
	Operations     []models.RawOperation
	ContractEvents []models.RawContractEvent
}

// RawLedgerBundleOptions selects which decomposed row sets to load beside
// the close meta. The fold itself only needs RawMeta; the extra sets exist
// for the activity feed and diagnostics, and skipping them keeps bulk
// replay reads cheap.
type RawLedgerBundleOptions struct {
	IncludeTransactions   bool
	IncludeOperations     bool
	IncludeContractEvents bool
}

// CatchupChunkState reports whether a ledger falls inside an ingest catchup
// chunk and whether that chunk has reached a bronze-verified status — the
// signal the relay uses to trust historical bronze before folding it.
func (r *Repository) CatchupChunkState(ctx context.Context, ledgerSeq int64) (found bool, bronzeVerified bool, err error) {
	var status string
	err = r.pool.QueryRow(ctx, `
		SELECT status
		FROM ingest_catchup_chunks
		WHERE $1 BETWEEN start_ledger AND end_ledger
		ORDER BY updated_at DESC
		LIMIT 1
	`, ledgerSeq).Scan(&status)
	if err != nil {
		if err == pgx.ErrNoRows {
			return false, false, nil
		}
		return false, false, err
	}
	switch status {
	case "bronze_verified", "replaying", "checkpointed", "prune_safe", "pruning", "pruned":
		bronzeVerified = true
	}
	return true, bronzeVerified, nil
}

// RecordCatchupRelayBatch best-effort records per-batch replay timings
// (predecode, fold, gold write) against the ingest catchup bookkeeping.
// A missing bookkeeping table (single-DB test setups) is not an error.
func (r *Repository) RecordCatchupRelayBatch(ctx context.Context, firstLedger, lastLedger int64, predecode, fold, goldWrite time.Duration) error {
	if firstLedger <= 0 || lastLedger < firstLedger {
		return fmt.Errorf("invalid relay batch range %d-%d", firstLedger, lastLedger)
	}
	_, err := r.pool.Exec(ctx, `
		WITH overlapping AS (
			SELECT c.catchup_id, c.chunk_index,
			       GREATEST(c.start_ledger, $1) AS first_ledger,
			       LEAST(c.end_ledger, $2) AS last_ledger
			FROM ingest_catchup_chunks c
			JOIN ingest_catchup_runs r USING (catchup_id)
			WHERE r.status = 'running'
			  AND c.status IN ('bronze_verified','replaying','checkpointed','prune_safe')
			  AND c.start_ledger <= $2 AND c.end_ledger >= $1
		), apportioned AS (
			SELECT *, (last_ledger-first_ledger+1)::double precision / ($2-$1+1)::double precision AS fraction
			FROM overlapping
		)
		INSERT INTO ingest_catchup_relay_batches (
			catchup_id, chunk_index, first_ledger, last_ledger, ledgers,
			predecode_ms, ordered_fold_ms, gold_write_ms
		)
		SELECT catchup_id, chunk_index, first_ledger, last_ledger,
		       (last_ledger-first_ledger+1)::int,
		       $3::double precision*fraction,
		       $4::double precision*fraction,
		       $5::double precision*fraction
		FROM apportioned
		ON CONFLICT (catchup_id, chunk_index, first_ledger, last_ledger) DO UPDATE SET
			ledgers = EXCLUDED.ledgers,
			predecode_ms = EXCLUDED.predecode_ms,
			ordered_fold_ms = EXCLUDED.ordered_fold_ms,
			gold_write_ms = EXCLUDED.gold_write_ms,
			recorded_at = now()
	`, firstLedger, lastLedger,
		float64(predecode)/float64(time.Millisecond),
		float64(fold)/float64(time.Millisecond),
		float64(goldWrite)/float64(time.Millisecond))
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return nil
	}
	return err
}

// GetRawLedgerBundle loads one ledger with all row sets included.
func (r *Repository) GetRawLedgerBundle(ctx context.Context, ledgerSeq int64) (*RawLedgerBundle, error) {
	return r.GetRawLedgerBundleWithOptions(ctx, ledgerSeq, RawLedgerBundleOptions{
		IncludeTransactions:   true,
		IncludeOperations:     true,
		IncludeContractEvents: true,
	})
}

// GetRawLedgerBundleWithOptions loads one ledger, honoring opts; it returns
// pgx.ErrNoRows when the ledger is not in bronze.
func (r *Repository) GetRawLedgerBundleWithOptions(ctx context.Context, ledgerSeq int64, opts RawLedgerBundleOptions) (*RawLedgerBundle, error) {
	bundles, err := r.ListRawLedgerBundlesWithOptions(ctx, ledgerSeq, ledgerSeq, 1, opts)
	if err != nil {
		return nil, err
	}
	if len(bundles) == 0 {
		return nil, pgx.ErrNoRows
	}
	return bundles[0], nil
}

// ListRawLedgerBundles loads a contiguous ascending range with all row sets
// included; see ListRawLedgerBundlesWithOptions.
func (r *Repository) ListRawLedgerBundles(ctx context.Context, fromLedger, toLedger int64, limit int) ([]*RawLedgerBundle, error) {
	return r.ListRawLedgerBundlesWithOptions(ctx, fromLedger, toLedger, limit, RawLedgerBundleOptions{
		IncludeTransactions:   true,
		IncludeOperations:     true,
		IncludeContractEvents: true,
	})
}

// ListRawLedgerBundlesWithOptions loads ledgers fromLedger..toLedger in
// ascending order, up to limit rows (toLedger 0 means unbounded). This is
// the decode-ahead prefetcher's read path.
func (r *Repository) ListRawLedgerBundlesWithOptions(ctx context.Context, fromLedger, toLedger int64, limit int, opts RawLedgerBundleOptions) ([]*RawLedgerBundle, error) {
	if fromLedger <= 0 {
		return nil, fmt.Errorf("from ledger must be > 0")
	}
	if toLedger > 0 && toLedger < fromLedger {
		return nil, fmt.Errorf("to ledger must be >= from ledger")
	}
	if limit <= 0 {
		limit = 1000
	}
	query := `
		SELECT ledger_seq, ledger_hash, close_time, source_name, raw_meta
		FROM raw_ledgers
		WHERE ledger_seq >= $1
	`
	args := []any{fromLedger}
	if toLedger > 0 {
		query += ` AND ledger_seq <= $2`
		args = append(args, toLedger)
	}
	query += ` ORDER BY ledger_seq ASC LIMIT $3`
	args = append(args, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]*RawLedgerBundle, 0, limit)
	byLedger := map[int64]*RawLedgerBundle{}
	for rows.Next() {
		b := &RawLedgerBundle{
			Transactions:   make([]models.RawTransaction, 0, 32),
			Operations:     make([]models.RawOperation, 0, 64),
			ContractEvents: make([]models.RawContractEvent, 0, 64),
		}
		if err := rows.Scan(&b.LedgerSeq, &b.LedgerHash, &b.CloseTime, &b.SourceName, &b.RawMeta); err != nil {
			return nil, err
		}
		out = append(out, b)
		byLedger[b.LedgerSeq] = b
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return out, nil
	}

	start := out[0].LedgerSeq
	end := out[len(out)-1].LedgerSeq

	if opts.IncludeTransactions {
		txRows, err := r.pool.Query(ctx, `
			SELECT ledger_seq, tx_hash, tx_index, succeeded, raw_tx
			FROM raw_transactions
			WHERE ledger_seq >= $1 AND ledger_seq <= $2
			ORDER BY ledger_seq ASC, tx_index ASC, tx_hash ASC
		`, start, end)
		if err != nil {
			return nil, err
		}
		defer txRows.Close()
		for txRows.Next() {
			var ledgerSeq int64
			var t models.RawTransaction
			if err := txRows.Scan(&ledgerSeq, &t.Hash, &t.Index, &t.Succeeded, &t.Raw); err != nil {
				return nil, err
			}
			if b, ok := byLedger[ledgerSeq]; ok {
				b.Transactions = append(b.Transactions, t)
			}
		}
		if err := txRows.Err(); err != nil {
			return nil, err
		}
	}

	if opts.IncludeOperations {
		opRows, err := r.pool.Query(ctx, `
			SELECT ledger_seq, tx_hash, op_index, op_type, source_account, raw_op
			FROM raw_operations
			WHERE ledger_seq >= $1 AND ledger_seq <= $2
			ORDER BY ledger_seq ASC, tx_hash ASC, op_index ASC
		`, start, end)
		if err != nil {
			return nil, err
		}
		defer opRows.Close()
		for opRows.Next() {
			var ledgerSeq int64
			var op models.RawOperation
			if err := opRows.Scan(&ledgerSeq, &op.TransactionHash, &op.OperationIndex, &op.Type, &op.SourceAccount, &op.Raw); err != nil {
				return nil, err
			}
			if b, ok := byLedger[ledgerSeq]; ok {
				b.Operations = append(b.Operations, op)
			}
		}
		if err := opRows.Err(); err != nil {
			return nil, err
		}
	}

	if opts.IncludeContractEvents {
		evtRows, err := r.pool.Query(ctx, `
			SELECT ledger_seq, tx_hash, event_index, coalesce(contract_id,''), coalesce(topic,''), raw_event
			FROM raw_contract_events
			WHERE ledger_seq >= $1 AND ledger_seq <= $2
			ORDER BY ledger_seq ASC, tx_hash ASC, event_index ASC
		`, start, end)
		if err != nil {
			return nil, err
		}
		defer evtRows.Close()
		for evtRows.Next() {
			var ledgerSeq int64
			var evt models.RawContractEvent
			if err := evtRows.Scan(&ledgerSeq, &evt.TransactionHash, &evt.EventIndex, &evt.ContractID, &evt.Topic, &evt.Raw); err != nil {
				return nil, err
			}
			if b, ok := byLedger[ledgerSeq]; ok {
				b.ContractEvents = append(b.ContractEvents, evt)
			}
		}
		if err := evtRows.Err(); err != nil {
			return nil, err
		}
	}

	return out, nil
}

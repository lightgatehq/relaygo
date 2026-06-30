package db

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/orion/lightgate-relay/internal/models"
)

type RawLedgerBundle struct {
	LedgerSeq  int64
	LedgerHash string
	CloseTime  time.Time
	SourceName string
	// RawMeta is the ledger's full close-meta XDR (bronze `raw_ledgers.raw_meta`,
	// written by lightgate ingest). D-04/D-11: the in-process projector folds this
	// directly into typed state, replacing the deleted blendstate.ListRawLedgerMeta
	// DB round-trip — relay reads bronze in both modes, NATS only triggers.
	RawMeta        []byte
	Transactions   []models.RawTransaction
	Operations     []models.RawOperation
	ContractEvents []models.RawContractEvent
}

type RawLedgerBundleOptions struct {
	IncludeTransactions bool
	IncludeOperations   bool
}

func (r *Repository) GetRawLedgerBundle(ctx context.Context, ledgerSeq int64) (*RawLedgerBundle, error) {
	bundles, err := r.ListRawLedgerBundlesWithOptions(ctx, ledgerSeq, ledgerSeq, 1, RawLedgerBundleOptions{
		IncludeTransactions: true,
		IncludeOperations:   true,
	})
	if err != nil {
		return nil, err
	}
	if len(bundles) == 0 {
		return nil, pgx.ErrNoRows
	}
	return bundles[0], nil
}

func (r *Repository) ListRawLedgerBundles(ctx context.Context, fromLedger, toLedger int64, limit int) ([]*RawLedgerBundle, error) {
	return r.ListRawLedgerBundlesWithOptions(ctx, fromLedger, toLedger, limit, RawLedgerBundleOptions{
		IncludeTransactions: true,
		IncludeOperations:   true,
	})
}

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

	return out, nil
}

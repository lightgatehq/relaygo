package db

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/models"
	"github.com/orion/lightgate-relay/internal/outbox"
)

type Repository struct {
	pool *pgxpool.Pool
}

func (r *Repository) Pool() *pgxpool.Pool { return r.pool }

func New(ctx context.Context, cfg config.PostgresConfig) (*Repository, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.ConnectionString)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	pcfg.MaxConns = cfg.MaxConns
	pcfg.MinConns = cfg.MinConns
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("new pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Repository{pool: pool}, nil
}

func (r *Repository) Close() { r.pool.Close() }

func (r *Repository) Ping(ctx context.Context) error { return r.pool.Ping(ctx) }

func (r *Repository) ApplyMigration(ctx context.Context, path string) error {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return fmt.Errorf("read migration: %w", err)
	}
	_, err = r.pool.Exec(ctx, string(b))
	if err != nil {
		return fmt.Errorf("exec migration: %w", err)
	}
	return nil
}

func (r *Repository) GetCheckpoint(ctx context.Context, pipeline string) (int64, bool, error) {
	var ledger int64
	err := r.pool.QueryRow(ctx, `SELECT last_ledger FROM ingest_checkpoints WHERE pipeline=$1`, pipeline).Scan(&ledger)
	if err != nil {
		if err == pgx.ErrNoRows {
			return 0, false, nil
		}
		return 0, false, err
	}
	return ledger, true, nil
}

func (r *Repository) PersistLedgerAndCheckpoint(ctx context.Context, pipeline string, e *models.LedgerEnvelope) error {
	envelopes, err := outbox.BuildRawEnvelopes(e)
	if err != nil {
		return err
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `
		INSERT INTO raw_ledgers (ledger_seq, ledger_hash, close_time, source_name, raw_meta, transaction_count, operation_count, contract_event_count)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (ledger_seq) DO UPDATE SET
			ledger_hash = EXCLUDED.ledger_hash,
			close_time = EXCLUDED.close_time,
			source_name = EXCLUDED.source_name,
			raw_meta = EXCLUDED.raw_meta,
			transaction_count = EXCLUDED.transaction_count,
			operation_count = EXCLUDED.operation_count,
			contract_event_count = EXCLUDED.contract_event_count,
			processed_at = now()
	`, e.Sequence, e.Hash, e.CloseTime, e.Source, e.Raw, len(e.Transactions), len(e.Operations), len(e.ContractEvents))
	if err != nil {
		return err
	}

	for _, t := range e.Transactions {
		_, err = tx.Exec(ctx, `
			INSERT INTO raw_transactions (tx_hash, ledger_seq, tx_index, succeeded, raw_tx)
			VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (tx_hash) DO UPDATE SET
				ledger_seq = EXCLUDED.ledger_seq,
				tx_index = EXCLUDED.tx_index,
				succeeded = EXCLUDED.succeeded,
				raw_tx = EXCLUDED.raw_tx,
				processed_at = now()
		`, t.Hash, e.Sequence, t.Index, t.Succeeded, t.Raw)
		if err != nil {
			return err
		}
	}

	for _, op := range e.Operations {
		_, err = tx.Exec(ctx, `
			INSERT INTO raw_operations (ledger_seq, tx_hash, op_index, op_type, source_account, raw_op)
			VALUES ($1,$2,$3,$4,$5,$6)
			ON CONFLICT (tx_hash, op_index) DO UPDATE SET
				ledger_seq = EXCLUDED.ledger_seq,
				op_type = EXCLUDED.op_type,
				source_account = EXCLUDED.source_account,
				raw_op = EXCLUDED.raw_op
		`, e.Sequence, op.TransactionHash, op.OperationIndex, op.Type, op.SourceAccount, op.Raw)
		if err != nil {
			return err
		}
	}

	for _, evt := range e.ContractEvents {
		_, err = tx.Exec(ctx, `
			INSERT INTO raw_contract_events (ledger_seq, tx_hash, event_index, contract_id, topic, raw_event)
			VALUES ($1,$2,$3,$4,$5,$6)
			ON CONFLICT (tx_hash, event_index) DO UPDATE SET
				ledger_seq = EXCLUDED.ledger_seq,
				contract_id = EXCLUDED.contract_id,
				topic = EXCLUDED.topic,
				raw_event = EXCLUDED.raw_event
		`, e.Sequence, evt.TransactionHash, evt.EventIndex, evt.ContractID, evt.Topic, evt.Raw)
		if err != nil {
			return err
		}
	}

	if err := r.insertOutboxMessagesTx(ctx, tx, envelopes); err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO ingest_checkpoints (pipeline, last_ledger, updated_at)
		VALUES ($1,$2,$3)
		ON CONFLICT (pipeline) DO UPDATE SET
			last_ledger = EXCLUDED.last_ledger,
			updated_at = EXCLUDED.updated_at
	`, pipeline, e.Sequence, time.Now().UTC())
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (r *Repository) insertOutboxMessagesTx(ctx context.Context, tx pgx.Tx, envelopes []outbox.Envelope) error {
	for _, envelope := range envelopes {
		data, err := json.Marshal(envelope)
		if err != nil {
			return fmt.Errorf("marshal outbox envelope: %w", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO outbox_raw_events (
				subject,
				message_id,
				ledger_seq,
				tx_hash,
				event_index,
				contract_id,
				source_name,
				close_time,
				envelope
			) VALUES ($1,$2,$3,NULLIF($4,''),$5,NULLIF($6,''),$7,$8,$9)
			ON CONFLICT (message_id) DO UPDATE SET
				subject = EXCLUDED.subject,
				ledger_seq = EXCLUDED.ledger_seq,
				tx_hash = EXCLUDED.tx_hash,
				event_index = EXCLUDED.event_index,
				contract_id = EXCLUDED.contract_id,
				source_name = EXCLUDED.source_name,
				close_time = EXCLUDED.close_time,
				envelope = EXCLUDED.envelope
		`, envelope.Subject, envelope.MessageID, envelope.LedgerSeq, envelope.TxHash, envelope.EventIndex, envelope.ContractID, envelope.SourceName, envelope.CloseTime, data)
		if err != nil {
			return fmt.Errorf("insert outbox message %s: %w", envelope.MessageID, err)
		}
	}
	return nil
}

func (r *Repository) ClaimPendingOutbox(ctx context.Context, limit int, staleBefore time.Time) ([]outbox.PendingMessage, error) {
	rows, err := r.pool.Query(ctx, `
		WITH picked AS (
			SELECT id
			FROM outbox_raw_events
			WHERE published_at IS NULL
			  AND (claimed_at IS NULL OR claimed_at < $2)
			ORDER BY id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_raw_events o
		SET claimed_at = now(),
		    publish_attempts = o.publish_attempts + 1
		FROM picked
		WHERE o.id = picked.id
		RETURNING o.id, o.subject, o.message_id, o.envelope
	`, limit, staleBefore.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]outbox.PendingMessage, 0, limit)
	for rows.Next() {
		var msg outbox.PendingMessage
		if err := rows.Scan(&msg.ID, &msg.Subject, &msg.MessageID, &msg.Envelope); err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

func (r *Repository) MarkOutboxPublished(ctx context.Context, id int64) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE outbox_raw_events
		SET published_at = now(),
		    claimed_at = NULL,
		    last_error = NULL
		WHERE id = $1
	`, id)
	return err
}

func (r *Repository) MarkOutboxPublishFailed(ctx context.Context, id int64, failure error) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE outbox_raw_events
		SET claimed_at = NULL,
		    last_error = $2
		WHERE id = $1
	`, id, failure.Error())
	return err
}

func (r *Repository) CountPendingOutbox(ctx context.Context) (int64, error) {
	var count int64
	err := r.pool.QueryRow(ctx, `
		SELECT count(1)
		FROM outbox_raw_events
		WHERE published_at IS NULL
	`).Scan(&count)
	return count, err
}

func (r *Repository) RecordFailure(ctx context.Context, pipeline string, ledgerSeq int64, sourceName string, runErr error, retriable bool) {
	_, _ = r.pool.Exec(ctx, `
		INSERT INTO ingest_failures (pipeline, ledger_seq, source_name, error_text, retriable)
		VALUES ($1,$2,$3,$4,$5)
	`, pipeline, ledgerSeq, sourceName, runErr.Error(), retriable)
}

func (r *Repository) LatestRawLedger(ctx context.Context) (int64, bool, error) {
	var maxLedger *int64
	err := r.pool.QueryRow(ctx, `SELECT max(ledger_seq) FROM raw_ledgers`).Scan(&maxLedger)
	if err != nil {
		return 0, false, err
	}
	if maxLedger == nil {
		return 0, false, nil
	}
	return *maxLedger, true, nil
}

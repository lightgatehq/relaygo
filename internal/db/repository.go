package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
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

func (r *Repository) Close() {
	if r == nil || r.pool == nil {
		return
	}
	r.pool.Close()
}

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

// The relay never acquires or round-trips ledger state — it reads bronze
// directly (both modes) and folds it in-process via the projector. The dead
// bronze writer + its outbox-insert helper lived here with ZERO callers in this
// repo (lightgate owns bronze ingest); they were leftover code the schema-freeze
// could not rely on staying dead, so they are deleted. The captive_core
// acquisition config they paired with is removed too.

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

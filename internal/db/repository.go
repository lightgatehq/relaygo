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

// Repository is the relay's handle on the bronze database: a pgx pool plus
// the small query surface the fold, the outbox publisher, and the health
// probes need. It never writes ledger rows — bronze ingest belongs to
// lightgate.
type Repository struct {
	pool *pgxpool.Pool
}

// Pool exposes the underlying pgx pool for callers that need to run their
// own queries against bronze (the health server, the i4 harness).
func (r *Repository) Pool() *pgxpool.Pool { return r.pool }

// ApplicationName names every database session the relay opens, whatever
// the DSN says. The role (lightgate) is shared with API reads; the name is
// what tells the relay's sessions apart in pg_stat_activity, so a stopped
// relay can be proven: no session of this name is left.
const ApplicationName = "lightgate-relay"

// The fixed application_name of each cmd/ tool that opens a database. Every
// writer of gold (the relay and these tools) is named; an unnamed lightgate
// session is an API read.
const (
	AppSeedGold          = "lightgate-seed-gold"
	AppBackfillEntries   = "lightgate-backfill-entries"
	AppRecoverActivities = "lightgate-recover-activities"
	AppSchemaDrift       = "lightgate-schema-drift"
)

// OpenPool opens a pgx pool on dsn (default pool bounds) whose sessions
// carry application_name app, whatever the DSN says.
func OpenPool(ctx context.Context, dsn, app string) (*pgxpool.Pool, error) {
	pcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	pcfg.ConnConfig.RuntimeParams["application_name"] = app
	return pgxpool.NewWithConfig(ctx, pcfg)
}

// New connects to bronze with the configured pool bounds and verifies the
// connection with a ping before returning. Its sessions are the relay's
// (ApplicationName).
func New(ctx context.Context, cfg config.PostgresConfig) (*Repository, error) {
	return NewNamed(ctx, cfg, ApplicationName)
}

// NewNamed is New with the sessions named app (a tool's own name).
func NewNamed(ctx context.Context, cfg config.PostgresConfig, app string) (*Repository, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.ConnectionString)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	pcfg.ConnConfig.RuntimeParams["application_name"] = app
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

// Close releases the pool.
func (r *Repository) Close() {
	if r == nil || r.pool == nil {
		return
	}
	r.pool.Close()
}

// Ping reports whether bronze is reachable; the health endpoint calls it.
func (r *Repository) Ping(ctx context.Context) error { return r.pool.Ping(ctx) }

// ApplyMigration executes one SQL migration file verbatim. The caller (the
// migrate subcommand and test harnesses) owns ordering and idempotency; the
// migration files themselves are written to be re-runnable.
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

// GetCheckpoint reads the ingest checkpoint for a pipeline: the last ledger
// ingest committed. The relay uses it to know where bronze ends. The bool is
// false when the pipeline has never checkpointed.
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

// ClaimPendingOutbox atomically claims up to limit unpublished outbox rows
// for this publisher, skipping rows another publisher claimed after
// staleBefore — so a crashed publisher's claims age out instead of wedging
// the queue.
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

// MarkOutboxPublished records a successful publish and clears the claim.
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

// MarkOutboxPublishFailed releases the claim and records the error so the
// row is retried on a later claim cycle.
func (r *Repository) MarkOutboxPublishFailed(ctx context.Context, id int64, failure error) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE outbox_raw_events
		SET claimed_at = NULL,
		    last_error = $2
		WHERE id = $1
	`, id, failure.Error())
	return err
}

// CountPendingOutbox returns how many outbox rows are still unpublished;
// exported as the backlog gauge.
func (r *Repository) CountPendingOutbox(ctx context.Context) (int64, error) {
	var count int64
	err := r.pool.QueryRow(ctx, `
		SELECT count(1)
		FROM outbox_raw_events
		WHERE published_at IS NULL
	`).Scan(&count)
	return count, err
}

// RecordFailure best-effort logs a pipeline failure to ingest_failures for
// post-mortem queries. Errors inserting the failure row are deliberately
// swallowed — the failure being recorded must not mask the original error.
func (r *Repository) RecordFailure(ctx context.Context, pipeline string, ledgerSeq int64, sourceName string, runErr error, retriable bool) {
	_, _ = r.pool.Exec(ctx, `
		INSERT INTO ingest_failures (pipeline, ledger_seq, source_name, error_text, retriable)
		VALUES ($1,$2,$3,$4,$5)
	`, pipeline, ledgerSeq, sourceName, runErr.Error(), retriable)
}

// LatestRawLedger returns the highest ledger present in raw_ledgers, or
// false when bronze is empty. This is the tip the fold tails toward.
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

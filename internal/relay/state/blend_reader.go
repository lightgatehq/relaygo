package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type BlendStateReader interface {
	ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error)
}

type BlendFixtureStateReader struct {
	reader *blendDBStateReader
}

type BlendSnapshotStateReader struct {
	reader *blendDBStateReader
}

type blendDBStateReader struct {
	pool              *pgxpool.Pool
	ttl               time.Duration
	table             string
	syncPipeline      string
	requireCheckpoint bool
	mu                sync.Mutex
	cache             map[int64]cacheEntry
}

type cacheEntry struct {
	state    *contractsv1.LedgerState
	cachedAt time.Time
}

type CoverageUnavailableError struct {
	Table     string
	LedgerSeq int64
}

func (e *CoverageUnavailableError) Error() string {
	return fmt.Sprintf("blend state coverage unavailable in %s at or before ledger %d", e.Table, e.LedgerSeq)
}

func IsCoverageUnavailable(err error) bool {
	var target *CoverageUnavailableError
	return errors.As(err, &target)
}

func NewBlendFixtureStateReader(pool *pgxpool.Pool, ttl time.Duration) *BlendFixtureStateReader {
	return &BlendFixtureStateReader{
		reader: newBlendDBStateReader(pool, ttl, "relay_blend_state_fixtures"),
	}
}

func NewBlendSnapshotStateReader(pool *pgxpool.Pool, ttl time.Duration, syncPipeline string) *BlendSnapshotStateReader {
	return &BlendSnapshotStateReader{
		reader: newBlendDBStateReader(pool, ttl, "relay_blend_state_snapshots", syncPipeline),
	}
}

func newBlendDBStateReader(pool *pgxpool.Pool, ttl time.Duration, table string, syncPipeline ...string) *blendDBStateReader {
	pipeline := ""
	if len(syncPipeline) > 0 {
		pipeline = syncPipeline[0]
	}
	return &blendDBStateReader{
		pool:              pool,
		ttl:               ttl,
		table:             table,
		syncPipeline:      pipeline,
		requireCheckpoint: table == "relay_blend_state_snapshots" && pipeline != "",
		cache:             map[int64]cacheEntry{},
	}
}

func (r *BlendFixtureStateReader) ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	return r.reader.readLedgerState(ctx, ledgerSeq)
}

func (r *BlendSnapshotStateReader) ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	return r.reader.readLedgerState(ctx, ledgerSeq)
}

func (r *blendDBStateReader) readLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	if r.requireCheckpoint {
		var checkpoint int64
		err := r.pool.QueryRow(ctx, `
			SELECT last_ledger
			FROM relay_blend_state_sync_checkpoints
			WHERE pipeline = $1
		`, r.syncPipeline).Scan(&checkpoint)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, &CoverageUnavailableError{
					Table:     "relay_blend_state_sync_checkpoints",
					LedgerSeq: ledgerSeq,
				}
			}
			return nil, fmt.Errorf("read blend state-sync checkpoint %s: %w", r.syncPipeline, err)
		}
		if checkpoint < ledgerSeq {
			return nil, &CoverageUnavailableError{
				Table:     "relay_blend_state_sync_checkpoints",
				LedgerSeq: ledgerSeq,
			}
		}
	}

	r.mu.Lock()
	if cached, ok := r.cache[ledgerSeq]; ok && time.Since(cached.cachedAt) <= r.ttl {
		r.mu.Unlock()
		return cached.state, nil
	}
	r.mu.Unlock()

	var snapshotLedger int64
	var raw json.RawMessage
	query := fmt.Sprintf(`
		SELECT ledger_seq, state_json
		FROM %s
		WHERE ledger_seq <= $1
		ORDER BY ledger_seq DESC
		LIMIT 1
	`, r.table)
	err := r.pool.QueryRow(ctx, query, ledgerSeq).Scan(&snapshotLedger, &raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, &CoverageUnavailableError{
				Table:     r.table,
				LedgerSeq: ledgerSeq,
			}
		}
		return nil, fmt.Errorf("read blend state from %s at or before ledger %d: %w", r.table, ledgerSeq, err)
	}
	if r.requireCheckpoint && snapshotLedger < ledgerSeq {
		return nil, &CoverageUnavailableError{
			Table:     r.table,
			LedgerSeq: ledgerSeq,
		}
	}

	var state contractsv1.LedgerState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("decode blend state from %s: %w", r.table, err)
	}

	r.mu.Lock()
	r.cache[ledgerSeq] = cacheEntry{
		state:    &state,
		cachedAt: time.Now().UTC(),
	}
	r.mu.Unlock()

	return &state, nil
}

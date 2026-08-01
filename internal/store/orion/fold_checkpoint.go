package orion

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func putFoldCheckpoints(ctx context.Context, tx pgx.Tx, cursorName string, checkpoints []FoldCheckpoint) error {
	for _, checkpoint := range checkpoints {
		if checkpoint.AdapterID == "" || checkpoint.LedgerSeq <= 0 || checkpoint.StateVersion <= 0 || checkpoint.ConfigFingerprint == "" || len(checkpoint.StateJSON) == 0 || checkpoint.StateChecksum == "" {
			return fmt.Errorf("invalid fold checkpoint for adapter %q ledger %d", checkpoint.AdapterID, checkpoint.LedgerSeq)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO relay_fold_checkpoints (
				cursor_name, adapter_id, ledger, state_version,
				config_fingerprint, state_json, state_checksum
			) VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (cursor_name, adapter_id, ledger) DO UPDATE SET
				state_version = EXCLUDED.state_version,
				config_fingerprint = EXCLUDED.config_fingerprint,
				state_json = EXCLUDED.state_json,
				state_checksum = EXCLUDED.state_checksum,
				created_at = now()
		`, cursorName, checkpoint.AdapterID, checkpoint.LedgerSeq,
			checkpoint.StateVersion, checkpoint.ConfigFingerprint, checkpoint.StateJSON, checkpoint.StateChecksum); err != nil {
			return fmt.Errorf("put fold checkpoint %s/%d: %w", checkpoint.AdapterID, checkpoint.LedgerSeq, err)
		}
	}
	return nil
}

// LoadedFoldCheckpoint is a FoldCheckpoint read back with its cursor
// identity; the resume path verifies fingerprint and checksum before
// trusting StateJSON.
type LoadedFoldCheckpoint struct {
	CursorName        string
	AdapterID         string
	LedgerSeq         int64
	StateVersion      int
	ConfigFingerprint string
	StateJSON         []byte
	StateChecksum     string
}

// ListFoldCheckpointLedgers lists the distinct fold-checkpoint ledgers stored
// for a cursor strictly inside (start, end), ascending. Read-only: it is the
// chunk planner's input — the split points a chunked replay may seed from
// (checkpoints AT start or end are useless as splits, hence the open interval).
func (s *Store) ListFoldCheckpointLedgers(ctx context.Context, cursorName string, start, end int64) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ledger
		FROM relay_fold_checkpoints
		WHERE cursor_name = $1 AND ledger > $2 AND ledger < $3
		ORDER BY ledger
	`, cursorName, start, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var ledger int64
		if err := rows.Scan(&ledger); err != nil {
			return nil, err
		}
		out = append(out, ledger)
	}
	return out, rows.Err()
}

// LoadLatestFoldCheckpoints returns every adapter's checkpoint at the
// newest checkpoint ledger at or before atOrBefore (0 means newest
// overall) for the cursor — the seed a chunked replay resumes from.
func (s *Store) LoadLatestFoldCheckpoints(ctx context.Context, cursorName string, atOrBefore int64) ([]LoadedFoldCheckpoint, error) {
	rows, err := s.pool.Query(ctx, `
		WITH latest AS (
			SELECT max(ledger) AS ledger
			FROM relay_fold_checkpoints
			WHERE cursor_name = $1 AND ($2 <= 0 OR ledger <= $2)
		)
		SELECT c.cursor_name, c.adapter_id, c.ledger, c.state_version,
		       c.config_fingerprint, c.state_json, c.state_checksum
		FROM relay_fold_checkpoints c
		JOIN latest l ON l.ledger = c.ledger
		WHERE c.cursor_name = $1
		ORDER BY c.adapter_id
	`, cursorName, atOrBefore)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LoadedFoldCheckpoint
	for rows.Next() {
		var checkpoint LoadedFoldCheckpoint
		if err := rows.Scan(&checkpoint.CursorName, &checkpoint.AdapterID, &checkpoint.LedgerSeq,
			&checkpoint.StateVersion, &checkpoint.ConfigFingerprint, &checkpoint.StateJSON,
			&checkpoint.StateChecksum); err != nil {
			return nil, err
		}
		out = append(out, checkpoint)
	}
	return out, rows.Err()
}

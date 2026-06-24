package blendstate

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) ValidateSchema(ctx context.Context) error {
	required := map[string][]string{
		"raw_ledgers":                          {"ledger_seq", "close_time", "raw_meta", "contract_event_count"},
		"raw_contract_events":                  {"ledger_seq", "contract_id", "topic"},
		"relay_blend_state_snapshots":          {"ledger_seq", "state_json"},
		"relay_blend_state_sync_checkpoints":   {"pipeline", "last_ledger", "last_snapshot_ledger"},
		"relay_blend_contract_data_entries":    {"contract_id", "key_hash", "key_xdr", "durability", "value_xdr", "live"},
		"relay_blend_discovered_contracts":     {"contract_id", "kind", "first_seen_ledger", "last_seen_ledger", "live"},
		"relay_blend_state_sync_failures":      {"pipeline", "ledger_seq", "error_text"},
		"relay_blend_typed_pools":              {"contract_id", "state_json", "last_ledger_seq"},
		"relay_blend_typed_reserves":           {"pool_contract_id", "asset_id", "state_json", "last_ledger_seq"},
		"relay_blend_typed_user_positions":     {"address", "pool_contract_id", "asset_id", "position_type", "state_json", "last_ledger_seq"},
		"relay_blend_typed_backstop_pools":     {"pool_contract_id", "state_json", "last_ledger_seq"},
		"relay_blend_typed_backstop_positions": {"address", "pool_contract_id", "state_json", "last_ledger_seq"},
		"relay_blend_typed_deltas":             {"ledger_seq", "entity_type", "entity_key", "live", "state_json"},
	}
	missing := make([]string, 0)
	for table, columns := range required {
		var exists bool
		if err := r.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+table).Scan(&exists); err != nil {
			return fmt.Errorf("check table %s: %w", table, err)
		}
		if !exists {
			missing = append(missing, table)
			continue
		}
		rows, err := r.pool.Query(ctx, `
			SELECT column_name
			FROM unnest($1::text[]) AS c(column_name)
			WHERE NOT EXISTS (
				SELECT 1
				FROM information_schema.columns
				WHERE table_schema = 'public'
				  AND table_name = $2
				  AND column_name = c.column_name
			)
			ORDER BY column_name
		`, columns, table)
		if err != nil {
			return fmt.Errorf("check columns %s: %w", table, err)
		}
		for rows.Next() {
			var column string
			if err := rows.Scan(&column); err != nil {
				rows.Close()
				return fmt.Errorf("scan missing column %s: %w", table, err)
			}
			missing = append(missing, table+"."+column)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate missing columns %s: %w", table, err)
		}
		rows.Close()
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required schema entries: %s", strings.Join(missing, ", "))
	}
	return nil
}

func (r *Repository) GetCheckpoint(ctx context.Context, pipeline string) (SyncCheckpoint, bool, error) {
	var cp SyncCheckpoint
	err := r.pool.QueryRow(ctx, `
		SELECT last_ledger, last_snapshot_ledger
		FROM relay_blend_state_sync_checkpoints
		WHERE pipeline = $1
	`, pipeline).Scan(&cp.LastLedger, &cp.LastSnapshotLedger)
	if err != nil {
		if err == pgx.ErrNoRows {
			return SyncCheckpoint{}, false, nil
		}
		return SyncCheckpoint{}, false, err
	}
	return cp, true, nil
}

func (r *Repository) LatestRawLedger(ctx context.Context) (int64, bool, error) {
	var latest *int64
	err := r.pool.QueryRow(ctx, `SELECT max(ledger_seq) FROM raw_ledgers`).Scan(&latest)
	if err != nil {
		return 0, false, err
	}
	if latest == nil {
		return 0, false, nil
	}
	return *latest, true, nil
}

func (r *Repository) ListRawLedgerMeta(ctx context.Context, fromLedger, toLedger int64, limit int) ([]RawLedgerMeta, error) {
	query := `
		SELECT ledger_seq, close_time, raw_meta, contract_event_count
		FROM raw_ledgers
		WHERE ledger_seq >= $1
	`
	args := []any{fromLedger}
	if toLedger > 0 {
		query += ` AND ledger_seq <= $2`
		args = append(args, toLedger)
	}
	query += ` ORDER BY ledger_seq ASC LIMIT $` + fmt.Sprint(len(args)+1)
	args = append(args, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]RawLedgerMeta, 0, limit)
	for rows.Next() {
		var ledger RawLedgerMeta
		if err := rows.Scan(&ledger.LedgerSeq, &ledger.CloseTime, &ledger.RawMeta, &ledger.ContractEventCount); err != nil {
			return nil, err
		}
		out = append(out, ledger)
	}
	return out, rows.Err()
}

func (r *Repository) LoadLiveContractData(ctx context.Context) ([]ContractDataChange, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT contract_id, key_hash, key_xdr, key_json, durability, value_xdr, value_json, last_change_type, live
		FROM relay_blend_contract_data_entries
		WHERE live = true
		ORDER BY contract_id ASC, durability ASC, key_hash ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ContractDataChange, 0, 1024)
	for rows.Next() {
		var change ContractDataChange
		if err := rows.Scan(
			&change.ContractID,
			&change.KeyHash,
			&change.KeyXDR,
			&change.KeyJSON,
			&change.Durability,
			&change.ValueXDR,
			&change.ValueJSON,
			&change.ChangeType,
			&change.Live,
		); err != nil {
			return nil, err
		}
		out = append(out, change)
	}
	return out, rows.Err()
}

func (r *Repository) LoadRelevantLiveContractData(ctx context.Context, contractIDs []string) ([]ContractDataChange, error) {
	if len(contractIDs) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT contract_id, key_hash, key_xdr, key_json, durability, value_xdr, value_json, last_change_type, live
		FROM relay_blend_contract_data_entries
		WHERE live = true
		  AND contract_id = ANY($1::text[])
		ORDER BY contract_id ASC, durability ASC, key_hash ASC
	`, contractIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ContractDataChange, 0, 1024)
	for rows.Next() {
		var change ContractDataChange
		if err := rows.Scan(
			&change.ContractID,
			&change.KeyHash,
			&change.KeyXDR,
			&change.KeyJSON,
			&change.Durability,
			&change.ValueXDR,
			&change.ValueJSON,
			&change.ChangeType,
			&change.Live,
		); err != nil {
			return nil, err
		}
		if isTypedBlendContractData(change) {
			out = append(out, change)
		}
	}
	return out, rows.Err()
}

func (r *Repository) LoadDiscoveredContracts(ctx context.Context) ([]DiscoveredContract, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT contract_id, kind, first_seen_ledger, last_seen_ledger, metadata
		FROM relay_blend_discovered_contracts
		WHERE live = true
		ORDER BY kind ASC, contract_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]DiscoveredContract, 0, 32)
	for rows.Next() {
		var item DiscoveredContract
		if err := rows.Scan(&item.ContractID, &item.Kind, &item.FirstSeenLedger, &item.LastSeenLedger, &item.Metadata); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (r *Repository) LedgerHasBlendActivity(ctx context.Context, ledgerSeq int64, contractIDs []string) (bool, error) {
	topicPredicate := `
		lower(coalesce(topic,'')) LIKE '%blend%'
		OR lower(coalesce(topic,'')) LIKE '%backstop%'
		OR lower(coalesce(topic,'')) LIKE '%pool%'
		OR lower(coalesce(topic,'')) LIKE '%supply%'
		OR lower(coalesce(topic,'')) LIKE '%borrow%'
		OR lower(coalesce(topic,'')) LIKE '%repay%'
		OR lower(coalesce(topic,'')) LIKE '%withdraw%'
		OR lower(coalesce(topic,'')) LIKE '%liquid%'
	`
	var found bool
	if len(contractIDs) > 0 {
		err := r.pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT EXISTS (
				SELECT 1
				FROM raw_contract_events
				WHERE ledger_seq = $1
				  AND (contract_id = ANY($2::text[]) OR %s)
			)
		`, topicPredicate), ledgerSeq, contractIDs).Scan(&found)
		return found, err
	}

	err := r.pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1
			FROM raw_contract_events
			WHERE ledger_seq = $1
			  AND (%s)
		)
	`, topicPredicate), ledgerSeq).Scan(&found)
	return found, err
}

func (r *Repository) PersistLedger(ctx context.Context, pipeline string, ledger RawLedgerMeta, changes []ContractDataChange, discovered []DiscoveredContract, typed TypedLedgerStateChanges, snapshot *contractsv1.LedgerState) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if err := r.upsertContractDataEntriesTx(ctx, tx, changes, ledger.LedgerSeq); err != nil {
		return err
	}

	if err := r.upsertDiscoveredContractsTx(ctx, tx, discovered); err != nil {
		return err
	}

	if err := r.persistTypedStateTx(ctx, tx, ledger.LedgerSeq, typed); err != nil {
		return err
	}

	lastSnapshotLedger := int64(0)
	if snapshot != nil {
		raw, err := json.Marshal(snapshot)
		if err != nil {
			return fmt.Errorf("marshal ledger state snapshot: %w", err)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO relay_blend_state_snapshots (ledger_seq, state_json, created_at)
			VALUES ($1,$2,now())
			ON CONFLICT (ledger_seq) DO UPDATE SET
				state_json = EXCLUDED.state_json,
				created_at = now()
		`, ledger.LedgerSeq, raw)
		if err != nil {
			return fmt.Errorf("upsert relay snapshot: %w", err)
		}
		lastSnapshotLedger = ledger.LedgerSeq
	}

	if lastSnapshotLedger > 0 {
		_, err = tx.Exec(ctx, `
			INSERT INTO relay_blend_state_sync_checkpoints (pipeline, last_ledger, last_snapshot_ledger, updated_at)
			VALUES ($1,$2,$3,now())
			ON CONFLICT (pipeline) DO UPDATE SET
				last_ledger = EXCLUDED.last_ledger,
				last_snapshot_ledger = EXCLUDED.last_snapshot_ledger,
				updated_at = now()
		`, pipeline, ledger.LedgerSeq, lastSnapshotLedger)
	} else {
		_, err = tx.Exec(ctx, `
			INSERT INTO relay_blend_state_sync_checkpoints (pipeline, last_ledger, last_snapshot_ledger, updated_at)
			VALUES ($1,$2,0,now())
			ON CONFLICT (pipeline) DO UPDATE SET
				last_ledger = EXCLUDED.last_ledger,
				last_snapshot_ledger = relay_blend_state_sync_checkpoints.last_snapshot_ledger,
				updated_at = now()
		`, pipeline, ledger.LedgerSeq)
	}
	if err != nil {
		return fmt.Errorf("advance state-sync checkpoint: %w", err)
	}

	return tx.Commit(ctx)
}

func (r *Repository) UpsertContractDataEntries(ctx context.Context, changes []ContractDataChange, fallbackLedgerSeq int64) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := r.upsertContractDataEntriesTx(ctx, tx, changes, fallbackLedgerSeq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) UpsertTypedState(ctx context.Context, ledgerSeq int64, typed TypedLedgerStateChanges) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := r.persistTypedStateTx(ctx, tx, ledgerSeq, typed); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) upsertContractDataEntriesTx(ctx context.Context, tx pgx.Tx, changes []ContractDataChange, fallbackLedgerSeq int64) error {
	batch := &pgx.Batch{}
	for _, change := range changes {
		ledgerSeq := fallbackLedgerSeq
		if change.LastModifiedLedger > 0 {
			ledgerSeq = int64(change.LastModifiedLedger)
		}
		if change.Live {
			batch.Queue(`
				INSERT INTO relay_blend_contract_data_entries (
					contract_id, key_hash, key_xdr, key_json, durability,
					value_xdr, value_json, last_ledger_seq, last_change_type,
					live, updated_at
				)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,true,now())
				ON CONFLICT (contract_id, key_hash, durability) DO UPDATE SET
					key_xdr = EXCLUDED.key_xdr,
					key_json = EXCLUDED.key_json,
					value_xdr = EXCLUDED.value_xdr,
					value_json = EXCLUDED.value_json,
					last_ledger_seq = EXCLUDED.last_ledger_seq,
					last_change_type = EXCLUDED.last_change_type,
					live = true,
					updated_at = now()
			`, change.ContractID, change.KeyHash, change.KeyXDR, change.KeyJSON, change.Durability, change.ValueXDR, change.ValueJSON, ledgerSeq, change.ChangeType)
			continue
		}
		batch.Queue(`
			INSERT INTO relay_blend_contract_data_entries (
				contract_id, key_hash, key_xdr, key_json, durability,
				value_xdr, value_json, last_ledger_seq, last_change_type,
				live, updated_at
			)
			VALUES ($1,$2,$3,$4,$5,NULL,'null'::jsonb,$6,$7,false,now())
			ON CONFLICT (contract_id, key_hash, durability) DO UPDATE SET
				last_ledger_seq = EXCLUDED.last_ledger_seq,
				last_change_type = EXCLUDED.last_change_type,
				value_xdr = NULL,
				value_json = 'null'::jsonb,
				live = false,
				updated_at = now()
		`, change.ContractID, change.KeyHash, change.KeyXDR, change.KeyJSON, change.Durability, ledgerSeq, change.ChangeType)
	}
	return execBatch(ctx, tx, batch, "upsert contract-data entries")
}

func (r *Repository) UpsertDiscoveredContracts(ctx context.Context, discovered []DiscoveredContract) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := r.upsertDiscoveredContractsTx(ctx, tx, discovered); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) upsertDiscoveredContractsTx(ctx context.Context, tx pgx.Tx, discovered []DiscoveredContract) error {
	batch := &pgx.Batch{}
	for _, item := range discovered {
		if item.ContractID == "" || item.Kind == "" {
			continue
		}
		metadata := item.Metadata
		if len(metadata) == 0 {
			metadata = json.RawMessage(`{}`)
		}
		batch.Queue(`
			INSERT INTO relay_blend_discovered_contracts (
				contract_id, kind, first_seen_ledger, last_seen_ledger, live, metadata, updated_at
			)
			VALUES ($1,$2,$3,$4,true,$5,now())
			ON CONFLICT (contract_id) DO UPDATE SET
				kind = CASE
					WHEN relay_blend_discovered_contracts.kind = 'contract' AND EXCLUDED.kind <> 'contract' THEN EXCLUDED.kind
					ELSE relay_blend_discovered_contracts.kind
				END,
				first_seen_ledger = LEAST(relay_blend_discovered_contracts.first_seen_ledger, EXCLUDED.first_seen_ledger),
				last_seen_ledger = GREATEST(relay_blend_discovered_contracts.last_seen_ledger, EXCLUDED.last_seen_ledger),
				live = true,
				metadata = CASE
					WHEN EXCLUDED.metadata = '{}'::jsonb THEN relay_blend_discovered_contracts.metadata
					ELSE EXCLUDED.metadata
				END,
				updated_at = now()
		`, item.ContractID, item.Kind, item.FirstSeenLedger, item.LastSeenLedger, metadata)
	}
	return execBatch(ctx, tx, batch, "upsert discovered contracts")
}

func (r *Repository) persistTypedStateTx(ctx context.Context, tx pgx.Tx, ledgerSeq int64, typed TypedLedgerStateChanges) error {
	batch := &pgx.Batch{}
	for _, pool := range typed.Pools {
		raw, err := json.Marshal(pool)
		if err != nil {
			return fmt.Errorf("marshal typed pool: %w", err)
		}
		batch.Queue(`
			INSERT INTO relay_blend_typed_pools (contract_id, state_json, last_ledger_seq, updated_at)
			VALUES ($1,$2,$3,now())
			ON CONFLICT (contract_id) DO UPDATE SET
				state_json = EXCLUDED.state_json,
				last_ledger_seq = EXCLUDED.last_ledger_seq,
				updated_at = now()
		`, pool.ContractID, raw, ledgerSeq)
	}
	for _, reserve := range typed.Reserves {
		raw, err := json.Marshal(reserve.Reserve)
		if err != nil {
			return fmt.Errorf("marshal typed reserve: %w", err)
		}
		batch.Queue(`
			INSERT INTO relay_blend_typed_reserves (pool_contract_id, asset_id, state_json, last_ledger_seq, updated_at)
			VALUES ($1,$2,$3,$4,now())
			ON CONFLICT (pool_contract_id, asset_id) DO UPDATE SET
				state_json = EXCLUDED.state_json,
				last_ledger_seq = EXCLUDED.last_ledger_seq,
				updated_at = now()
		`, reserve.PoolContractID, reserve.Reserve.AssetID, raw, ledgerSeq)
	}
	for _, key := range typed.DeleteReserves {
		batch.Queue(`DELETE FROM relay_blend_typed_reserves WHERE pool_contract_id = $1 AND asset_id = $2`, key.PoolContractID, key.AssetID)
	}
	for _, user := range typed.UserPositions {
		batch.Queue(`DELETE FROM relay_blend_typed_user_positions WHERE address = $1 AND pool_contract_id = $2`, user.Address, user.PoolContractID)
		for _, pos := range user.Positions {
			raw, err := json.Marshal(pos)
			if err != nil {
				return fmt.Errorf("marshal typed user position: %w", err)
			}
			batch.Queue(`
				INSERT INTO relay_blend_typed_user_positions (
					address, pool_contract_id, asset_id, position_type, state_json, last_ledger_seq, updated_at
				)
				VALUES ($1,$2,$3,$4,$5,$6,now())
				ON CONFLICT (address, pool_contract_id, asset_id, position_type) DO UPDATE SET
					state_json = EXCLUDED.state_json,
					last_ledger_seq = EXCLUDED.last_ledger_seq,
					updated_at = now()
			`, pos.Address, pos.PoolContractID, pos.AssetID, string(pos.PositionType), raw, ledgerSeq)
		}
	}
	for _, key := range typed.DeleteUserPositions {
		batch.Queue(`DELETE FROM relay_blend_typed_user_positions WHERE address = $1 AND pool_contract_id = $2`, key.Address, key.PoolContractID)
	}
	for _, pool := range typed.BackstopPools {
		raw, err := json.Marshal(pool)
		if err != nil {
			return fmt.Errorf("marshal typed backstop pool: %w", err)
		}
		batch.Queue(`
			INSERT INTO relay_blend_typed_backstop_pools (pool_contract_id, state_json, last_ledger_seq, updated_at)
			VALUES ($1,$2,$3,now())
			ON CONFLICT (pool_contract_id) DO UPDATE SET
				state_json = EXCLUDED.state_json,
				last_ledger_seq = EXCLUDED.last_ledger_seq,
				updated_at = now()
		`, pool.PoolContractID, raw, ledgerSeq)
	}
	for _, poolID := range typed.DeleteBackstopPools {
		batch.Queue(`DELETE FROM relay_blend_typed_backstop_pools WHERE pool_contract_id = $1`, poolID)
	}
	for _, pos := range typed.BackstopPositions {
		raw, err := json.Marshal(pos)
		if err != nil {
			return fmt.Errorf("marshal typed backstop position: %w", err)
		}
		batch.Queue(`
			INSERT INTO relay_blend_typed_backstop_positions (address, pool_contract_id, state_json, last_ledger_seq, updated_at)
			VALUES ($1,$2,$3,$4,now())
			ON CONFLICT (address, pool_contract_id) DO UPDATE SET
				state_json = EXCLUDED.state_json,
				last_ledger_seq = EXCLUDED.last_ledger_seq,
				updated_at = now()
		`, pos.Address, pos.PoolContractID, raw, ledgerSeq)
	}
	for _, key := range typed.DeleteBackstopPosition {
		batch.Queue(`DELETE FROM relay_blend_typed_backstop_positions WHERE address = $1 AND pool_contract_id = $2`, key.Address, key.PoolContractID)
	}
	for _, delta := range typed.Deltas {
		batch.Queue(`
			INSERT INTO relay_blend_typed_deltas (ledger_seq, entity_type, entity_key, live, state_json, created_at)
			VALUES ($1,$2,$3,$4,$5,now())
			ON CONFLICT (ledger_seq, entity_type, entity_key) DO UPDATE SET
				live = EXCLUDED.live,
				state_json = EXCLUDED.state_json,
				created_at = now()
		`, ledgerSeq, delta.EntityType, delta.EntityKey, delta.Live, delta.StateJSON)
	}
	return execBatch(ctx, tx, batch, "persist typed Blend state")
}

func execBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch, label string) error {
	if batch.Len() == 0 {
		return nil
	}
	br := tx.SendBatch(ctx, batch)
	defer br.Close()
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
	}
	return nil
}

func (r *Repository) RecordFailure(ctx context.Context, pipeline string, ledgerSeq int64, runErr error) {
	_, _ = r.pool.Exec(ctx, `
		INSERT INTO relay_blend_state_sync_failures (pipeline, ledger_seq, error_text)
		VALUES ($1,$2,$3)
	`, pipeline, ledgerSeq, runErr.Error())
}

func (r *Repository) CountLiveContractData(ctx context.Context) (int64, error) {
	var count int64
	err := r.pool.QueryRow(ctx, `SELECT count(1) FROM relay_blend_contract_data_entries WHERE live = true`).Scan(&count)
	return count, err
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

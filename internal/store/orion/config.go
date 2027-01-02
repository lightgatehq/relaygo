package orion

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// The relay's generic config-storage engine. It persists and reloads opaque
// adapter ConfigRecords keyed by (entity_key, ledger) in a per-kind table, never
// decoding the jsonb payload. The kind->table routing comes from the adapter's
// declared ConfigSchema (handed to the writer at construction), so the store
// imports no protocol package and knows nothing about what a record means.

// configKindTables maps ConfigRecord.Kind to its physical table, derived from the
// adapter-declared schemas. Table names are manifest constants, never request
// input, so interpolating them into DDL-free DML is safe.
func configKindTables(schemas []bindings.ConfigTableSchema) map[string]string {
	tables := make(map[string]string, len(schemas))
	for _, schema := range schemas {
		if schema.Kind != "" && schema.Table != "" {
			tables[schema.Kind] = schema.Table
		}
	}
	return tables
}

// putConfig writes this ledger's config records inside the caller's transaction so
// they commit atomically with the per-ledger gold snapshots and the cursor. It is
// append-on-change: the adapter emits a record only when a config key changed
// on-chain, so a plain keyed upsert is the whole write. Re-folding a ledger
// overwrites the same (entity_key, ledger) row in place, keeping a reprojection
// byte-identical. A removed record is a tombstone the reload skips.
func (s *Store) putConfig(ctx context.Context, tx pgx.Tx, records []bindings.ConfigRecord) error {
	for _, rec := range records {
		table, ok := s.configTables[rec.Kind]
		if !ok {
			// A kind with no declared table is not persistable here; skip rather than
			// fail the ledger, so an adapter can emit richer kinds than a host stores.
			continue
		}
		if write, err := s.trustGate(trustConfig, rec.Kind); err != nil {
			return err
		} else if !write {
			continue
		}
		payload := rec.Payload
		if len(payload) == 0 {
			payload = []byte("{}")
		}
		query := fmt.Sprintf(`
			INSERT INTO %s (entity_key, ledger, payload, removed, observed_at)
			VALUES ($1, $2, $3::jsonb, $4, now())
			ON CONFLICT (entity_key, ledger) DO UPDATE SET
				payload = EXCLUDED.payload,
				removed = EXCLUDED.removed,
				observed_at = EXCLUDED.observed_at
		`, table)
		if _, err := tx.Exec(ctx, query, rec.EntityKey, int64(rec.Ledger), payload, rec.Removed); err != nil {
			return fmt.Errorf("put config %s/%s: %w", rec.Kind, rec.EntityKey, err)
		}
	}
	return nil
}

// LoadConfig returns the latest non-removed record per (kind, entity_key) across
// the writer's configured kinds — the cold-start hydration input. Tombstoned
// entities are excluded (their latest record is removed). The payload is returned
// verbatim; the store never decodes it.
func (s *Store) LoadConfig(ctx context.Context) ([]bindings.ConfigRecord, error) {
	out := make([]bindings.ConfigRecord, 0)
	for kind, table := range s.configTables {
		query := fmt.Sprintf(`
			SELECT entity_key, ledger, payload
			FROM (
				SELECT DISTINCT ON (entity_key) entity_key, ledger, payload, removed
				FROM %s
				ORDER BY entity_key, ledger DESC
			) latest
			WHERE NOT removed
			ORDER BY entity_key
		`, table)
		rows, err := s.pool.Query(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("load config %s: %w", kind, err)
		}
		for rows.Next() {
			var (
				entityKey string
				ledger    int64
				payload   []byte
			)
			if err := rows.Scan(&entityKey, &ledger, &payload); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan config %s: %w", kind, err)
			}
			out = append(out, bindings.ConfigRecord{
				Kind:      kind,
				EntityKey: entityKey,
				Ledger:    uint32(ledger),
				Payload:   payload,
			})
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("iterate config %s: %w", kind, err)
		}
		rows.Close()
	}
	return out, nil
}

// LoadConfigKindAsOf returns, for one config kind, the record in force at
// ledger per entity_key (its latest at or before ledger), tombstones
// excluded. Restored verified builds are read this way, as of the resume
// point, never as of whatever gold folded last.
func (s *Store) LoadConfigKindAsOf(ctx context.Context, kind string, ledger int64) ([]bindings.ConfigRecord, error) {
	table, ok := s.configTables[kind]
	if !ok {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT entity_key, ledger, payload
		FROM (
			SELECT DISTINCT ON (entity_key) entity_key, ledger, payload, removed
			FROM %s
			WHERE ledger <= $1
			ORDER BY entity_key, ledger DESC
		) latest
		WHERE NOT removed
		ORDER BY entity_key
	`, table), ledger)
	if err != nil {
		return nil, fmt.Errorf("load config %s as of %d: %w", kind, ledger, err)
	}
	defer rows.Close()
	var out []bindings.ConfigRecord
	for rows.Next() {
		var entityKey string
		var l int64
		var payload []byte
		if err := rows.Scan(&entityKey, &l, &payload); err != nil {
			return nil, err
		}
		out = append(out, bindings.ConfigRecord{Kind: kind, EntityKey: entityKey, Ledger: uint32(l), Payload: payload})
	}
	return out, rows.Err()
}

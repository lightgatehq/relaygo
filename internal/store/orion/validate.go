package orion

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// goldSchemaColumns is the column-level gold contract: every gold object Orion
// reads, listed with the columns its src/repo/*.rs SELECT.
//
// Current state for the three valued entities is served by the DISTINCT ON views
// over the snapshot history — blend_position_snapshots_current, blend_reserve_snapshots_current
// and position_summary_snapshots_current — not by plain current-state tables (those
// were dropped once the relay began writing snapshots only). to_regclass and
// information_schema.columns resolve views as well as tables, so the same
// column-level check guards the view surface; the underlying *_snapshots tables are
// also guarded so the views always have a backing.
//
// Column lists are derived from the consumer-owned SSOT
// (orion.lightgate.xyz/docs/orion_schema.sql) and mirror relay's own migrations.
// The b_rate / d_rate accumulators live on blend_reserve_snapshots (the materialized
// per-ledger reserve table, migrations 004+008) — the exact columns Orion's
// PgProtocolsRepo and the oracle depend on; transaction_decodes carries the
// ledger / succeeded / close_time Orion's transactions reader reads.
var goldSchemaColumns = map[string][]string{
	"blend_position_snapshots_current": {
		"address", "protocol", "contract", "asset_id", "position_type",
		"share_amount", "asset_amount", "usd_value", "apy", "metadata", "ledger",
	},
	"position_summary_snapshots_current": {
		"address", "protocol", "health_factor", "net_apy", "borrow_limit_pct",
		"borrow_cap_usd", "deposited_usd", "borrowed_usd", "effective_collateral_usd",
		"effective_liability_usd", "net_apy_weight_usd", "liquidation_price",
		"metadata", "ledger",
	},
	"blend_position_snapshots": {
		"time", "address", "protocol", "contract", "asset_id", "position_type",
		"share_amount", "asset_amount", "usd_value", "apy", "ledger", "metadata",
	},
	"cursors": {
		"name", "kind", "ledger", "event_index", "paging_token", "polled_at",
	},
	"assets": {
		"contract_id", "symbol", "name", "decimals", "asset_type", "issuer",
		"tags", "price_usd", "price_source", "price_ledger", "metadata",
	},
	"contracts": {
		"address", "protocol", "contract_type", "name", "version", "wasm_hash",
		"status", "position_types", "metadata",
	},
	"blend_activities": {
		"id", "address", "protocol", "activity_type", "contract", "asset_id",
		"asset_symbol", "amount", "usd_value", "share_amount", "share_type",
		"counterparty", "metadata", "tx_hash", "ledger", "event_index", "timestamp",
	},
	"adapter_health": {
		"adapter_id", "status", "contracts_tracked", "last_sync_ledger",
		"last_sync_at", "version", "error", "error_count_1h",
	},
	"protocols": {
		"id", "display_name", "indexing_mode", "has_activity_feed", "adapter_id",
		"supported_position_types", "status", "metadata",
	},
	"protocol_cursor_bindings": {
		"protocol", "purpose", "cursor_name", "metadata",
	},
	"protocol_tvl_buckets": {
		"protocol", "resolution", "bucket_start", "tvl_usd", "ledger", "source",
		"partial", "metadata",
	},
	"blend_reserve_snapshots_current": {
		"protocol", "contract", "asset_id", "total_supplied", "total_borrowed",
		"utilization", "supply_apy", "borrow_apy", "supply_cap", "borrow_cap",
		"c_factor", "l_factor", "oracle_contract", "reserve_config", "metadata",
		"ledger",
	},
	"blend_reserve_accrual_current": {
		"protocol", "contract", "asset_id", "total_supplied", "total_borrowed",
		"utilization", "supply_apy", "borrow_apy", "supply_cap", "borrow_cap",
		"c_factor", "l_factor", "b_rate", "d_rate", "accrual_last_time", "oracle_contract", "reserve_config", "metadata",
		"ledger",
	},
	"blend_reserve_snapshots": {
		"observed_at", "protocol", "contract", "asset_id", "total_supplied",
		"total_borrowed", "utilization", "supply_apy", "borrow_apy", "supply_cap",
		"borrow_cap", "c_factor", "l_factor", "b_rate", "d_rate", "accrual_last_time", "oracle_contract",
		"reserve_config", "metadata", "ledger",
	},
	"position_summary_snapshots": {
		"observed_at", "address", "protocol", "deposited_usd", "borrowed_usd",
		"effective_collateral_usd", "effective_liability_usd", "net_apy",
		"net_apy_weight_usd", "health_factor", "borrow_limit_pct", "borrow_cap_usd",
		"liquidation_price", "metadata", "ledger",
	},
	"transaction_decodes": {
		"tx_hash", "ledger", "close_time", "succeeded", "protocols", "summary",
		"decoded_at", "metadata",
	},
}

// ValidateGoldSchema asserts the live gold schema contains every table + column
// the gold contract requires, at column level.
//
// Relay owns the gold DDL and runs the migrate, so it self-checks that its
// migrated schema == the consumer-owned SSOT (orion.lightgate.xyz's
// orion_schema.sql). The guard is COLUMN-level, not table-presence: a real
// b_rate/d_rate drift already exists (Orion's PgProtocolsRepo SELECTs rate
// accumulators that table-existence alone would miss), so a column-granular
// check is the only one that catches it. Reuses the to_regclass +
// information_schema.columns shape; no new CI — it piggybacks the conformance /
// store throwaway-PG standup and is skipped when no test-PG DSN is set.
func (s *Store) ValidateGoldSchema(ctx context.Context) error {
	tables := make([]string, 0, len(goldSchemaColumns))
	for table := range goldSchemaColumns {
		tables = append(tables, table)
	}
	sort.Strings(tables)

	missing := make([]string, 0)
	for _, table := range tables {
		var exists bool
		if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+table).Scan(&exists); err != nil {
			return fmt.Errorf("check gold table %s: %w", table, err)
		}
		if !exists {
			missing = append(missing, table)
			continue
		}

		rows, err := s.pool.Query(ctx, `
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
		`, goldSchemaColumns[table], table)
		if err != nil {
			return fmt.Errorf("check gold columns %s: %w", table, err)
		}
		for rows.Next() {
			var column string
			if err := rows.Scan(&column); err != nil {
				rows.Close()
				return fmt.Errorf("scan missing gold column %s: %w", table, err)
			}
			missing = append(missing, table+"."+column)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate missing gold columns %s: %w", table, err)
		}
		rows.Close()
	}

	if len(missing) > 0 {
		return fmt.Errorf("gold schema drift — missing required entries: %s", strings.Join(missing, ", "))
	}
	return nil
}

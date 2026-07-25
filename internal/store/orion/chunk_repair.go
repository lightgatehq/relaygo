package orion

// Chunk boundary repair: the deterministic second half of the chunked
// replay's change-only contract. Each chunk folds with its change-only
// baseline bounded to its own range (PersistLedgersBounded), so a chunk's
// first emission per key always lands — commit order can no longer skew what
// a chunk writes, but the boundary row is redundant whenever the key's value
// did not actually change across the chunk cut. Once EVERY chunk has
// committed, this pass deletes exactly those rows: per boundary, per key, the
// first row inside the chunk's range whose change-only columns equal the
// key's latest row before the boundary. Deleting only the first row per key
// is sufficient — in-chunk rows already satisfy change-only against each
// other, so the second row differs from the first and therefore from the
// pre-boundary row it equals.
//
// The pass is pure SQL over committed data: identical inputs delete identical
// rows, so running it twice removes nothing the second time and a re-gate
// re-run reproduces byte-identical digests.

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// ChunkBounds is one chunk's inclusive ledger range as planned by the chunked
// replay (chunkPlan.Start/End).
type ChunkBounds struct {
	Start, End int64
}

// boundaryRepairEntity mirrors one change-only snapshot writer: its table,
// identity key columns, and the exact columns the writer's change-only
// comparison covers (observed_at/time and metadata stay excluded, as in the
// writers).
type boundaryRepairEntity struct {
	table   string
	keyCols []string
	cmpCols []string
}

var boundaryRepairEntities = []boundaryRepairEntity{
	{
		table:   "blend_position_snapshots",
		keyCols: []string{"address", "protocol", "contract", "asset_id", "position_type"},
		cmpCols: []string{"share_amount", "asset_amount", "usd_value", "apy"},
	},
	{
		table:   "blend_reserve_snapshots",
		keyCols: []string{"protocol", "contract", "asset_id"},
		cmpCols: []string{
			"total_supplied", "total_borrowed", "utilization", "supply_apy", "borrow_apy",
			"supply_cap", "borrow_cap", "c_factor", "l_factor", "b_rate", "d_rate",
			"oracle_contract", "reserve_config",
		},
	},
	{
		table:   "blend_reserve_emission_snapshots",
		keyCols: []string{"protocol", "contract", "asset_id", "side"},
		cmpCols: []string{"eps", "expiration", "emission_apy", "emission_index", "emission_last_time"},
	},
	{
		table:   "blend_user_emission_snapshots",
		keyCols: []string{"address", "protocol", "contract", "reserve_token_id"},
		cmpCols: []string{"asset_id", "side", "emission_index", "accrued"},
	},
	{
		table:   "blend_backstop_snapshots",
		keyCols: []string{"protocol", "contract"},
		cmpCols: []string{"backstop_contract", "shares", "lp_tokens", "q4w_shares", "q4w_pct", "blnd_amount", "usdc_amount", "usd_value"},
	},
	{
		table:   "position_summary_snapshots",
		keyCols: []string{"address", "protocol"},
		cmpCols: []string{
			"deposited_usd", "borrowed_usd", "effective_collateral_usd", "effective_liability_usd",
			"net_apy", "net_apy_weight_usd", "health_factor", "borrow_limit_pct",
			"borrow_cap_usd", "liquidation_price",
		},
	},
}

// boundaryRepairSQL builds the per-table delete. Table and column names are
// compile-time constants from boundaryRepairEntities, never request input;
// $1/$2 are the chunk's start and end ledgers.
func boundaryRepairSQL(e boundaryRepairEntity) string {
	keys := strings.Join(e.keyCols, ", ")
	joinKeys := func(left, right string) string {
		parts := make([]string, len(e.keyCols))
		for i, k := range e.keyCols {
			parts[i] = fmt.Sprintf("%s.%s = %s.%s", left, k, right, k)
		}
		return strings.Join(parts, " AND ")
	}
	cmpSelect := make([]string, len(e.cmpCols))
	cmpMatch := make([]string, len(e.cmpCols))
	for i, c := range e.cmpCols {
		cmpSelect[i] = "t." + c
		cmpMatch[i] = fmt.Sprintf("prev.%s IS NOT DISTINCT FROM f.%s", c, c)
	}
	return fmt.Sprintf(`
		WITH firsts AS (
			SELECT DISTINCT ON (%[1]s) *
			FROM %[2]s
			WHERE ledger BETWEEN $1 AND $2
			ORDER BY %[1]s, ledger
		)
		DELETE FROM %[2]s d
		USING firsts f
		WHERE %[3]s AND d.ledger = f.ledger
		  AND EXISTS (
			SELECT 1 FROM (
				SELECT %[4]s FROM %[2]s t
				WHERE %[5]s AND t.ledger < $1
				ORDER BY t.ledger DESC
				LIMIT 1
			) prev
			WHERE %[6]s
		  )
	`, keys, e.table, joinKeys("d", "f"), strings.Join(cmpSelect, ", "), joinKeys("t", "f"), strings.Join(cmpMatch, " AND "))
}

// RepairChunkBoundaries runs the boundary dedup for every chunk of a completed
// chunked replay (including the first chunk, whose boundary is the range start
// — on a gold with pre-range history it deduplicates against that history,
// exactly like the serial fold's unbounded baseline would have). One
// transaction, boundaries in ascending order; returns the number of redundant
// boundary rows removed.
func (s *Store) RepairChunkBoundaries(ctx context.Context, bounds []ChunkBounds) (int64, error) {
	ordered := make([]ChunkBounds, len(bounds))
	copy(ordered, bounds)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Start < ordered[j].Start })
	for _, b := range ordered {
		if b.Start <= 0 || b.End < b.Start {
			return 0, fmt.Errorf("chunk boundary repair requires valid bounds, got [%d, %d]", b.Start, b.End)
		}
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var removed int64
	for _, b := range ordered {
		for _, entity := range boundaryRepairEntities {
			tag, err := tx.Exec(ctx, boundaryRepairSQL(entity), b.Start, b.End)
			if err != nil {
				return 0, fmt.Errorf("repair %s boundary [%d, %d]: %w", entity.table, b.Start, b.End, err)
			}
			removed += tag.RowsAffected()
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return removed, nil
}

package orion

import (
	"context"
	"strings"
	"testing"
)

// TestValidateGoldSchemaPassesOnMigratedSchema proves that after relay applies
// its own migrations to a throwaway PG (the same standup the I4 harness uses),
// the column-level gold guard passes — relay's migrated gold schema satisfies the
// 14-table consumer contract. Skips DB-free (RELAY_TEST_DATABASE_URL unset) so
// `go test ./...` / `make test` stay green without a provisioned PG.
func TestValidateGoldSchemaPassesOnMigratedSchema(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)

	if err := store.ValidateGoldSchema(context.Background()); err != nil {
		t.Fatalf("ValidateGoldSchema on freshly migrated schema: %v", err)
	}
}

// TestValidateGoldSchemaCatchesDroppedColumn proves the guard is COLUMN-level,
// not table-presence: dropping blend_reserve_snapshots.b_rate (exactly the rate
// accumulator the live reserves drift is about) makes the guard fail and name the
// missing column. The column is restored on cleanup so the throwaway DB stays
// usable for sibling tests.
func TestValidateGoldSchemaCatchesDroppedColumn(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	// CASCADE: the blend_reserve_snapshots_current view (migrations 004+008) selects b_rate.
	if _, err := pool.Exec(ctx, `ALTER TABLE blend_reserve_snapshots DROP COLUMN b_rate CASCADE`); err != nil {
		t.Fatalf("drop blend_reserve_snapshots.b_rate: %v", err)
	}
	t.Cleanup(func() {
		// Restore the column so the throwaway DB stays usable for sibling tests;
		// re-running migrations recreates the cascaded view.
		_, _ = pool.Exec(context.Background(), `ALTER TABLE blend_reserve_snapshots ADD COLUMN IF NOT EXISTS b_rate NUMERIC(40, 18)`)
		applyTestMigrations(t, pool)
	})

	err := store.ValidateGoldSchema(ctx)
	if err == nil {
		t.Fatal("expected ValidateGoldSchema to fail when blend_reserve_snapshots.b_rate is missing")
	}
	if !strings.Contains(err.Error(), "blend_reserve_snapshots.b_rate") {
		t.Fatalf("expected the error to name blend_reserve_snapshots.b_rate, got: %v", err)
	}
}

// TestGoldSchemaColumnsServesCurrentAsViews proves the cutover at the guard level:
// current state for the three valued entities is guarded as the *_current views,
// and the dropped plain current-state tables are no longer in the contract. DB-free.
func TestGoldSchemaColumnsServesCurrentAsViews(t *testing.T) {
	t.Parallel()

	for _, view := range []string{
		"blend_position_snapshots_current",
		"blend_reserve_snapshots_current",
		"position_summary_snapshots_current",
	} {
		if _, ok := goldSchemaColumns[view]; !ok {
			t.Errorf("gold guard must serve current state via the %q view", view)
		}
	}
	for _, dropped := range []string{"positions", "reserves", "position_summaries"} {
		if _, ok := goldSchemaColumns[dropped]; ok {
			t.Errorf("gold guard still lists dropped plain current table %q", dropped)
		}
	}
}

// TestGoldSchemaColumnsCoversPositionSummarySnapshots proves the column-level
// gold guard now includes the new per-account snapshot table, so a migrated DB
// missing it (or any of its economic columns) is caught as drift. DB-free.
func TestGoldSchemaColumnsCoversPositionSummarySnapshots(t *testing.T) {
	t.Parallel()

	columns, ok := goldSchemaColumns["position_summary_snapshots"]
	if !ok {
		t.Fatal("expected goldSchemaColumns to list position_summary_snapshots")
	}
	have := make(map[string]struct{}, len(columns))
	for _, c := range columns {
		have[c] = struct{}{}
	}
	for _, required := range []string{
		"observed_at", "address", "protocol", "deposited_usd", "borrowed_usd",
		"effective_collateral_usd", "effective_liability_usd", "net_apy",
		"net_apy_weight_usd", "health_factor", "borrow_limit_pct", "borrow_cap_usd",
		"liquidation_price", "metadata", "ledger",
	} {
		if _, found := have[required]; !found {
			t.Fatalf("position_summary_snapshots gold guard missing column %q", required)
		}
	}
}

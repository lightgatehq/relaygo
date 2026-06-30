package orion

import (
	"context"
	"strings"
	"testing"
)

// TestValidateGoldSchemaPassesOnMigratedSchema proves D-19: after relay applies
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
// not table-presence: dropping reserve_snapshots.b_rate (exactly the rate
// accumulator the live reserves drift is about, D-19) makes the guard fail and
// name the missing column. The column is restored on cleanup so the throwaway DB
// stays usable for sibling tests.
func TestValidateGoldSchemaCatchesDroppedColumn(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	// CASCADE: the reserve_snapshots_current view (migration 004) selects b_rate.
	if _, err := pool.Exec(ctx, `ALTER TABLE reserve_snapshots DROP COLUMN b_rate CASCADE`); err != nil {
		t.Fatalf("drop reserve_snapshots.b_rate: %v", err)
	}
	t.Cleanup(func() {
		// Restore the column so the throwaway DB stays usable for sibling tests;
		// re-running migrations recreates the cascaded view.
		_, _ = pool.Exec(context.Background(), `ALTER TABLE reserve_snapshots ADD COLUMN IF NOT EXISTS b_rate NUMERIC(40, 18)`)
		applyTestMigrations(t, pool)
	})

	err := store.ValidateGoldSchema(ctx)
	if err == nil {
		t.Fatal("expected ValidateGoldSchema to fail when reserve_snapshots.b_rate is missing")
	}
	if !strings.Contains(err.Error(), "reserve_snapshots.b_rate") {
		t.Fatalf("expected the error to name reserve_snapshots.b_rate, got: %v", err)
	}
}

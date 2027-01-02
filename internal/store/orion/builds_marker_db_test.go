package orion

import (
	"context"
	"testing"
)

// RULE.md amendment (a): the builds marker is bound to the cursor write it
// was made with. A write of the cursor row by any image after it (one that
// keeps the ledger included, as an image before enforcement folding forward
// to exactly the marker's ledger does) unbinds it; the enforcing writes
// (AdvanceCursor, WriteVerifiedBuilds) bind it again.
func TestBuildsMarkerIsBoundToTheCursorWrite(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	store := New(pool)
	const cursor = "test_builds_marker_bound"
	for _, n := range []string{cursor, BuildsMarkerName(cursor)} {
		if _, err := pool.Exec(ctx, `DELETE FROM cursors WHERE name = $1`, n); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, n := range []string{cursor, BuildsMarkerName(cursor)} {
			_, _ = pool.Exec(context.Background(), `DELETE FROM cursors WHERE name = $1`, n)
		}
	})
	bound := func(want bool, step string) {
		t.Helper()
		ledger, ok, err := store.BuildsVerifiedThrough(ctx, cursor)
		if err != nil {
			t.Fatal(err)
		}
		if ok != want {
			t.Fatalf("%s: marker bound = %v (ledger %d), want %v", step, ok, ledger, want)
		}
	}
	// The chunked reconcile's advance binds nothing (RULE.md E6).
	if err := store.AdvanceCursor(ctx, cursor, "event_backfill", 100, chunkCloseTime(100)); err != nil {
		t.Fatal(err)
	}
	bound(false, "chunked reconcile advance")
	if err := store.WriteVerifiedBuilds(ctx, cursor, "event_backfill", 100, nil); err != nil {
		t.Fatal(err)
	}
	bound(true, "enforcing write at the cursor")

	// An image before enforcement writes the cursor to the same ledger.
	if _, err := pool.Exec(ctx, `UPDATE cursors SET ledger = 100, updated_at = now() WHERE name = $1`, cursor); err != nil {
		t.Fatal(err)
	}
	bound(false, "same-ledger write by another image")

	if err := store.WriteVerifiedBuilds(ctx, cursor, "event_backfill", 100, nil); err != nil {
		t.Fatal(err)
	}
	bound(true, "migration step at the cursor")

	// A write moving the cursor (and back) unbinds it too.
	if _, err := pool.Exec(ctx, `UPDATE cursors SET ledger = 90 WHERE name = $1`, cursor); err != nil {
		t.Fatal(err)
	}
	bound(false, "rewind")
	if err := store.WriteVerifiedBuilds(ctx, cursor, "event_backfill", 100, nil); err == nil {
		t.Fatal("builds verified at 100 written while the cursor is at 90")
	}
	if _, err := pool.Exec(ctx, `UPDATE cursors SET ledger = 100 WHERE name = $1`, cursor); err != nil {
		t.Fatal(err)
	}
	bound(false, "old image folds forward to exactly the marker's ledger")

	// An enforcing advance to a ledger behind the cursor (the upsert keeps
	// the greater one) does not bind the marker over the ledgers between.
	if _, err := pool.Exec(ctx, `UPDATE cursors SET ledger = 120 WHERE name = $1`, cursor); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvanceCursor(ctx, cursor, "event_backfill", 110, chunkCloseTime(110)); err != nil {
		t.Fatal(err)
	}
	bound(false, "advance behind the cursor")

	// A marker from an enforcing image before the generation column reads
	// as a gap.
	if err := store.AdvanceCursor(ctx, cursor, "event_backfill", 121, chunkCloseTime(121)); err != nil {
		t.Fatal(err)
	}
	bound(false, "chunked reconcile advance")
	if err := store.WriteVerifiedBuilds(ctx, cursor, "event_backfill", 121, nil); err != nil {
		t.Fatal(err)
	}
	bound(true, "enforcing write")
	if _, err := pool.Exec(ctx, `UPDATE cursors SET bound_generation = NULL WHERE name = $1`, BuildsMarkerName(cursor)); err != nil {
		t.Fatal(err)
	}
	bound(false, "marker without a generation")
}

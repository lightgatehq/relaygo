package orion

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A version hold is recorded as its frontier cursor, its fold-freshness row
// and a protocol_cursor_bindings row naming the frontier cursor, in one
// transaction; clearing deletes all three, and only a binding that still
// names the hold cursor.
func TestVersionHoldRecordAndClear(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	s := New(pool)
	const cursor = "main:version_hold:blend"
	close := time.Date(2026, 11, 23, 17, 0, 11, 0, time.UTC)
	if _, err := pool.Exec(ctx, `DELETE FROM protocol_cursor_bindings`); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordVersionHold(ctx, VersionHold{Protocol: "blend", CursorName: cursor, CursorKind: "event_backfill",
		Frontier: 65706035, CloseTime: close, Metadata: []byte(`{"held":true,"reason":"unknown_version"}`)}); err != nil {
		t.Fatalf("record: %v", err)
	}
	var ledger int64
	var at time.Time
	if err := pool.QueryRow(ctx, `SELECT c.ledger, f.last_indexed_at FROM cursors c JOIN relay_fold_freshness f ON f.cursor_name = c.name WHERE c.name = $1`, cursor).Scan(&ledger, &at); err != nil {
		t.Fatalf("frontier rows: %v", err)
	}
	if ledger != 65706035 || !at.Equal(close) {
		t.Fatalf("frontier = %d at %s", ledger, at)
	}
	var bound, reason string
	if err := pool.QueryRow(ctx, `SELECT cursor_name, metadata->>'reason' FROM protocol_cursor_bindings WHERE protocol = 'blend' AND purpose = $1`, HoldBindingPurpose).Scan(&bound, &reason); err != nil {
		t.Fatalf("binding: %v", err)
	}
	if bound != cursor || reason != "unknown_version" {
		t.Fatalf("binding = %s %s", bound, reason)
	}
	// A missing close time records nothing.
	err := s.RecordVersionHold(ctx, VersionHold{Protocol: "fxdao", CursorName: "main:version_hold:fxdao", CursorKind: "event_backfill", Frontier: 5})
	if err == nil {
		t.Fatal("hold without a close time recorded")
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM protocol_cursor_bindings WHERE protocol = 'fxdao'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("partial hold written: n=%d err=%v", n, err)
	}

	if err := s.ClearVersionHold(ctx, "blend", cursor); err != nil {
		t.Fatalf("clear: %v", err)
	}
	for _, q := range []string{
		`SELECT count(*) FROM cursors WHERE name = '` + cursor + `'`,
		`SELECT count(*) FROM relay_fold_freshness WHERE cursor_name = '` + cursor + `'`,
		`SELECT count(*) FROM protocol_cursor_bindings WHERE protocol = 'blend'`,
	} {
		if err := pool.QueryRow(ctx, q).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s: n=%d err=%v", q, n, err)
		}
	}
	// A binding that names another cursor is not the hold's to delete.
	if _, err := pool.Exec(ctx, `INSERT INTO protocol_cursor_bindings (protocol, purpose, cursor_name) VALUES ('blend', $1, 'main')`, HoldBindingPurpose); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearVersionHold(ctx, "blend", cursor); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM protocol_cursor_bindings WHERE protocol = 'blend'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("foreign binding deleted: n=%d err=%v", n, err)
	}
}

// AdapterHealth reads back the row MarkAdapterFailure writes.
func TestAdapterHealthReadBack(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	s := New(pool)
	if _, found, err := s.AdapterHealth(ctx, "nobody"); err != nil || found {
		t.Fatalf("absent row: found=%v err=%v", found, err)
	}
	if err := s.MarkAdapterFailure(ctx, "blend", "v1", 3, 65706036, errors.New("contract version refused: reason=unknown_version")); err != nil {
		t.Fatal(err)
	}
	row, found, err := s.AdapterHealth(ctx, "blend")
	if err != nil || !found {
		t.Fatalf("row: found=%v err=%v", found, err)
	}
	if row.Status != "degraded" || row.LastSyncLedger != 65706036 || row.Error != "contract version refused: reason=unknown_version" {
		t.Fatalf("row = %+v", row)
	}
}

// A protocol's existing live_tail binding survives a hold: the hold replaces
// it while it stands (recorded again over itself, it keeps the original), and
// clearing the hold puts the original back, cursor and metadata.
func TestVersionHoldPreservesExistingBinding(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	s := New(pool)
	const cursor = "main:version_hold:aquarius"
	close := time.Date(2026, 11, 23, 17, 0, 11, 0, time.UTC)
	if _, err := pool.Exec(ctx, `DELETE FROM protocol_cursor_bindings`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO protocol_cursor_bindings (protocol, purpose, cursor_name, metadata) VALUES ('aquarius', $1, 'aquarius_live', '{"source":"operator"}')`, HoldBindingPurpose); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := s.RecordVersionHold(ctx, VersionHold{Protocol: "aquarius", CursorName: cursor, CursorKind: "event_backfill",
			Frontier: int64(100 + i), CloseTime: close, Metadata: []byte(`{"held":true,"reason":"unknown_version"}`)}); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	var bound, reason string
	if err := pool.QueryRow(ctx, `SELECT cursor_name, metadata->>'reason' FROM protocol_cursor_bindings WHERE protocol = 'aquarius' AND purpose = $1`, HoldBindingPurpose).Scan(&bound, &reason); err != nil {
		t.Fatalf("binding while held: %v", err)
	}
	if bound != cursor || reason != "unknown_version" {
		t.Fatalf("binding while held = %s %s", bound, reason)
	}
	if err := s.ClearVersionHold(ctx, "aquarius", cursor); err != nil {
		t.Fatalf("clear: %v", err)
	}
	var source string
	if err := pool.QueryRow(ctx, `SELECT cursor_name, metadata->>'source' FROM protocol_cursor_bindings WHERE protocol = 'aquarius' AND purpose = $1`, HoldBindingPurpose).Scan(&bound, &source); err != nil {
		t.Fatalf("binding after clear: %v (the original binding was deleted)", err)
	}
	if bound != "aquarius_live" || source != "operator" {
		t.Fatalf("binding after clear = %s %q, want the original aquarius_live/operator", bound, source)
	}
}

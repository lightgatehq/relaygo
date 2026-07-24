package orion

import (
	"context"
	"testing"
	"time"
)

type entryRow struct {
	firstSeen, lastWrite, statusLedger int64
	status                             string
}

func readEntryRow(t *testing.T, s *Store, address, contract string) entryRow {
	t.Helper()
	var row entryRow
	err := s.Pool().QueryRow(context.Background(), `
		SELECT first_seen_ledger, last_write_ledger, status, status_ledger
		FROM blend_position_entries
		WHERE address = $1 AND protocol = 'blend' AND contract = $2
	`, address, contract).Scan(&row.firstSeen, &row.lastWrite, &row.status, &row.statusLedger)
	if err != nil {
		t.Fatalf("read entry row %s/%s: %v", address, contract, err)
	}
	return row
}

// TestPositionEntriesLifecycle drives the monotonic upsert through the full
// entry lifecycle — live -> archived -> removed -> live again (re-created
// entry) — and pins the guards: first_seen_ledger is preserved across the
// whole history, an out-of-order refold can never regress status, and
// re-running any write is idempotent.
func TestPositionEntriesLifecycle(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	const (
		address  = "CENTRYLIFECYCLE"
		contract = "CPOOL"
	)
	write := func(ledger int64, status string) {
		t.Helper()
		if err := store.UpsertPositionEntries(ctx, []PositionEntryWrite{{
			Address: address, Protocol: "blend", Contract: contract,
			LedgerSeq: ledger, Status: status,
		}}); err != nil {
			t.Fatalf("upsert entry @%d %s: %v", ledger, status, err)
		}
	}

	write(100, "live")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{100, 100, 100, "live"}) {
		t.Fatalf("after enroll: %+v", row)
	}

	write(200, "archived")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{100, 200, 200, "archived"}) {
		t.Fatalf("after archive: %+v", row)
	}

	write(300, "removed")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{100, 300, 300, "removed"}) {
		t.Fatalf("after removal: %+v", row)
	}

	// Re-created on-chain: back to live, first_seen preserved.
	write(400, "live")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{100, 400, 400, "live"}) {
		t.Fatalf("after re-creation: %+v", row)
	}

	// Out-of-order refold (crash recovery / chunked replay): an older write
	// must not regress the status, only widen the span.
	write(150, "archived")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{100, 400, 400, "live"}) {
		t.Fatalf("out-of-order refold regressed the row: %+v", row)
	}

	// A backfill seeding an earlier first-seen composes under LEAST.
	write(50, "live")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{50, 400, 400, "live"}) {
		t.Fatalf("earlier first-seen must lower LEAST only: %+v", row)
	}

	// Run-twice idempotence.
	write(400, "live")
	if row := readEntryRow(t, store, address, contract); row != (entryRow{50, 400, 400, "live"}) {
		t.Fatalf("re-run must be idempotent: %+v", row)
	}
}

// TestPersistLedgersCarriesPositionEntries proves the per-ledger persist path
// writes PositionEntries in the same transaction as the cursor advance — for
// a LedgerPersist with NO adapter writes at all, the entry-only shape.
func TestPersistLedgersCarriesPositionEntries(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(58640795)
	lp := LedgerPersist{
		LedgerSeq: ledger,
		CloseTime: time.Unix(1_700_000_000, 0).UTC(),
		PositionEntries: []PositionEntryWrite{{
			Address: "CA4DRXJSNICCAFVEN2LP3TO5FX7QL4ZYQ3YUTSCLXCUVUXLTQ4VPZBIS", Protocol: "blend",
			Contract:  "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD",
			LedgerSeq: ledger, Status: "live",
		}},
	}
	if err := store.PersistLedgers(ctx, "relay_blend", "event_backfill", ledger, []LedgerPersist{lp}); err != nil {
		t.Fatalf("persist entry-only ledger: %v", err)
	}

	row := readEntryRow(t, store, lp.PositionEntries[0].Address, lp.PositionEntries[0].Contract)
	if row != (entryRow{ledger, ledger, ledger, "live"}) {
		t.Fatalf("entry row: %+v", row)
	}
	var cursor int64
	if err := pool.QueryRow(ctx, `SELECT ledger FROM cursors WHERE name = 'relay_blend'`).Scan(&cursor); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursor != ledger {
		t.Fatalf("cursor must advance with the entry write, got %d", cursor)
	}
}

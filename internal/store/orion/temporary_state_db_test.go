package orion

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

func readMigration(name string) (string, error) {
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", name))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Temporary-state snapshot writer tests (relay#97/#98): the row-wise and
// vectorized lifecycle persistence contract — create / unchanged-skip /
// removal / restore, latest-then-active current views, NULL payloads on
// inactive rows, sparse queued config verbatim, and the bounded change-only
// floor. DB-backed: skipped unless RELAY_TEST_DATABASE_URL is set.

func auctionLifecycleRow(protocol, pool, user string, ledger int64, block int64, lotAmount string) bindings.AuctionLifecycle {
	return bindings.AuctionLifecycle{
		Auction: bindings.Auction{
			Protocol:    protocol,
			ContractID:  pool,
			UserAddress: user,
			AuctionType: "user_liquidation",
			Block:       block,
			Lot:         []bindings.AuctionAmount{{AssetID: "CASSET", AmountRaw: lotAmount}},
			Bid:         []bindings.AuctionAmount{{AssetID: "CASSET2", AmountRaw: "1"}},
			LedgerSeq:   ledger,
		},
		Active: true,
	}
}

func auctionRemovalRow(protocol, pool, user string, ledger int64) bindings.AuctionLifecycle {
	return bindings.AuctionLifecycle{
		Auction: bindings.Auction{
			Protocol:    protocol,
			ContractID:  pool,
			UserAddress: user,
			AuctionType: "user_liquidation",
			LedgerSeq:   ledger,
		},
		Active: false,
	}
}

func queuedLifecycleRow(protocol, pool, asset string, ledger int64, config map[string]string) bindings.QueuedReserveLifecycle {
	return bindings.QueuedReserveLifecycle{
		QueuedReserve: bindings.QueuedReserve{
			Protocol:      protocol,
			ContractID:    pool,
			AssetID:       asset,
			UnlockTimeRaw: "1800000000",
			UnlockTime:    time.Unix(1_800_000_000, 0).UTC(),
			NewConfig:     config,
			LedgerSeq:     ledger,
		},
		Active: true,
	}
}

func queuedRemovalRow(protocol, pool, asset string, ledger int64) bindings.QueuedReserveLifecycle {
	return bindings.QueuedReserveLifecycle{
		QueuedReserve: bindings.QueuedReserve{
			Protocol:   protocol,
			ContractID: pool,
			AssetID:    asset,
			LedgerSeq:  ledger,
		},
		Active: false,
	}
}

func persistTemporary(t *testing.T, store *Store, ctx context.Context, floor int64, writes ...AdapterLedgerWrite) {
	t.Helper()
	var batch []LedgerPersist
	for _, w := range writes {
		batch = append(batch, LedgerPersist{
			LedgerSeq: w.Output.LedgerSeq,
			CloseTime: time.Unix(1_700_000_000+w.Output.LedgerSeq, 0).UTC(),
			Writes:    []AdapterLedgerWrite{w},
		})
	}
	if err := store.PersistLedgersBounded(ctx, "relay_blend", "event_tail", batch[len(batch)-1].LedgerSeq, batch, floor); err != nil {
		t.Fatalf("persist: %v", err)
	}
}

func tempWrite(ledger int64, auctions []bindings.AuctionLifecycle, queued []bindings.QueuedReserveLifecycle) AdapterLedgerWrite {
	return AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			LedgerSeq:              ledger,
			AuctionLifecycle:       auctions,
			QueuedReserveLifecycle: queued,
		},
	}
}

func auctionSnapshotRows(t *testing.T, store *Store, ctx context.Context) []struct {
	Ledger int64
	Active bool
	Lot    *string
} {
	t.Helper()
	rows, err := store.Pool().Query(ctx, `
		SELECT ledger, active, lot::text FROM blend_auction_snapshots
		ORDER BY ledger`)
	if err != nil {
		t.Fatalf("query auctions: %v", err)
	}
	defer rows.Close()
	var out []struct {
		Ledger int64
		Active bool
		Lot    *string
	}
	for rows.Next() {
		var r struct {
			Ledger int64
			Active bool
			Lot    *string
		}
		if err := rows.Scan(&r.Ledger, &r.Active, &r.Lot); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// TestAuctionSnapshots_CreateUnchangedRemoveRestore pins the lifecycle gate
// for auctions (relay#97): create lands an active row, an unchanged ledger
// adds none, the removal lands an inactive row that empties the current view,
// and the restore lands a new active row that returns the key to the view.
func TestAuctionSnapshots_CreateUnchangedRemoveRestore(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	persistTemporary(t, store, ctx, 0,
		tempWrite(101, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 101, 62986500, "500")}, nil),
		tempWrite(102, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 102, 62986500, "500")}, nil),
		tempWrite(103, []bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 103)}, nil),
		tempWrite(104, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 104, 62986500, "700")}, nil),
	)

	rows := auctionSnapshotRows(t, store, ctx)
	if len(rows) != 3 {
		t.Fatalf("auction snapshot rows = %+v, want exactly 3 (create 101, removal 103, restore 104; unchanged 102 skipped)", rows)
	}
	if rows[0].Ledger != 101 || !rows[0].Active || rows[0].Lot == nil {
		t.Errorf("row[0] = %+v, want active create at 101 with lot", rows[0])
	}
	if rows[1].Ledger != 103 || rows[1].Active || rows[1].Lot != nil {
		t.Errorf("row[1] = %+v, want inactive removal at 103 with NULL lot", rows[1])
	}
	if rows[2].Ledger != 104 || !rows[2].Active || rows[2].Lot == nil {
		t.Errorf("row[2] = %+v, want active restore at 104 with lot", rows[2])
	}

	// Current view: the restore returned the key.
	var current int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM blend_auction_snapshots_current`).Scan(&current); err != nil {
		t.Fatalf("query current: %v", err)
	}
	if current != 1 {
		t.Fatalf("current view rows = %d, want 1 (restored auction)", current)
	}

	// Idempotency: replaying the same ledgers changes nothing.
	persistTemporary(t, store, ctx, 0,
		tempWrite(101, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 101, 62986500, "500")}, nil),
		tempWrite(102, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 102, 62986500, "500")}, nil),
		tempWrite(103, []bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 103)}, nil),
		tempWrite(104, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 104, 62986500, "700")}, nil),
	)
	again := auctionSnapshotRows(t, store, ctx)
	if len(again) != 3 {
		t.Fatalf("after replay: auction snapshot rows = %+v, want the same 3", again)
	}
}

// TestQueuedReserveSnapshots_SparseConfigRemoveRestore pins relay#98: a
// sparse queued config survives verbatim (absent fields absent, never
// zero-filled), removal/restore behave as for auctions.
func TestQueuedReserveSnapshots_SparseConfigRemoveRestore(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	sparse := map[string]string{"c_factor": "7500000"} // only one field on-chain
	persistTemporary(t, store, ctx, 0,
		tempWrite(101, nil, []bindings.QueuedReserveLifecycle{queuedLifecycleRow("blend", "CPOOL", "CASSET", 101, sparse)}),
		tempWrite(102, nil, []bindings.QueuedReserveLifecycle{queuedRemovalRow("blend", "CPOOL", "CASSET", 102)}),
		tempWrite(103, nil, []bindings.QueuedReserveLifecycle{queuedLifecycleRow("blend", "CPOOL", "CASSET", 103, sparse)}),
	)

	var configs []string
	rows, err := store.Pool().Query(ctx, `SELECT coalesce(new_config::text, '<NULL>') FROM blend_queued_reserve_snapshots ORDER BY ledger`)
	if err != nil {
		t.Fatalf("query queued: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			t.Fatalf("scan: %v", err)
		}
		configs = append(configs, c)
	}
	if len(configs) != 3 {
		t.Fatalf("queued snapshot rows = %v, want 3 (create, removal, restore)", configs)
	}
	if configs[0] != `{"c_factor":"7500000"}` && configs[0] != `{"c_factor": "7500000"}` {
		t.Errorf("create config = %s, want the sparse config verbatim", configs[0])
	}
	if configs[1] != "<NULL>" {
		t.Errorf("removal config = %s, want NULL payload", configs[1])
	}

	var current int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM blend_queued_reserve_snapshots_current`).Scan(&current); err != nil {
		t.Fatalf("query current: %v", err)
	}
	if current != 1 {
		t.Fatalf("current view rows = %d, want 1 (restored queue)", current)
	}
}

// TestTemporaryStateCurrentViews_FilterLatestInactive pins the view contract:
// the removal ledger drops the key from the current surface immediately while
// history retains the inactive transition.
func TestTemporaryStateCurrentViews_FilterLatestInactive(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	persistTemporary(t, store, ctx, 0,
		tempWrite(101,
			[]bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 101, 1, "500")},
			[]bindings.QueuedReserveLifecycle{queuedLifecycleRow("blend", "CPOOL", "CASSET", 101, map[string]string{"c_factor": "1"})}),
		tempWrite(102,
			[]bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 102)},
			[]bindings.QueuedReserveLifecycle{queuedRemovalRow("blend", "CPOOL", "CASSET", 102)}),
	)

	for _, view := range []string{"blend_auction_snapshots_current", "blend_queued_reserve_snapshots_current"} {
		var n int
		if err := store.Pool().QueryRow(ctx, "SELECT count(*) FROM "+view).Scan(&n); err != nil {
			t.Fatalf("query %s: %v", view, err)
		}
		if n != 0 {
			t.Errorf("%s holds %d rows after the removal ledger, want 0", view, n)
		}
	}
	var history int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM blend_auction_snapshots WHERE NOT active`).Scan(&history); err != nil {
		t.Fatalf("query history: %v", err)
	}
	if history != 1 {
		t.Errorf("inactive history rows = %d, want 1 (the removal transition is retained)", history)
	}
}

// TestTemporaryStateInactivePayloadsAreNull pins D-06 at the storage layer:
// inactive rows use SQL NULL payloads, never '{}' or numeric zero.
func TestTemporaryStateInactivePayloadsAreNull(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	persistTemporary(t, store, ctx, 0,
		tempWrite(101,
			[]bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 101)},
			[]bindings.QueuedReserveLifecycle{queuedRemovalRow("blend", "CPOOL", "CASSET", 101)}),
	)

	var block *int64
	var lot, bid *string
	if err := store.Pool().QueryRow(ctx, `
		SELECT block, lot::text, bid::text FROM blend_auction_snapshots WHERE ledger = 101`).Scan(&block, &lot, &bid); err != nil {
		t.Fatalf("query auction: %v", err)
	}
	if block != nil || lot != nil || bid != nil {
		t.Errorf("inactive auction payload = block %v lot %v bid %v, want all NULL", block, lot, bid)
	}
	var unlockRaw *string
	var unlockTime *time.Time
	var newConfig *string
	if err := store.Pool().QueryRow(ctx, `
		SELECT unlock_time_raw::text, unlock_time, new_config::text FROM blend_queued_reserve_snapshots WHERE ledger = 101`).Scan(&unlockRaw, &unlockTime, &newConfig); err != nil {
		t.Fatalf("query queued: %v", err)
	}
	if unlockRaw != nil || unlockTime != nil || newConfig != nil {
		t.Errorf("inactive queued payload = raw %v time %v config %v, want all NULL", unlockRaw, unlockTime, newConfig)
	}
}

// TestTemporaryStateBoundedFloorDoesNotReadSiblingFuture pins the
// changeOnlyFloor contract for the lifecycle writers: with the floor at the
// chunk start, the change-only baseline does not reach rows below the floor
// (a sibling chunk's output), so an identical payload at the chunk start
// writes its own row — the chunk is self-contained.
func TestTemporaryStateBoundedFloorDoesNotReadSiblingFuture(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	// Sibling chunk below the floor: an active auction at ledger 100.
	persistTemporary(t, store, ctx, 0,
		tempWrite(100, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 100, 1, "500")}, nil),
	)
	// This chunk starts at 105 with the floor pinned there: the identical
	// payload must NOT be skipped against the below-floor baseline.
	persistTemporary(t, store, ctx, 105,
		tempWrite(105, []bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 105, 1, "500")}, nil),
	)

	rows := auctionSnapshotRows(t, store, ctx)
	if len(rows) != 2 {
		t.Fatalf("auction snapshot rows = %+v, want both the below-floor row and the floored chunk's own row", rows)
	}
}

// TestTemporaryStateCorrectedSameLedgerReplayRemovesStaleTransition protects
// corrective replay semantics in both persistence paths. If ledger 102 was
// first persisted as a removal but a corrected replay says the entity stayed
// unchanged from ledger 101, the stale 102 row must be deleted and compacted
// away; otherwise the latest-then-active view incorrectly hides live state.
func TestTemporaryStateCorrectedSameLedgerReplayRemovesStaleTransition(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode WriteMode
	}{
		{name: "vectorized", mode: WriteConstructive},
		{name: "row-wise", mode: WriteReprojectWithSweep},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := newTestPool(t)
			store, err := NewWriter(WriterConfig{Pool: pool, Mode: tc.mode})
			if err != nil {
				t.Fatalf("new writer: %v", err)
			}
			ctx := context.Background()
			auction := auctionLifecycleRow("blend", "CPOOL", "GUSER", 101, 1, "500")
			queued := queuedLifecycleRow("blend", "CPOOL", "CASSET", 101, map[string]string{"c_factor": "1"})

			// Initial (incorrect) history: both entities appear removed at 102.
			persistTemporary(t, store, ctx, 0,
				tempWrite(101, []bindings.AuctionLifecycle{auction}, []bindings.QueuedReserveLifecycle{queued}),
				tempWrite(102,
					[]bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 102)},
					[]bindings.QueuedReserveLifecycle{queuedRemovalRow("blend", "CPOOL", "CASSET", 102)}),
			)

			// Correct ledger 102 to the unchanged live state from 101.
			auction.LedgerSeq = 102
			queued.LedgerSeq = 102
			persistTemporary(t, store, ctx, 0,
				tempWrite(102, []bindings.AuctionLifecycle{auction}, []bindings.QueuedReserveLifecycle{queued}),
			)

			for _, table := range []string{"blend_auction_snapshots", "blend_queued_reserve_snapshots"} {
				var rows, ledger102 int
				if err := store.Pool().QueryRow(ctx,
					"SELECT count(*), count(*) FILTER (WHERE ledger = 102) FROM "+table).
					Scan(&rows, &ledger102); err != nil {
					t.Fatalf("query %s: %v", table, err)
				}
				if rows != 1 || ledger102 != 0 {
					t.Errorf("%s rows=%d ledger102=%d, want one baseline row and no stale corrected row", table, rows, ledger102)
				}
			}
			for _, view := range []string{"blend_auction_snapshots_current", "blend_queued_reserve_snapshots_current"} {
				var current int
				if err := store.Pool().QueryRow(ctx, "SELECT count(*) FROM "+view).Scan(&current); err != nil {
					t.Fatalf("query %s: %v", view, err)
				}
				if current != 1 {
					t.Errorf("%s rows=%d, want corrected live entity", view, current)
				}
			}
		})
	}
}

// A corrected reprojection may emit no lifecycle transition at all for a
// ledger that previously held a stale row. The row-wise corrective mode's
// ledger-scoped orphan sweep must remove that stale row; constructive replay
// deliberately does not infer removals from absence.
func TestTemporaryStateCorrectedReplayWithNoTransitionSweepsStaleRow(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteReprojectWithSweep})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()

	persistTemporary(t, store, ctx, 0,
		tempWrite(101,
			[]bindings.AuctionLifecycle{auctionLifecycleRow("blend", "CPOOL", "GUSER", 101, 1, "500")},
			[]bindings.QueuedReserveLifecycle{queuedLifecycleRow("blend", "CPOOL", "CASSET", 101, map[string]string{"c_factor": "1"})}),
		tempWrite(102,
			[]bindings.AuctionLifecycle{auctionRemovalRow("blend", "CPOOL", "GUSER", 102)},
			[]bindings.QueuedReserveLifecycle{queuedRemovalRow("blend", "CPOOL", "CASSET", 102)}),
	)

	// Correct ledger 102: no temporary entry changed, so no transition exists.
	persistTemporary(t, store, ctx, 0, tempWrite(102, nil, nil))

	for _, table := range []string{"blend_auction_snapshots", "blend_queued_reserve_snapshots"} {
		var rows, ledger102 int
		if err := store.Pool().QueryRow(ctx,
			"SELECT count(*), count(*) FILTER (WHERE ledger = 102) FROM "+table).
			Scan(&rows, &ledger102); err != nil {
			t.Fatalf("query %s: %v", table, err)
		}
		if rows != 1 || ledger102 != 0 {
			t.Errorf("%s rows=%d ledger102=%d, want baseline only after empty corrected replay", table, rows, ledger102)
		}
	}
	for _, view := range []string{"blend_auction_snapshots_current", "blend_queued_reserve_snapshots_current"} {
		var current int
		if err := store.Pool().QueryRow(ctx, "SELECT count(*) FROM "+view).Scan(&current); err != nil {
			t.Fatalf("query %s: %v", view, err)
		}
		if current != 1 {
			t.Errorf("%s rows=%d, want corrected live entity", view, current)
		}
	}
}

// TestTemporaryStateMigrationReplayTwice pins the migration's idempotency
// under the glob+sort+Exec runner: applying 028 twice succeeds and leaves
// both tables, both current views, and the latest-then-active semantics
// intact.
func TestTemporaryStateMigrationReplayTwice(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	migration, err := readMigration("028_blend_temporary_state_snapshots.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := pool.Exec(ctx, migration); err != nil {
		t.Fatalf("re-apply migration 028: %v", err)
	}

	for _, object := range []string{
		"blend_auction_snapshots", "blend_auction_snapshots_current",
		"blend_queued_reserve_snapshots", "blend_queued_reserve_snapshots_current",
	} {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+object).Scan(&n); err != nil {
			t.Errorf("%s unusable after migration replay: %v", object, err)
		}
	}
}

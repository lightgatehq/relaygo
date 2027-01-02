package orion

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// V1-09 valuation persistence gates (relay#60; packet D-05/D-09/D-13/D-16):
// the 029 additive migration (renumbered from 020 to clear the canary
// collision), the atomic committed-close-time freshness anchor, and the
// accrual_last_time projection input. DB-backed: skipped unless
// RELAY_TEST_DATABASE_URL is set.

// TestMigration029_AppliesIdempotently replays the full migration sequence
// (including the V1-04 028 and this packet's 029, both renumbered from
// 019/020) twice — the runner is glob+re-Exec, so every file must be
// re-Exec safe — and asserts 029's shape:
// additive columns with the pinned types, the _current view carrying
// accrual_last_time, and the old column names still served (old-Orion
// compatibility).
func TestMigration029_AppliesIdempotently(t *testing.T) {
	pool := newTestPool(t) // applies every migration file once
	ctx := context.Background()

	// Second apply: 029 (and every sibling) must re-Exec cleanly.
	matches, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(matches)
	var seen029 bool
	for _, path := range matches {
		base := filepath.Base(path)
		if strings.HasPrefix(base, "029_") {
			seen029 = true
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", base, err)
			}
			sum := sha256.Sum256(raw)
			t.Logf("migration %s sha256=%x", base, sum)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", base, err)
		}
		if _, err := pool.Exec(ctx, string(b)); err != nil {
			t.Fatalf("re-apply migration %s: %v", base, err)
		}
	}
	if !seen029 {
		t.Fatal("no 029_*.sql migration found")
	}

	colType := func(table, column string) string {
		var typ string
		err := pool.QueryRow(ctx, `
			SELECT data_type FROM information_schema.columns
			WHERE table_name = $1 AND column_name = $2
		`, table, column).Scan(&typ)
		if err == pgx.ErrNoRows {
			return ""
		}
		if err != nil {
			t.Fatalf("column %s.%s: %v", table, column, err)
		}
		return typ
	}
	if got := colType("relay_fold_freshness", "last_indexed_at"); got != "timestamp with time zone" {
		t.Fatalf("relay_fold_freshness.last_indexed_at type = %q", got)
	}
	if got := colType("blend_reserve_snapshots", "accrual_last_time"); got != "bigint" {
		t.Fatalf("blend_reserve_snapshots.accrual_last_time type = %q", got)
	}
	// The additive accrual view must carry the new column, and the frozen
	// current view must keep serving every old column name (old-Orion
	// compatibility) — it deliberately does NOT gain the column (see the
	// migration's view note).
	if got := colType("blend_reserve_accrual_current", "accrual_last_time"); got != "bigint" {
		t.Fatalf("accrual view accrual_last_time type = %q", got)
	}
	if got := colType("blend_reserve_snapshots_current", "accrual_last_time"); got != "" {
		t.Fatalf("frozen current view must NOT gain accrual_last_time, got %q", got)
	}
	for _, old := range []string{"protocol", "contract", "asset_id", "total_supplied", "utilization", "b_rate", "d_rate", "reserve_config", "metadata", "ledger", "observed_at"} {
		if got := colType("blend_reserve_snapshots_current", old); got == "" {
			t.Fatalf("view lost old column %s", old)
		}
	}
	// ValidateGoldSchema agrees (the D-19 freeze list was updated for 029).
	if err := New(pool).ValidateGoldSchema(ctx); err != nil {
		t.Fatalf("ValidateGoldSchema: %v", err)
	}
}

// TestFoldFreshness_AtomicAnchor covers the committed-close-time contract:
// ledger + close time commit atomically with the gold batch; a missing close
// time and a cursor/time inversion are rejected (the batch rolls back); a
// backward-ledger rewrite is a no-op; an event-empty batch (no per-ledger
// rows) still advances the anchor when the caller supplies the close time.
func TestFoldFreshness_AtomicAnchor(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	ct := func(l int64) time.Time { return time.Unix(1_700_000_000+l, 0).UTC() }

	readFreshness := func() (int64, *time.Time) {
		var ledger int64
		var at *time.Time
		err := pool.QueryRow(ctx, `
			SELECT last_indexed_ledger, last_indexed_at FROM relay_fold_freshness WHERE cursor_name = 'v109_freshness'
		`).Scan(&ledger, &at)
		if err != nil {
			t.Fatalf("read freshness: %v", err)
		}
		return ledger, at
	}
	// The shared test database is not truncated between suites; this cursor
	// name is this test's own, so clear any residue from an earlier run.
	if _, err := pool.Exec(ctx, `DELETE FROM relay_fold_freshness WHERE cursor_name = 'v109_freshness'`); err != nil {
		t.Fatalf("clear freshness residue: %v", err)
	}

	// First commit: anchor lands beside the cursor.
	batch := []LedgerPersist{{LedgerSeq: 100, CloseTime: ct(100)}}
	if err := store.PersistLedgersBoundedFresh(ctx, "v109_freshness", "event_backfill", 100, batch, 0, ct(100)); err != nil {
		t.Fatalf("commit 100: %v", err)
	}
	ledger, at := readFreshness()
	if ledger != 100 || at == nil || !at.Equal(ct(100)) {
		t.Fatalf("anchor after commit 100: ledger=%d at=%v", ledger, at)
	}

	// Event-empty batch: no rows, but the caller-tracked close time advances
	// the anchor atomically with the cursor.
	if err := store.PersistLedgersBoundedFresh(ctx, "v109_freshness", "event_backfill", 101, nil, 0, ct(101)); err != nil {
		t.Fatalf("commit 101 (empty batch): %v", err)
	}
	ledger, at = readFreshness()
	if ledger != 101 || at == nil || !at.Equal(ct(101)) {
		t.Fatalf("anchor after empty-batch 101: ledger=%d at=%v", ledger, at)
	}

	// Missing close time at a committed cursor: rejected.
	if err := store.PersistLedgersBoundedFresh(ctx, "v109_freshness", "event_backfill", 102, nil, 0, time.Time{}); err == nil {
		t.Fatal("zero close time must be rejected")
	}
	ledger, at = readFreshness()
	if ledger != 101 {
		t.Fatalf("rejected commit moved the anchor: ledger=%d", ledger)
	}

	// Cursor/time inversion: forward ledger with an older close time is
	// rejected and the batch rolls back.
	badBatch := []LedgerPersist{{LedgerSeq: 102, CloseTime: ct(50)}}
	if err := store.PersistLedgersBoundedFresh(ctx, "v109_freshness", "event_backfill", 102, badBatch, 0, ct(50)); err == nil {
		t.Fatal("close-time regression must be rejected")
	}
	ledger, at = readFreshness()
	if ledger != 101 || at == nil || !at.Equal(ct(101)) {
		t.Fatalf("rejected regression changed the anchor: ledger=%d at=%v", ledger, at)
	}

	// Backward ledger (corrective reprojection of an old range): a no-op with
	// GREATEST semantics, NOT an error — the committed row already reflects
	// the newer state.
	oldBatch := []LedgerPersist{{LedgerSeq: 90, CloseTime: ct(90)}}
	if err := store.PersistLedgersBoundedFresh(ctx, "v109_freshness", "event_backfill", 90, oldBatch, 0, ct(90)); err != nil {
		t.Fatalf("backward-ledger rewrite must be a no-op, got %v", err)
	}
	ledger, at = readFreshness()
	if ledger != 101 || at == nil || !at.Equal(ct(101)) {
		t.Fatalf("backward rewrite moved the anchor: ledger=%d at=%v", ledger, at)
	}
}

func TestFoldFreshness_CoverageCannotWriteCommittedAnchor(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	const cursor = "v109_coverage_writer"
	ct := func(l int64) time.Time { return time.Unix(1_700_100_000+l, 0).UTC() }
	if _, err := pool.Exec(ctx, `DELETE FROM relay_fold_freshness WHERE cursor_name=$1`, cursor); err != nil {
		t.Fatal(err)
	}

	// Coverage before the first atomic gold commit is update-only and creates
	// no freshness row.
	if err := store.UpsertFoldFreshness(ctx, cursor, 500, 500); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_fold_freshness WHERE cursor_name=$1`, cursor).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("pre-commit coverage created %d freshness rows", count)
	}

	if err := store.PersistLedgersBoundedFresh(ctx, cursor, "event_backfill", 100,
		[]LedgerPersist{{LedgerSeq: 100, CloseTime: ct(100)}}, 0, ct(100)); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertFoldFreshness(ctx, cursor, 700, 600); err != nil {
		t.Fatal(err)
	}
	var ledger int64
	var indexedAt time.Time
	var tip, lag *int64
	if err := pool.QueryRow(ctx, `
		SELECT last_indexed_ledger, last_indexed_at, chain_tip_ledger, ledger_lag
		FROM relay_fold_freshness WHERE cursor_name=$1`, cursor).
		Scan(&ledger, &indexedAt, &tip, &lag); err != nil {
		t.Fatal(err)
	}
	if ledger != 100 || !indexedAt.Equal(ct(100)) {
		t.Fatalf("coverage changed committed anchor: ledger=%d at=%s", ledger, indexedAt)
	}
	if tip == nil || *tip != 700 || lag == nil || *lag != 600 {
		t.Fatalf("coverage did not update tip/lag: tip=%v lag=%v", tip, lag)
	}

	// Coverage and the next atomic commit may race, but coverage owns only
	// tip/lag while the commit owns the ledger/time pair.
	start := make(chan struct{})
	errs := make(chan error, 17)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- store.UpsertFoldFreshness(ctx, cursor, int64(800+i), int64(700+i))
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		errs <- store.PersistLedgersBoundedFresh(ctx, cursor, "event_backfill", 101,
			[]LedgerPersist{{LedgerSeq: 101, CloseTime: ct(101)}}, 0, ct(101))
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := pool.QueryRow(ctx, `
		SELECT last_indexed_ledger, last_indexed_at
		FROM relay_fold_freshness WHERE cursor_name=$1`, cursor).
		Scan(&ledger, &indexedAt); err != nil {
		t.Fatal(err)
	}
	if ledger != 101 || !indexedAt.Equal(ct(101)) {
		t.Fatalf("concurrent coverage/commit split anchor: ledger=%d at=%s", ledger, indexedAt)
	}
}

func TestAdvanceCursor_CommitsFreshnessAtomically(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	const cursor = "v109_advance_cursor"
	closeTime := time.Unix(1_700_200_123, 0).UTC()
	if _, err := pool.Exec(ctx, `DELETE FROM relay_fold_freshness WHERE cursor_name=$1`, cursor); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM cursors WHERE name=$1`, cursor); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvanceCursor(ctx, cursor, "event_backfill", 123, time.Time{}); err == nil {
		t.Fatal("AdvanceCursor accepted a missing close time")
	}
	if err := store.AdvanceCursor(ctx, cursor, "event_backfill", 123, closeTime); err != nil {
		t.Fatal(err)
	}
	var cursorLedger, freshnessLedger int64
	var indexedAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT c.ledger, f.last_indexed_ledger, f.last_indexed_at
		FROM cursors c JOIN relay_fold_freshness f ON f.cursor_name=c.name
		WHERE c.name=$1`, cursor).Scan(&cursorLedger, &freshnessLedger, &indexedAt); err != nil {
		t.Fatal(err)
	}
	if cursorLedger != 123 || freshnessLedger != 123 || !indexedAt.Equal(closeTime) {
		t.Fatalf("AdvanceCursor mismatch: cursor=%d freshness=%d at=%s", cursorLedger, freshnessLedger, indexedAt)
	}
}

// TestReserveAccrualLastTime covers the projection-input column: exact
// round-trip of the raw ResData.last_time string, NULL (never 0) when the
// metadata key is absent (D-09: no COALESCE on semantic inputs), and the
// change-only writer treating a pure accrual-checkpoint move as a change.
func TestReserveAccrualLastTime(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	ct := func(l int64) time.Time { return time.Unix(1_700_000_000+l, 0).UTC() }

	reserve := func(supplied, accrual string) []bindings.Reserve {
		meta := map[string]string{"b_rate": "1.0", "d_rate": "1.0"}
		if accrual != "" {
			meta["accrual_last_time"] = accrual
		}
		return []bindings.Reserve{{
			Protocol: "v109", ContractID: "CPOOL", AssetID: "CASSET",
			TotalSupplied: supplied, TotalBorrowed: "5", SupplyAPY: "0.01",
			LedgerSeq: 0, Metadata: meta,
		}}
	}
	persist := func(ledger int64, reserves []bindings.Reserve) {
		t.Helper()
		for i := range reserves {
			reserves[i].LedgerSeq = ledger
		}
		batch := []LedgerPersist{{
			LedgerSeq: ledger, CloseTime: ct(ledger),
			Writes: []AdapterLedgerWrite{{
				AdapterID: "v109", Protocol: "v109",
				Output: &bindings.TransformOutput{LedgerSeq: ledger, Reserves: reserves},
			}},
		}}
		if err := store.PersistLedgersBoundedFresh(ctx, "v109_accrual", "event_backfill", ledger, batch, 0, ct(ledger)); err != nil {
			t.Fatalf("persist %d: %v", ledger, err)
		}
	}
	type row struct {
		supplied string
		accrual  *int64
		ledger   int64
	}
	readRows := func() []row {
		t.Helper()
		rows, err := pool.Query(ctx, `
			SELECT total_supplied::text, accrual_last_time, ledger FROM blend_reserve_snapshots
			WHERE protocol = 'v109' ORDER BY ledger
		`)
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		defer rows.Close()
		var out []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.supplied, &r.accrual, &r.ledger); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, r)
		}
		return out
	}

	persist(100, reserve("500", "1700000100"))
	persist(101, reserve("500", "1700000100")) // unchanged -> no new row
	persist(102, reserve("500", "1700000200")) // ONLY the accrual checkpoint moved -> new row
	persist(103, reserve("500", ""))           // accrual absent -> NULL row, never 0

	rows := readRows()
	if len(rows) != 3 {
		t.Fatalf("expected 3 change-only rows, got %+v", rows)
	}
	if rows[0].accrual == nil || *rows[0].accrual != 1700000100 {
		t.Fatalf("row 100 accrual = %v", rows[0].accrual)
	}
	if rows[1].ledger != 102 || rows[1].accrual == nil || *rows[1].accrual != 1700000200 {
		t.Fatalf("pure accrual move must land a row at 102: %+v", rows[1])
	}
	if rows[2].ledger != 103 || rows[2].accrual != nil {
		t.Fatalf("absent accrual must be NULL, got %+v", rows[2])
	}

	// The current view serves the latest through the additive accrual view.
	var accrual *int64
	if err := pool.QueryRow(ctx, `
		SELECT accrual_last_time FROM blend_reserve_accrual_current
		WHERE protocol = 'v109' AND contract = 'CPOOL' AND asset_id = 'CASSET'
	`).Scan(&accrual); err != nil {
		t.Fatalf("read accrual view: %v", err)
	}
	if accrual != nil {
		t.Fatalf("current view accrual must be NULL for the absent latest row, got %v", *accrual)
	}
	// Old-Orion compatibility: the pre-029 column set still selects.
	if _, err := pool.Exec(ctx, `
		SELECT protocol, contract, asset_id, total_supplied, utilization, b_rate, d_rate, oracle_contract, reserve_config, metadata, ledger, observed_at
		FROM blend_reserve_snapshots_current LIMIT 1
	`); err != nil {
		t.Fatalf("old column set must still select: %v", err)
	}
	_ = fmt.Sprintf
}

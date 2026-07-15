package relay

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// newEmissionTestPool provisions a PRIVATE database (relay_emission_test) on
// the RELAY_TEST_DATABASE_URL server and applies every migration — the same
// isolation rationale as newGateTestPool: packages migrate their own database
// so parallel test packages never race on the type catalog.
func newEmissionTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed emission test")
	}

	const emissionDB = "relay_emission_test"
	admin, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	var exists bool
	if err := admin.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)`, emissionDB).Scan(&exists); err != nil {
		admin.Close()
		t.Fatalf("check emission db: %v", err)
	}
	if !exists {
		if _, err := admin.Exec(context.Background(), `CREATE DATABASE `+emissionDB); err != nil {
			admin.Close()
			t.Fatalf("create emission db: %v", err)
		}
	}
	admin.Close()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.Database = emissionDB
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open emission pool: %v", err)
	}
	t.Cleanup(pool.Close)
	matches, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("glob migrations: %v (%d files)", err, len(matches))
	}
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", path, err)
		}
		if _, err := pool.Exec(context.Background(), string(b)); err != nil {
			t.Fatalf("apply migration %s: %v", path, err)
		}
	}
	if _, err := pool.Exec(context.Background(), `TRUNCATE blend_position_snapshots, blend_positions_current, cursors, adapter_health, protocols CASCADE`); err != nil {
		t.Fatalf("truncate emission tables: %v", err)
	}
	return pool
}

// scriptedLedger is one ledger of the fixture window: the full user state as
// of that ledger, plus the dirty set the fold would have reported for it.
type scriptedLedger struct {
	ledger int64
	users  []contracts.UserReservePosition
	dirty  []bindings.DirtyPosition
}

func closeTimeFor(ledger int64) time.Time {
	return time.Unix(1_700_000_000+ledger*5, 0).UTC()
}

func persistWrite(t *testing.T, store *orion.Store, ledger int64, positions []bindings.Position) {
	t.Helper()
	if err := store.PersistLedger(context.Background(), "relay_blend", "event_backfill", ledger,
		closeTimeFor(ledger), []orion.AdapterLedgerWrite{{
			AdapterID: "blend",
			Protocol:  "blend",
			Output:    &bindings.TransformOutput{LedgerSeq: ledger, Positions: positions},
		}}, nil, nil); err != nil {
		t.Fatalf("persist ledger %d: %v", ledger, err)
	}
}

// runEmissionWindow drives the scripted fixture window through one emission
// mode and the real gold writer. Full mode persists Transform's whole-state
// output every ledger (the pre-fix behavior); dirty mode persists
// emitDirtyPositions' output (the new default).
func runEmissionWindow(t *testing.T, pool *pgxpool.Pool, window []scriptedLedger, dirtyMode bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE blend_position_snapshots, blend_positions_current, cursors`); err != nil {
		t.Fatalf("reset emission tables: %v", err)
	}
	store := orion.New(pool)
	priorKeysCache := map[[2]string]dirtyPairKeys{}
	for _, l := range window {
		state := &bindings.LedgerState{Users: l.users}
		adapter := &scriptedEmissionAdapter{dirty: l.dirty}
		var positions []bindings.Position
		if dirtyMode {
			var ok bool
			var err error
			positions, _, ok, err = emitDirtyPositions(context.Background(), adapter, state, priorKeysCache, l.ledger, closeTimeFor(l.ledger), "blend", nil)
			if err != nil || !ok {
				t.Fatalf("emitDirtyPositions ledger %d: ok=%v err=%v", l.ledger, ok, err)
			}
		} else {
			out, err := adapter.Transform(bindings.TransformInput{LedgerSeq: l.ledger, CloseTime: closeTimeFor(l.ledger), State: state})
			if err != nil {
				t.Fatalf("transform ledger %d: %v", l.ledger, err)
			}
			positions = out.Positions
		}
		persistWrite(t, store, l.ledger, positions)
	}
}

type currentRow struct {
	Address      string
	Contract     string
	AssetID      string
	PositionType string
	ShareAmount  string
	AssetAmount  string
	Status       string
	Archived     bool
}

func readActiveCurrent(t *testing.T, pool *pgxpool.Pool) []currentRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT address, contract, asset_id, position_type::text,
		       share_amount::text, asset_amount::text, status, archived
		FROM blend_positions_current
		WHERE status = 'active'
		ORDER BY address, contract, asset_id, position_type`)
	if err != nil {
		t.Fatalf("read blend_positions_current: %v", err)
	}
	defer rows.Close()
	var out []currentRow
	for rows.Next() {
		var r currentRow
		if err := rows.Scan(&r.Address, &r.Contract, &r.AssetID, &r.PositionType, &r.ShareAmount, &r.AssetAmount, &r.Status, &r.Archived); err != nil {
			t.Fatalf("scan current row: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// readLatestPerKeySnapshots reads the full-mode reference: the latest history
// row per identity out of blend_position_snapshots — exactly what the
// pre-migration-014 blend_position_snapshots_current DISTINCT ON view served.
func readLatestPerKeySnapshots(t *testing.T, pool *pgxpool.Pool) []currentRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT DISTINCT ON (address, protocol, contract, asset_id, position_type)
		       address, contract, asset_id, position_type::text,
		       share_amount::text, asset_amount::text
		FROM blend_position_snapshots
		ORDER BY address, protocol, contract, asset_id, position_type, ledger DESC`)
	if err != nil {
		t.Fatalf("read latest-per-key snapshots: %v", err)
	}
	defer rows.Close()
	var out []currentRow
	for rows.Next() {
		var r currentRow
		if err := rows.Scan(&r.Address, &r.Contract, &r.AssetID, &r.PositionType, &r.ShareAmount, &r.AssetAmount); err != nil {
			t.Fatalf("scan snapshot row: %v", err)
		}
		r.Status = "active"
		out = append(out, r)
	}
	return out
}

// TestEmissionParityDirtyVsFull is the parity gate the spec mandates: over a
// fixture window with opens, changes, quiet ledgers, and an archival — no
// closes; the close divergence is deliberate and pinned separately below —
// dirty-mode emission's final blend_positions_current must be identical, row
// for row and column for column on the economic identity/state (address,
// contract, asset_id, position_type, share/asset amounts, status), to
// full-mode's latest-row-per-key state over blend_position_snapshots.
// (`ledger` is excluded by design: full mode's change-only history keeps the
// last VALUE-change ledger while an archival flips the dirty flag without a
// value change, so the two columns legitimately answer different questions.)
func TestEmissionParityDirtyVsFull(t *testing.T) {
	pool := newEmissionTestPool(t)
	const cpool = "CPOOL"

	a := func(amount string) contracts.UserReservePosition {
		return userRow("GAAAA", cpool, "CUSDC", contracts.PositionTypeSupply, amount)
	}
	b := func(amount string) contracts.UserReservePosition {
		return userRow("GBBBB", cpool, "CXLM", contracts.PositionTypeCollateral, amount)
	}
	c := func(amount string) contracts.UserReservePosition {
		return userRow("GCCCC", cpool, "CUSDC", contracts.PositionTypeLiability, amount)
	}
	d := func(amount string) contracts.UserReservePosition {
		return userRow("GDDDD", cpool, "CXLM", contracts.PositionTypeSupply, amount)
	}
	up := func(addr string) bindings.DirtyPosition {
		return bindings.DirtyPosition{Address: addr, PoolContractID: cpool, Kind: bindings.DirtyUpsert}
	}

	bArchived := b("777")
	bArchived.Archived = true
	bArchived.ArchivedLedgerSeq = 103

	window := []scriptedLedger{
		{ledger: 100, users: []contracts.UserReservePosition{a("100"), b("777"), c("50")},
			dirty: []bindings.DirtyPosition{up("GAAAA"), up("GBBBB"), up("GCCCC")}},
		{ledger: 101, users: []contracts.UserReservePosition{a("100"), b("777"), c("75")},
			dirty: []bindings.DirtyPosition{up("GCCCC")}},
		{ledger: 102, users: []contracts.UserReservePosition{a("100"), b("777"), c("75"), d("9000")},
			dirty: []bindings.DirtyPosition{up("GDDDD")}},
		{ledger: 103, users: []contracts.UserReservePosition{a("100"), bArchived, c("75"), d("9000")},
			dirty: []bindings.DirtyPosition{up("GBBBB")}},
		{ledger: 104, users: []contracts.UserReservePosition{a("250"), bArchived, c("75"), d("9000")},
			dirty: []bindings.DirtyPosition{up("GAAAA")}},
	}

	// Full-mode leg: whole-state Transform output per ledger; the reference is
	// the latest-row-per-key state of the append-only history.
	runEmissionWindow(t, pool, window, false)
	full := readLatestPerKeySnapshots(t, pool)

	// Dirty-mode leg: O(dirty) emission; the result is positions_current itself.
	runEmissionWindow(t, pool, window, true)
	dirty := readActiveCurrent(t, pool)

	if len(full) != len(dirty) {
		t.Fatalf("parity: full-mode reference has %d rows, dirty-mode current has %d", len(full), len(dirty))
	}
	for i := range full {
		f, dr := full[i], dirty[i]
		// The full-mode reference carries no archived column; compare it on the
		// shared economic identity/state and check archived separately below.
		dcmp := dr
		dcmp.Archived = false
		if f != dcmp {
			t.Fatalf("parity mismatch at row %d:\n  full:  %+v\n  dirty: %+v", i, f, dr)
		}
	}

	// The archived flag must have been carried onto B's current row (item 5),
	// and B must still be ACTIVE — archival is not a close.
	var archived bool
	var status string
	if err := pool.QueryRow(context.Background(), `
		SELECT archived, status FROM blend_positions_current
		WHERE address='GBBBB' AND contract=$1 AND asset_id='CXLM'`, cpool).Scan(&archived, &status); err != nil {
		t.Fatalf("read archived row: %v", err)
	}
	if !archived || status != "active" {
		t.Fatalf("archived position must be active+archived in current, got archived=%v status=%s", archived, status)
	}
}

// TestDormantArchivedHolderSurvivesCloseWindow is the GCA5FO3F-class
// regression: a dormant user whose only entry TTL-lapsed (archived) long ago —
// fixture shape: fixed collateral {reserve index 2: 10766 raw}, untouched
// since ledger 59,972,079 — must survive in blend_positions_current, active
// and archived, across a fold window in which OTHER users close their
// positions. The pre-fix pipeline dropped exactly this class of holder
// (>=321 RPC-confirmed on mainnet).
func TestDormantArchivedHolderSurvivesCloseWindow(t *testing.T) {
	pool := newEmissionTestPool(t)
	const cpool = "CPOOL"
	const anchor = int64(59_972_079)

	dormant := userRow("GCA5FO3F", cpool, "CASSET2", contracts.PositionTypeCollateral, "10766")
	dormant.Archived = true
	dormant.ArchivedLedgerSeq = anchor
	closer := userRow("GCLOSER", cpool, "CUSDC", contracts.PositionTypeSupply, "300")

	window := []scriptedLedger{
		// The dormant holder's archival lands (its last touch), the closer opens.
		{ledger: anchor, users: []contracts.UserReservePosition{dormant, closer},
			dirty: []bindings.DirtyPosition{
				{Address: "GCA5FO3F", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
				{Address: "GCLOSER", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
			}},
		// Quiet ledger: nothing dirty, nothing emitted.
		{ledger: anchor + 50, users: []contracts.UserReservePosition{dormant, closer}, dirty: nil},
		// The closer explicitly closes on-chain; the dormant holder is untouched.
		{ledger: anchor + 100, users: []contracts.UserReservePosition{dormant},
			dirty: []bindings.DirtyPosition{
				{Address: "GCLOSER", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
			}},
	}
	runEmissionWindow(t, pool, window, true)

	var share string
	var status string
	var archived bool
	var ledger int64
	if err := pool.QueryRow(context.Background(), `
		SELECT share_amount::text, status, archived, ledger FROM blend_positions_current
		WHERE address='GCA5FO3F' AND contract=$1`, cpool).Scan(&share, &status, &archived, &ledger); err != nil {
		t.Fatalf("dormant holder must survive in blend_positions_current: %v", err)
	}
	if share != "10766" || status != "active" || !archived {
		t.Fatalf("dormant holder must stay active+archived with its collateral intact, got share=%s status=%s archived=%v", share, status, archived)
	}
	if ledger != anchor {
		t.Fatalf("dormant holder's current row must still be anchored at its last touch %d, got %d", anchor, ledger)
	}

	// And the closer must be closed — not silently vanished.
	var closerStatus string
	var closedAt *int64
	if err := pool.QueryRow(context.Background(), `
		SELECT status, closed_at_ledger FROM blend_positions_current
		WHERE address='GCLOSER' AND contract=$1`, cpool).Scan(&closerStatus, &closedAt); err != nil {
		t.Fatalf("closer must have a closed current row: %v", err)
	}
	if closerStatus != "closed" || closedAt == nil || *closedAt != anchor+100 {
		t.Fatalf("closer must be status=closed at ledger %d, got status=%s closed_at=%v", anchor+100, closerStatus, closedAt)
	}
}

// TestCloseEmitsTombstoneRowAndClosedCurrent pins the tombstone shape end to
// end: an explicit on-chain close produces (1) an append-only zero-amount
// tombstone row in blend_position_snapshots at the close ledger and (2)
// status=closed + closed_at_ledger on the blend_positions_current row; and
// (3) the fold invariant — an empty on-chain liabilities map means NO active
// liability row survives for that user/pool.
func TestCloseEmitsTombstoneRowAndClosedCurrent(t *testing.T) {
	pool := newEmissionTestPool(t)
	const cpool = "CPOOL"

	borrower := []contracts.UserReservePosition{
		userRow("GBORROW", cpool, "CUSDC", contracts.PositionTypeCollateral, "1000"),
		userRow("GBORROW", cpool, "CXLM", contracts.PositionTypeLiability, "400"),
	}
	window := []scriptedLedger{
		{ledger: 500, users: borrower,
			dirty: []bindings.DirtyPosition{{Address: "GBORROW", PoolContractID: cpool, Kind: bindings.DirtyUpsert}}},
		// Full close: the Positions entry is deleted on-chain (repay + withdraw
		// in one tx) — liabilities map now empty.
		{ledger: 510, users: nil,
			dirty: []bindings.DirtyPosition{{Address: "GBORROW", PoolContractID: cpool, Kind: bindings.DirtyRemoval}}},
	}
	runEmissionWindow(t, pool, window, true)

	ctx := context.Background()
	// (1) Tombstone rows in the append-only history, zero amounts, at the close ledger.
	var tombstones int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_position_snapshots
		WHERE address='GBORROW' AND ledger=510 AND share_amount=0 AND asset_amount=0
		  AND metadata->>'status'='closed' AND metadata->>'closed_at_ledger'='510'`).Scan(&tombstones); err != nil {
		t.Fatalf("count tombstone snapshots: %v", err)
	}
	if tombstones != 2 {
		t.Fatalf("expected 2 tombstone history rows (collateral + liability), got %d", tombstones)
	}
	// History is append-only: the original ledger-500 rows must still be there.
	var opens int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_position_snapshots WHERE address='GBORROW' AND ledger=500`).Scan(&opens); err != nil {
		t.Fatalf("count open snapshots: %v", err)
	}
	if opens != 2 {
		t.Fatalf("close must not rewrite history; expected the 2 ledger-500 rows intact, got %d", opens)
	}

	// (2) Current rows flipped to closed.
	var closed int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_positions_current
		WHERE address='GBORROW' AND status='closed' AND closed_at_ledger=510`).Scan(&closed); err != nil {
		t.Fatalf("count closed current rows: %v", err)
	}
	if closed != 2 {
		t.Fatalf("expected both current rows closed at 510, got %d", closed)
	}

	// (3) The fold invariant: empty on-chain liabilities map => empty ACTIVE
	// current liabilities for the user/pool.
	var activeLiabilities int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_positions_current
		WHERE address='GBORROW' AND contract=$1 AND position_type='liability' AND status='active'`, cpool).Scan(&activeLiabilities); err != nil {
		t.Fatalf("count active liabilities: %v", err)
	}
	if activeLiabilities != 0 {
		t.Fatalf("on-chain liabilities map is empty; active current liabilities must be 0, got %d", activeLiabilities)
	}
}

// TestEmptyMapCloseThenReopen drives the full lifecycle through the real gold
// writer: open -> empty-map close (dirty UPSERT, zero projected rows — the
// acceptance sweep's 298-address defect class) -> re-open. The close must
// land a tombstone history row and flip the current row to status=closed;
// the re-open must flip it back to active with closed_at_ledger cleared.
func TestEmptyMapCloseThenReopen(t *testing.T) {
	pool := newEmissionTestPool(t)
	const cpool = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	const addr = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const asset = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"
	up := bindings.DirtyPosition{Address: addr, PoolContractID: cpool, Kind: bindings.DirtyUpsert}

	window := []scriptedLedger{
		// Open.
		{ledger: 63_415_300, users: []contracts.UserReservePosition{
			userRow(addr, cpool, asset, contracts.PositionTypeCollateral, "1757269709"),
		}, dirty: []bindings.DirtyPosition{up}},
		// Empty-map close: the entry survives on-chain with emptied maps, the
		// dirty set reports an UPSERT, the folded state carries no rows.
		{ledger: 63_452_614, users: nil, dirty: []bindings.DirtyPosition{up}},
		// Re-open.
		{ledger: 63_460_000, users: []contracts.UserReservePosition{
			userRow(addr, cpool, asset, contracts.PositionTypeCollateral, "42"),
		}, dirty: []bindings.DirtyPosition{up}},
	}

	ctx := context.Background()

	// Leg 1: stop after the close, assert the closed shape.
	runEmissionWindow(t, pool, window[:2], true)
	var status string
	var closedAt *int64
	var share string
	if err := pool.QueryRow(ctx, `
		SELECT status, closed_at_ledger, share_amount::text FROM blend_positions_current
		WHERE address=$1 AND contract=$2 AND asset_id=$3`, addr, cpool, asset).Scan(&status, &closedAt, &share); err != nil {
		t.Fatalf("read current row after close: %v", err)
	}
	if status != "closed" || closedAt == nil || *closedAt != 63_452_614 || share != "0" {
		t.Fatalf("empty-map close must flip current to closed@63452614 with zero amounts, got status=%s closed_at=%v share=%s", status, closedAt, share)
	}
	var tombstones int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_position_snapshots
		WHERE address=$1 AND ledger=63452614 AND share_amount=0 AND metadata->>'status'='closed'`, addr).Scan(&tombstones); err != nil {
		t.Fatalf("count tombstone rows: %v", err)
	}
	if tombstones != 1 {
		t.Fatalf("empty-map close must append exactly 1 tombstone history row, got %d", tombstones)
	}

	// Leg 2: full window including the re-open.
	runEmissionWindow(t, pool, window, true)
	if err := pool.QueryRow(ctx, `
		SELECT status, closed_at_ledger, share_amount::text FROM blend_positions_current
		WHERE address=$1 AND contract=$2 AND asset_id=$3`, addr, cpool, asset).Scan(&status, &closedAt, &share); err != nil {
		t.Fatalf("read current row after re-open: %v", err)
	}
	if status != "active" || closedAt != nil || share != "42" {
		t.Fatalf("re-open must flip current back to active with closed_at_ledger cleared, got status=%s closed_at=%v share=%s", status, closedAt, share)
	}
}

// TestRestartThenExitFallsBackToGoldForTombstone is the mandatory regression
// for the ghost-position defect (SDF-VALIDATOR-INVESTIGATION.md Defect A):
// previousState is the live process's own in-memory fold accumulator and is
// never hydrated from gold on cold start, so a freshly-started process has
// NO previousState entry for a position whose last on-chain touch predates
// its own boot. Before the fix, that made a full exit indistinguishable from
// "nothing to close" (zero tombstone rows emitted, gold's stale active row
// left standing forever). The fix: tombstonesForDroppedKeys falls back to
// gold's blend_positions_current (fetchActive) as the diff basis for any
// dirty pair absent from previousState.
//
// This fixture seeds an ACTIVE row directly into blend_positions_current
// (simulating a position touched before this process instance ever started —
// no runEmissionWindow call precedes it, so nothing is in previousState),
// then folds a full-exit ledger for that user with previousState=nil (a cold
// start) and the real ActiveCurrentPositions fetcher wired in. It asserts the
// emitted tombstone AND that the gold row lands status=closed.
func TestRestartThenExitFallsBackToGoldForTombstone(t *testing.T) {
	pool := newEmissionTestPool(t)
	ctx := context.Background()
	store := orion.New(pool)

	const cpool = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	const addr = "GDN6CJZE7RHQ6MCSTHU4SMXGLBIGY7ZZLJNY4GV2RWRSU7HAKPHIWDOW"
	const asset = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"

	// Seed gold with an active row this process instance never folded itself
	// — the pre-existing state a restarted relay finds on disk, with nothing
	// in memory to match it.
	if _, err := pool.Exec(ctx, `
		INSERT INTO blend_positions_current (
			address, protocol, contract, asset_id, position_type,
			share_amount, asset_amount, usd_value, apy,
			status, archived, closed_at_ledger, ledger, metadata, updated_at
		) VALUES ($1, 'blend', $2, $3, 'collateral', 5538436770, 5538436770, 0, NULL,
			'active', FALSE, NULL, 63415284, '{}', now())
	`, addr, cpool, asset); err != nil {
		t.Fatalf("seed pre-existing active row: %v", err)
	}

	// Cold-start fold: previousState is nil (fresh process, nothing folded
	// yet), the folded state has no rows for addr (full exit, empty maps),
	// and the dirty set reports the exit as an UPSERT (the empty-map-upsert
	// shape, per emission.go's doc comment on tombstonesForDroppedKeys).
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: addr, PoolContractID: cpool, Kind: bindings.DirtyUpsert},
	}}
	next := &bindings.LedgerState{}
	positions, _, ok, err := emitDirtyPositions(ctx, adapter, next, nil, 63_477_147, closeTimeFor(63_477_147), "blend", store.ActiveCurrentPositions)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 1 {
		t.Fatalf("expected exactly 1 tombstone from the gold fallback, got %d: %+v", len(positions), positions)
	}
	p := positions[0]
	if p.Address != addr || p.ContractID != cpool || p.AssetID != asset {
		t.Fatalf("tombstone must target the seeded gold row, got %+v", p)
	}
	if p.ShareAmount != "0" || p.Metadata["status"] != "closed" || p.Metadata["closed_at_ledger"] != "63477147" {
		t.Fatalf("tombstone shape wrong: %+v meta=%+v", p, p.Metadata)
	}

	persistWrite(t, store, 63_477_147, positions)

	var status string
	var closedAt *int64
	if err := pool.QueryRow(ctx, `
		SELECT status, closed_at_ledger FROM blend_positions_current
		WHERE address=$1 AND contract=$2 AND asset_id=$3`, addr, cpool, asset).Scan(&status, &closedAt); err != nil {
		t.Fatalf("read current row after cold-start exit: %v", err)
	}
	if status != "closed" || closedAt == nil || *closedAt != 63_477_147 {
		t.Fatalf("restart-then-exit must close the pre-existing gold row, got status=%s closed_at=%v", status, closedAt)
	}
}

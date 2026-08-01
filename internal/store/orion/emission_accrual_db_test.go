package orion

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// i128Max is the largest value the on-chain i128 accrual fields can carry —
// the extreme-value probe for the NUMERIC(40,0) columns.
const i128Max = "170141183460469231731687303715884105727"

// TestReserveEmissionAccrualAbsentNotZero is the relay#26 accrual gate at the
// store layer: the widened blend_reserve_emission_snapshots columns
// (emission_index / emission_last_time, lidapters v0.11.0) land decoded
// values verbatim, and a side whose accrual half is absent on-chain lands
// NULL — never a fabricated 0. Both v0.11.0 row shapes are pinned: a
// config-only side (EmisConfig without EmisData) and an accrual-only side
// (the v2 merged ReserveEmissionData without an active config).
func TestReserveEmissionAccrualAbsentNotZero(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(63000100)
	closeTime := time.Unix(1_753_000_000, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			ReserveEmissions: []bindings.ReserveEmission{
				// Config-only: accrual half absent on-chain.
				{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					Side: "supply", EPSRaw: "1000000", IndexRaw: "", LastTimeRaw: "",
					LedgerSeq: ledger,
				},
				// Accrual-only: no active config, extreme index value.
				{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					Side: "borrow", EPSRaw: "", IndexRaw: i128Max, LastTimeRaw: "1752999995",
					LedgerSeq: ledger,
				},
			},
		},
	}
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var eps, index *string
	var lastTime *int64
	if err := pool.QueryRow(ctx, `
		SELECT eps::text, emission_index::text, emission_last_time
		FROM blend_reserve_emission_snapshots
		WHERE contract='CPOOL' AND side='supply' AND ledger=$1`, ledger).Scan(&eps, &index, &lastTime); err != nil {
		t.Fatalf("read supply side: %v", err)
	}
	if eps == nil || *eps != "1000000" {
		t.Fatalf("supply eps = %v, want 1000000", eps)
	}
	if index != nil || lastTime != nil {
		t.Fatalf("config-only side must keep accrual NULL (absent, never zero), got index=%v last_time=%v", index, lastTime)
	}

	if err := pool.QueryRow(ctx, `
		SELECT eps::text, emission_index::text, emission_last_time
		FROM blend_reserve_emission_snapshots
		WHERE contract='CPOOL' AND side='borrow' AND ledger=$1`, ledger).Scan(&eps, &index, &lastTime); err != nil {
		t.Fatalf("read borrow side: %v", err)
	}
	if eps != nil {
		t.Fatalf("accrual-only side must keep eps NULL (no active config), got %v", *eps)
	}
	if index == nil || *index != i128Max {
		t.Fatalf("borrow emission_index = %v, want the decoded i128 max", index)
	}
	if lastTime == nil || *lastTime != 1752999995 {
		t.Fatalf("borrow emission_last_time = %v, want 1752999995", lastTime)
	}

	// The current view serves the accrual columns alongside the config ones.
	var viewIndex *string
	if err := pool.QueryRow(ctx, `
		SELECT emission_index::text FROM blend_reserve_emission_snapshots_current
		WHERE contract='CPOOL' AND side='borrow'`).Scan(&viewIndex); err != nil {
		t.Fatalf("read current view: %v", err)
	}
	if viewIndex == nil || *viewIndex != i128Max {
		t.Fatalf("current view emission_index = %v, want the decoded i128 max", viewIndex)
	}
}

// TestReserveEmissionAccrualChangeOnly proves the accrual columns participate
// in the change-only decision: an accrual advance with an unchanged config
// must append a new row (the pre-widening writer would have skipped it).
func TestReserveEmissionAccrualChangeOnly(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	writeAt := func(ledger int64, index, lastTime string) AdapterLedgerWrite {
		return AdapterLedgerWrite{
			AdapterID: "blend",
			Protocol:  "blend",
			Output: &bindings.TransformOutput{
				ReserveEmissions: []bindings.ReserveEmission{{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					Side: "supply", EPSRaw: "1000000", IndexRaw: index, LastTimeRaw: lastTime,
					LedgerSeq: ledger,
				}},
			},
		}
	}
	persist := func(ledger int64, w AdapterLedgerWrite) {
		t.Helper()
		if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger,
			time.Unix(1_753_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{w}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	persist(100, writeAt(100, "5000", "1752000000"))
	persist(110, writeAt(110, "5000", "1752000000")) // fully unchanged -> skipped
	persist(120, writeAt(120, "7000", "1752000600")) // accrual advanced, config unchanged -> new row

	var ledgers []int64
	rows, err := pool.Query(ctx, `SELECT ledger FROM blend_reserve_emission_snapshots WHERE contract='CPOOL' ORDER BY ledger`)
	if err != nil {
		t.Fatalf("query ledgers: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var l int64
		if err := rows.Scan(&l); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ledgers = append(ledgers, l)
	}
	if len(ledgers) != 2 || ledgers[0] != 100 || ledgers[1] != 120 {
		t.Fatalf("emission snapshot ledgers = %v, want [100 120] (110 skipped as unchanged, 120 kept for the accrual advance)", ledgers)
	}
}

// TestPersistLedgerAppendsUserEmissionSnapshot is the per-user half of the
// relay#26 accrual gate: PersistLedger folds TransformOutput.UserEmissions
// into blend_user_emission_snapshots keyed by the raw reserve_token_id, with
// asset_id NULL when the adapter could not resolve it (never guessed) and an
// empty accrual field NULL (absent, never zero). A user with no on-chain
// UserEmis entry gets no row at all.
func TestPersistLedgerAppendsUserEmissionSnapshot(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(63000200)
	closeTime := time.Unix(1_753_100_000, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			UserEmissions: []bindings.UserEmission{
				// Resolved asset, supply side (odd token id), extreme accrued.
				{
					Protocol: "blend", ContractID: "CPOOL", Address: "GUSERA",
					AssetID: "CASSET", ReserveTokenID: 3, Side: "supply",
					IndexRaw: "123456789012345678", AccruedRaw: i128Max, LedgerSeq: ledger,
				},
				// Unresolvable reserve token: asset_id must land NULL, and the
				// missing accrued must land NULL — absent, never zero.
				{
					Protocol: "blend", ContractID: "CPOOL", Address: "GUSERB",
					AssetID: "", ReserveTokenID: 4, Side: "borrow",
					IndexRaw: "42", AccruedRaw: "", LedgerSeq: ledger,
				},
			},
		},
	}
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var assetID, index, accrued *string
	var side string
	if err := pool.QueryRow(ctx, `
		SELECT asset_id, side, emission_index::text, accrued::text
		FROM blend_user_emission_snapshots
		WHERE address='GUSERA' AND contract='CPOOL' AND reserve_token_id=3 AND ledger=$1`, ledger).Scan(&assetID, &side, &index, &accrued); err != nil {
		t.Fatalf("read resolved row: %v", err)
	}
	if assetID == nil || *assetID != "CASSET" || side != "supply" {
		t.Fatalf("resolved row: asset_id=%v side=%s, want CASSET/supply", assetID, side)
	}
	if index == nil || *index != "123456789012345678" {
		t.Fatalf("resolved row emission_index = %v, want the decoded value", index)
	}
	if accrued == nil || *accrued != i128Max {
		t.Fatalf("resolved row accrued = %v, want the decoded i128 max", accrued)
	}

	if err := pool.QueryRow(ctx, `
		SELECT asset_id, side, emission_index::text, accrued::text
		FROM blend_user_emission_snapshots
		WHERE address='GUSERB' AND contract='CPOOL' AND reserve_token_id=4 AND ledger=$1`, ledger).Scan(&assetID, &side, &index, &accrued); err != nil {
		t.Fatalf("read unresolved row: %v", err)
	}
	if assetID != nil {
		t.Fatalf("unresolved reserve token must keep asset_id NULL (never guessed), got %v", *assetID)
	}
	if accrued != nil {
		t.Fatalf("absent accrued must land NULL (never zero), got %v", *accrued)
	}
	if index == nil || *index != "42" {
		t.Fatalf("unresolved row emission_index = %v, want 42", index)
	}

	// Absent entries produce no row: only the two persisted addresses exist.
	var total int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_user_emission_snapshots WHERE ledger=$1`, ledger).Scan(&total); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if total != 2 {
		t.Fatalf("expected exactly 2 user emission rows, got %d", total)
	}
}

// TestUserEmissionSnapshotChangeOnly proves the per-user writer is change-only
// and the current view serves the latest checkpoint: an unchanged entry at a
// later ledger writes no new row; an accrual advance does, and _current moves
// with it.
func TestUserEmissionSnapshotChangeOnly(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	writeAt := func(ledger int64, index, accrued string) AdapterLedgerWrite {
		return AdapterLedgerWrite{
			AdapterID: "blend",
			Protocol:  "blend",
			Output: &bindings.TransformOutput{
				UserEmissions: []bindings.UserEmission{{
					Protocol: "blend", ContractID: "CPOOL", Address: "GUSER",
					AssetID: "CASSET", ReserveTokenID: 1, Side: "supply",
					IndexRaw: index, AccruedRaw: accrued, LedgerSeq: ledger,
				}},
			},
		}
	}
	persist := func(ledger int64, w AdapterLedgerWrite) {
		t.Helper()
		if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger,
			time.Unix(1_753_200_000+ledger, 0).UTC(), []AdapterLedgerWrite{w}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	persist(200, writeAt(200, "1000", "50"))
	persist(210, writeAt(210, "1000", "50")) // unchanged -> skipped
	persist(220, writeAt(220, "2000", "75")) // checkpoint advanced -> new row

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_user_emission_snapshots WHERE address='GUSER'`).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 rows (200 + 220; 210 skipped as unchanged), got %d", count)
	}

	var ledger int64
	var accrued string
	if err := pool.QueryRow(ctx, `
		SELECT ledger, accrued::text FROM blend_user_emission_snapshots_current
		WHERE address='GUSER' AND contract='CPOOL' AND reserve_token_id=1`).Scan(&ledger, &accrued); err != nil {
		t.Fatalf("read current view: %v", err)
	}
	if ledger != 220 || accrued != "75" {
		t.Fatalf("current view = ledger %d accrued %s, want 220/75", ledger, accrued)
	}
}

// TestSweepOrphansUserEmissions is the user-emission twin of
// TestSweepOrphansReserveEmissions: a reproject-with-sweep removes a key the
// corrected fold no longer produces at this ledger while keeping the produced
// one; a constructive write leaves both alone.
func TestSweepOrphansUserEmissions(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	const ledger = int64(63000300)
	closeTime := time.Unix(1_753_300_000, 0).UTC()

	seedOrphan := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO blend_user_emission_snapshots (observed_at, address, protocol, contract, reserve_token_id, side, emission_index, accrued, ledger)
			VALUES ($1, 'GORPHAN', 'blend', 'CPOOL', 2, 'borrow', 10, 10, $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed user emission orphan: %v", err)
		}
	}
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			UserEmissions: []bindings.UserEmission{{
				Protocol: "blend", ContractID: "CPOOL", Address: "GUSER",
				AssetID: "CASSET", ReserveTokenID: 1, Side: "supply",
				IndexRaw: "1000", AccruedRaw: "50", LedgerSeq: ledger,
			}},
		},
	}
	counts := func() (kept, orphan int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_user_emission_snapshots WHERE address='GUSER' AND ledger=$1`, ledger).Scan(&kept); err != nil {
			t.Fatalf("count kept: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_user_emission_snapshots WHERE address='GORPHAN' AND ledger=$1`, ledger).Scan(&orphan); err != nil {
			t.Fatalf("count orphan: %v", err)
		}
		return kept, orphan
	}

	truncateGold(t, pool)
	seedOrphan()
	reproject, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteReprojectWithSweep})
	if err != nil {
		t.Fatalf("new reproject writer: %v", err)
	}
	if err := reproject.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("reproject persist: %v", err)
	}
	if kept, orphan := counts(); kept != 1 || orphan != 0 {
		t.Fatalf("reproject-with-sweep: expected kept=1 orphan=0, got kept=%d orphan=%d", kept, orphan)
	}

	truncateGold(t, pool)
	seedOrphan()
	constructive, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new constructive writer: %v", err)
	}
	if err := constructive.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("constructive persist: %v", err)
	}
	if kept, orphan := counts(); kept != 1 || orphan != 1 {
		t.Fatalf("constructive: expected kept=1 orphan=1 (orphan kept), got kept=%d orphan=%d", kept, orphan)
	}
}

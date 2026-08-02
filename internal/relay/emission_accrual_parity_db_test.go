package relay

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestEmissionAccrualFoldEndToEnd is the relay#26 accrual gate end to end:
// the REAL lidapters v0.11.0 blend Transform over a synthetic LedgerState
// carrying per-reserve emission accrual (ReserveState.*EmisIndexRaw/
// *EmisLastTimeRaw) and per-user accrual (LedgerState.UserEmissions), folded
// through the REAL gold writer. It pins the absent-not-zero contract at every
// hop: a side with config but no accrual lands NULL accrual columns; a side
// with accrual but no config lands a row with NULL eps; a reserve with no
// emission state at all lands no row; an unresolvable user reserve token
// keeps asset_id NULL; and no value anywhere is zero-filled.
//
// The fixture is SYNTHETIC (shaped exactly like lidapters' own decode-gap
// fixtures): no captured on-chain EmisData/UserEmis fixture exists yet in any
// repo of this pipeline — the "real non-fabricated mainnet values" acceptance
// leg of #26 stays open until on-chain data is captured.
func TestEmissionAccrualFoldEndToEnd(t *testing.T) {
	pool := newEmissionTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE blend_reserve_emission_snapshots, blend_user_emission_snapshots, cursors, adapter_health, protocols CASCADE`); err != nil {
		t.Fatalf("reset emission accrual tables: %v", err)
	}

	adapter, err := blend.New(blend.Config{AllowUnknownV2: true})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}

	const ledger = int64(63_500_000)
	closeTime := time.Unix(1_753_400_000, 0).UTC()
	const i128Max = "170141183460469231731687303715884105727"

	state := &bindings.LedgerState{
		Pools: []contracts.PoolState{{
			ContractID: "CPOOL",
			Reserves: []contracts.ReserveState{
				{
					// ReserveIndexKnown mirrors a decoded ResConfig.index: since
					// lidapters' reserve-index validity hardening, only a known
					// index participates in index-based resolution.
					ReserveIndex: 0, ReserveIndexKnown: true, AssetID: "CUSDC", AssetDecimals: 7,
					// Folded ResData (the emission loop only runs for reserves
					// whose data half has folded — cold-start artifacts are skipped).
					BRateRaw: "1000000000000", DRateRaw: "1000000000000",
					BSupplyRaw: "1000", DSupplyRaw: "500",
					// Supply side: config-only — EmisConfig exists, EmisData absent.
					SupplyEmisEPSRaw:        "1000000",
					SupplyEmisExpirationRaw: "1800000000",
					// Borrow side: accrual-only — the v2 merged ReserveEmissionData
					// without an active config, at the i128 extreme.
					BorrowEmisIndexRaw:    i128Max,
					BorrowEmisLastTimeRaw: "1753399995",
				},
				// A reserve with NO emission state on either side: must produce
				// no emission rows at all.
				{
					ReserveIndex: 1, ReserveIndexKnown: true, AssetID: "CXLM", AssetDecimals: 7,
					BRateRaw: "1000000000000", DRateRaw: "1000000000000",
					BSupplyRaw: "10", DSupplyRaw: "5",
				},
			},
		}},
		UserEmissions: []contracts.UserEmissionState{
			// res_token_id 1 = reserve index 0, supply side -> resolves to CUSDC.
			{Address: "GUSERA", PoolContractID: "CPOOL", ReserveTokenID: 1, IndexRaw: "5000", AccruedRaw: "999"},
			// Unknown pool: asset must stay unresolved (NULL in gold), the row
			// still folds with its raw reserve token id.
			{Address: "GUSERB", PoolContractID: "CUNKNOWNPOOL", ReserveTokenID: 4, IndexRaw: "12", AccruedRaw: i128Max},
		},
	}

	out, err := adapter.Transform(bindings.TransformInput{
		LedgerSeq: ledger,
		CloseTime: closeTime,
		State:     state,
	})
	if err != nil {
		t.Fatalf("transform: %v", err)
	}
	if len(out.ReserveEmissions) != 2 {
		t.Fatalf("expected 2 reserve emission rows from the adapter (one per side with state), got %d", len(out.ReserveEmissions))
	}
	if len(out.UserEmissions) != 2 {
		t.Fatalf("expected 2 user emission rows from the adapter, got %d", len(out.UserEmissions))
	}

	store := orion.New(pool)
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime,
		[]orion.AdapterLedgerWrite{{AdapterID: "blend", Protocol: "blend", Output: out}}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	// Reserve side: config-only supply row keeps accrual NULL.
	var eps, index *string
	var lastTime *int64
	if err := pool.QueryRow(ctx, `
		SELECT eps::text, emission_index::text, emission_last_time
		FROM blend_reserve_emission_snapshots_current
		WHERE contract='CPOOL' AND asset_id='CUSDC' AND side='supply'`).Scan(&eps, &index, &lastTime); err != nil {
		t.Fatalf("read supply side: %v", err)
	}
	if eps == nil || *eps != "1000000" {
		t.Fatalf("supply eps = %v, want 1000000", eps)
	}
	if index != nil || lastTime != nil {
		t.Fatalf("config-only side must fold NULL accrual (absent, never zero), got index=%v last_time=%v", index, lastTime)
	}

	// Accrual-only borrow row keeps eps NULL and carries the checkpoint verbatim.
	if err := pool.QueryRow(ctx, `
		SELECT eps::text, emission_index::text, emission_last_time
		FROM blend_reserve_emission_snapshots_current
		WHERE contract='CPOOL' AND asset_id='CUSDC' AND side='borrow'`).Scan(&eps, &index, &lastTime); err != nil {
		t.Fatalf("read borrow side: %v", err)
	}
	if eps != nil {
		t.Fatalf("accrual-only side must fold NULL eps (no active config), got %v", *eps)
	}
	if index == nil || *index != i128Max || lastTime == nil || *lastTime != 1753399995 {
		t.Fatalf("borrow accrual = index %v last_time %v, want the decoded values verbatim", index, lastTime)
	}

	// The emission-free reserve produced no rows on either side.
	var xlmRows int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_reserve_emission_snapshots WHERE asset_id='CXLM'`).Scan(&xlmRows); err != nil {
		t.Fatalf("count CXLM rows: %v", err)
	}
	if xlmRows != 0 {
		t.Fatalf("reserve with no emission state must fold no rows, got %d", xlmRows)
	}

	// User side: the resolved entry carries asset + side from the pool's
	// reserve list; the unknown-pool entry keeps asset_id NULL.
	var assetID, accrued *string
	var side string
	if err := pool.QueryRow(ctx, `
		SELECT asset_id, side, accrued::text FROM blend_user_emission_snapshots_current
		WHERE address='GUSERA' AND contract='CPOOL' AND reserve_token_id=1`).Scan(&assetID, &side, &accrued); err != nil {
		t.Fatalf("read resolved user row: %v", err)
	}
	if assetID == nil || *assetID != "CUSDC" || side != "supply" {
		t.Fatalf("resolved user row = asset %v side %s, want CUSDC/supply", assetID, side)
	}
	if accrued == nil || *accrued != "999" {
		t.Fatalf("resolved user accrued = %v, want 999", accrued)
	}
	if err := pool.QueryRow(ctx, `
		SELECT asset_id, side, accrued::text FROM blend_user_emission_snapshots_current
		WHERE address='GUSERB' AND contract='CUNKNOWNPOOL' AND reserve_token_id=4`).Scan(&assetID, &side, &accrued); err != nil {
		t.Fatalf("read unresolved user row: %v", err)
	}
	if assetID != nil {
		t.Fatalf("unresolved user row must keep asset_id NULL (never guessed), got %v", *assetID)
	}
	if accrued == nil || *accrued != i128Max {
		t.Fatalf("unresolved user accrued = %v, want the i128 extreme verbatim", accrued)
	}

	// No zero-filling anywhere: the fold wrote exactly the rows the chain
	// carries — 2 reserve sides, 2 user entries.
	var reserveRows, userRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_emission_snapshots`).Scan(&reserveRows); err != nil {
		t.Fatalf("count reserve rows: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_user_emission_snapshots`).Scan(&userRows); err != nil {
		t.Fatalf("count user rows: %v", err)
	}
	if reserveRows != 2 || userRows != 2 {
		t.Fatalf("fold wrote %d reserve / %d user rows, want exactly 2/2 — nothing fabricated", reserveRows, userRows)
	}
}

// TestEmissionAccrualDirtyModeStripKeepsUserEmissions pins the dirty-mode
// interaction: stateWithoutUserScope strips Users/Backstops before Transform,
// but LedgerState.UserEmissions is NOT part of the user-scope strip — the
// per-user accrual entries must still be emitted by Transform in dirty mode,
// or every event ledger would silently drop the accrual surface.
func TestEmissionAccrualDirtyModeStripKeepsUserEmissions(t *testing.T) {
	adapter, err := blend.New(blend.Config{AllowUnknownV2: true})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	state := &bindings.LedgerState{
		Users: []contracts.UserReservePosition{
			userRow("GUSER", "CPOOL", "CUSDC", contracts.PositionTypeSupply, "100"),
		},
		UserEmissions: []contracts.UserEmissionState{
			{Address: "GUSER", PoolContractID: "CPOOL", ReserveTokenID: 1, IndexRaw: "5000", AccruedRaw: "999"},
		},
	}
	stripped := stateWithoutUserScope(state)
	if len(stripped.Users) != 0 {
		t.Fatalf("strip must drop Users, kept %d", len(stripped.Users))
	}
	out, err := adapter.Transform(bindings.TransformInput{
		LedgerSeq: 100,
		CloseTime: time.Unix(1_753_400_000, 0).UTC(),
		State:     stripped,
	})
	if err != nil {
		t.Fatalf("transform stripped state: %v", err)
	}
	if len(out.UserEmissions) != 1 || out.UserEmissions[0].AccruedRaw != "999" {
		t.Fatalf("dirty-mode Transform must still emit UserEmissions, got %+v", out.UserEmissions)
	}
	if len(out.Positions) != 0 {
		t.Fatalf("stripped state must emit no positions, got %d", len(out.Positions))
	}
}

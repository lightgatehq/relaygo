package orion

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

// TestLoadActivePositionsReturnsOnlyMatchingActiveKeys pins LoadActivePositions'
// contract: only status='active' rows for the requested protocol come back, as
// key-only positions (identity 4-tuple populated, amounts zero-value) — the
// diff basis seedPriorPositions hydrates the fold's prior state from.
func TestLoadActivePositionsReturnsOnlyMatchingActiveKeys(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE blend_positions_current`); err != nil {
		t.Fatalf("truncate blend_positions_current: %v", err)
	}
	insert := func(address, protocol, contract, assetID, positionType, status string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO blend_positions_current (
				address, protocol, contract, asset_id, position_type,
				share_amount, asset_amount, status, ledger
			) VALUES ($1, $2, $3, $4, $5::position_type, 100, 100, $6, 42)`,
			address, protocol, contract, assetID, positionType, status); err != nil {
			t.Fatalf("insert %s row: %v", status, err)
		}
	}
	insert("GACTIVE", "blend", "CPOOL", "CUSDC", "collateral", "active")
	insert("GCLOSED", "blend", "CPOOL", "CXLM", "supply", "closed")
	insert("GOTHER", "otherproto", "CPOOL2", "CUSDC", "supply", "active")

	store := New(pool)
	got, err := store.LoadActivePositions(ctx, "blend")
	if err != nil {
		t.Fatalf("LoadActivePositions: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected exactly the 1 active blend key, got %d: %+v", len(got), got)
	}
	p := got[0]
	if p.Address != "GACTIVE" || p.ContractID != "CPOOL" || p.AssetID != "CUSDC" || p.PositionType != contracts.PositionTypeCollateral {
		t.Fatalf("wrong key fields: %+v", p)
	}
	if p.ShareAmount != "" || p.AssetAmount != "" || p.USDValue != "" {
		t.Fatalf("key list must carry no amounts, got %+v", p)
	}
}

// TestLoadActivePositionsForPairsScopesToRequestedPairs pins the gold
// fallback's query contract: only status='active' rows of the requested
// protocol AND (address, contract) pairs come back; other pairs, closed rows,
// and other protocols stay out.
func TestLoadActivePositionsForPairsScopesToRequestedPairs(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE blend_positions_current`); err != nil {
		t.Fatalf("truncate blend_positions_current: %v", err)
	}
	insert := func(address, protocol, contract, assetID, positionType, status string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO blend_positions_current (
				address, protocol, contract, asset_id, position_type,
				share_amount, asset_amount, status, ledger
			) VALUES ($1, $2, $3, $4, $5::position_type, 100, 100, $6, 42)`,
			address, protocol, contract, assetID, positionType, status); err != nil {
			t.Fatalf("insert %s row: %v", status, err)
		}
	}
	insert("GWANTED", "blend", "CPOOL", "CUSDC", "supply", "active")
	insert("GWANTED", "blend", "CPOOL", "CXLM", "liability", "active")
	insert("GWANTED", "blend", "CPOOL", "CEURC", "collateral", "closed")
	insert("GWANTED", "blend", "CPOOL2", "CUSDC", "supply", "active")
	insert("GUNASKED", "blend", "CPOOL", "CUSDC", "supply", "active")
	insert("GWANTED", "otherproto", "CPOOL", "CUSDC", "supply", "active")

	store := New(pool)
	got, err := store.LoadActivePositionsForPairs(ctx, "blend", [][2]string{{"GWANTED", "CPOOL"}})
	if err != nil {
		t.Fatalf("LoadActivePositionsForPairs: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected exactly the pair's 2 active blend keys, got %d: %+v", len(got), got)
	}
	for _, p := range got {
		if p.Address != "GWANTED" || p.ContractID != "CPOOL" {
			t.Fatalf("row outside the requested pair: %+v", p)
		}
		if p.ShareAmount != "" || p.AssetAmount != "" {
			t.Fatalf("key list must carry no amounts, got %+v", p)
		}
	}

	// Empty pair list: no query, no rows.
	got, err = store.LoadActivePositionsForPairs(ctx, "blend", nil)
	if err != nil || got != nil {
		t.Fatalf("empty pair list must return nothing, got %v err=%v", got, err)
	}
}

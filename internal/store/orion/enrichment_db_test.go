package orion

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// TestCuratedEnrichmentSurvivesFold proves the curated-preservation predicates:
// a curated asset symbol/name (and a curated pool display name) seeded into
// gold survives a fold whose incoming values are the address fallback (the fold
// cannot decode SEP-41 metadata yet — lidapters#8), while a REAL decoded value
// still overwrites.
func TestCuratedEnrichmentSurvivesFold(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()

	const assetID = "CASSETCURATED"
	const poolID = "CPOOLCURATED"

	fold := func(ledger int64, reserveMeta map[string]string) {
		t.Helper()
		meta := map[string]string{"asset_decimals": "7"}
		for k, v := range reserveMeta {
			meta[k] = v
		}
		write := AdapterLedgerWrite{
			AdapterID: "blend", Protocol: "blend", Version: "v1",
			Output: &bindings.TransformOutput{
				LedgerSeq: ledger,
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: poolID, AssetID: assetID,
					LedgerSeq: ledger, Metadata: meta,
				}},
				Contracts: []bindings.Contract{{
					Address: poolID, Protocol: "blend", ContractType: "pool",
					FirstSeenLedger: ledger, Metadata: map[string]string{},
				}},
			},
		}
		if err := store.PersistLedger(ctx, "cur_test", "event_backfill", ledger, time.Unix(1_700_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	readAsset := func() (symbol, name string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT symbol, COALESCE(name,'') FROM assets WHERE contract_id=$1`, assetID).Scan(&symbol, &name); err != nil {
			t.Fatalf("read asset: %v", err)
		}
		return symbol, name
	}
	readPoolName := func() string {
		t.Helper()
		var name string
		if err := pool.QueryRow(ctx, `SELECT name FROM contracts WHERE address=$1`, poolID).Scan(&name); err != nil {
			t.Fatalf("read contract name: %v", err)
		}
		return name
	}

	// 1. First fold: the address fallback lands (symbol=name=contract_id).
	fold(100, nil)
	if sym, _ := readAsset(); sym != assetID {
		t.Fatalf("expected address-fallback symbol %s, got %s", assetID, sym)
	}
	if got := readPoolName(); got != poolID {
		t.Fatalf("expected address-fallback pool name %s, got %s", poolID, got)
	}

	// 2. Curate (what the seed artifact does), then re-fold with the fallback:
	// curated values must survive.
	if _, err := pool.Exec(ctx, `UPDATE assets SET symbol='USDC', name='USD Coin' WHERE contract_id=$1`, assetID); err != nil {
		t.Fatalf("curate asset: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE contracts SET name='TestnetV2' WHERE address=$1`, poolID); err != nil {
		t.Fatalf("curate pool name: %v", err)
	}
	fold(101, nil)
	if sym, name := readAsset(); sym != "USDC" || name != "USD Coin" {
		t.Fatalf("curated symbol/name clobbered by fallback fold: symbol=%s name=%s", sym, name)
	}
	if got := readPoolName(); got != "TestnetV2" {
		t.Fatalf("curated pool name clobbered by fallback fold: %s", got)
	}

	// 3. A REAL decoded symbol/name (once lidapters#8 lands) still overwrites.
	fold(102, map[string]string{"asset_symbol": "USDX", "asset_name": "USD Coin X"})
	if sym, name := readAsset(); sym != "USDX" || name != "USD Coin X" {
		t.Fatalf("real decoded symbol/name must overwrite curation: symbol=%s name=%s", sym, name)
	}
}

// TestPriceUpdatedAtGatesOnRealPriceChange proves price_updated_at tracks when
// the price last moved, not when the fold last touched the row: a same-price
// re-fold leaves it stable, and only a real price change advances it.
func TestPriceUpdatedAtGatesOnRealPriceChange(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()

	const assetID = "CASSETPRICE"
	const poolID = "CPOOLPRICE"

	fold := func(ledger int64, price string) {
		t.Helper()
		write := AdapterLedgerWrite{
			AdapterID: "blend", Protocol: "blend", Version: "v1",
			Output: &bindings.TransformOutput{
				LedgerSeq: ledger,
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: poolID, AssetID: assetID,
					LedgerSeq: ledger,
					Metadata:  map[string]string{"asset_decimals": "7", "oracle_price_usd": price},
				}},
				Contracts: []bindings.Contract{{
					Address: poolID, Protocol: "blend", ContractType: "pool",
					FirstSeenLedger: ledger, Metadata: map[string]string{},
				}},
			},
		}
		if err := store.PersistLedger(ctx, "price_test", "event_backfill", ledger, time.Unix(1_700_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	readUpdatedAt := func() time.Time {
		t.Helper()
		var ts time.Time
		if err := pool.QueryRow(ctx, `SELECT price_updated_at FROM assets WHERE contract_id=$1`, assetID).Scan(&ts); err != nil {
			t.Fatalf("read price_updated_at: %v", err)
		}
		return ts
	}

	// 1. First fold at price 1.00 stamps price_updated_at.
	fold(200, "1.00")
	first := readUpdatedAt()

	// 2. Re-fold at the same price: price_updated_at must NOT advance.
	fold(201, "1.00")
	if got := readUpdatedAt(); !got.Equal(first) {
		t.Fatalf("same-price re-fold advanced price_updated_at: was %s, now %s", first, got)
	}

	// 3. Fold at a new price: price_updated_at must advance.
	fold(202, "2.00")
	if got := readUpdatedAt(); !got.After(first) {
		t.Fatalf("real price change did not advance price_updated_at: was %s, still %s", first, got)
	}
}

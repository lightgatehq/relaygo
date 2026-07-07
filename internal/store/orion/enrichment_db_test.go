package orion

import (
	"context"
	"testing"
	"time"

	"github.com/daccred/lidapters/bindings"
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

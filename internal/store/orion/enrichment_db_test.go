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

// TestPriceSourcePersistsExplicitOrNull is the V1-05 D-02 writer half:
// provenance is producer-owned. A reserve whose producer stated
// price_source=pool_oracle persists it; a priced reserve whose producer
// omitted the source persists a non-null price with NULL provenance — the
// writer must not invent a pool_oracle label it cannot know.
func TestPriceSourcePersistsExplicitOrNull(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()

	const poolID = "CPOOLPROV"
	fold := func(ledger int64, assetID string, reserveMeta map[string]string) {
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
		if err := store.PersistLedger(ctx, "prov_test", "event_backfill", ledger, time.Unix(1_700_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	readAsset := func(assetID, wantPrice string) (priceMatches bool, source *string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT price_usd = $2::numeric, price_source::text FROM assets WHERE contract_id=$1`, assetID, wantPrice).Scan(&priceMatches, &source); err != nil {
			t.Fatalf("read asset %s: %v", assetID, err)
		}
		return priceMatches, source
	}

	// 1. Producer-stated provenance persists.
	fold(300, "CASSETPROVEN", map[string]string{"oracle_price_usd": "1.25", "price_source": "pool_oracle"})
	priceMatches, source := readAsset("CASSETPROVEN", "1.25")
	if !priceMatches {
		t.Fatalf("expected price 1.25")
	}
	if source == nil || *source != "pool_oracle" {
		t.Fatalf("explicit provenance must persist as pool_oracle, got %v", source)
	}

	// 2. Priced but unattributed: non-null price, NULL provenance, no invented
	// label, and the write must not fail on the empty enum cast.
	fold(301, "CASSETUNATTRIBUTED", map[string]string{"oracle_price_usd": "0.75"})
	priceMatches, source = readAsset("CASSETUNATTRIBUTED", "0.75")
	if !priceMatches {
		t.Fatalf("unattributed price must still persist as 0.75")
	}
	if source != nil {
		t.Fatalf("unattributed price must persist NULL provenance, got %q", *source)
	}

	// 3. A feed's base asset has no quote in that feed by construction — it is
	// the denominator, so its price in its own quote is exactly 1. That is a
	// real price from a source that is neither an oracle read nor a feed row,
	// and 'pegged' is the label for it (migration 026). The writer must accept
	// it rather than fail the enum cast and take the ledger down with it.
	fold(302, "CASSETBASE", map[string]string{"oracle_price_usd": "1", "price_source": "pegged"})
	priceMatches, source = readAsset("CASSETBASE", "1")
	if !priceMatches {
		t.Fatalf("base-asset price must persist as 1")
	}
	if source == nil || *source != "pegged" {
		t.Fatalf("base-asset provenance must persist as pegged, got %v", source)
	}
}

// TestOracleTimestampRefreshesWithoutTouchingPriceUpdatedAt is the V1-05 D-03
// write-side guarantee: the source observation time lives in
// assets.metadata.oracle_timestamp and price_updated_at never stands in for
// it. A freshly confirmed oracle round at an unchanged price must refresh the
// metadata timestamp while leaving price_updated_at stable, so consumers
// derive staleness from the oracle timestamp and never from numeric movement.
func TestOracleTimestampRefreshesWithoutTouchingPriceUpdatedAt(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()

	const assetID = "CASSETORACLETS"
	const poolID = "CPOOLORACLETS"

	fold := func(ledger int64, price, oracleTS string) {
		t.Helper()
		write := AdapterLedgerWrite{
			AdapterID: "blend", Protocol: "blend", Version: "v1",
			Output: &bindings.TransformOutput{
				LedgerSeq: ledger,
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: poolID, AssetID: assetID,
					LedgerSeq: ledger,
					Metadata: map[string]string{
						"asset_decimals":   "7",
						"oracle_price_usd": price,
						"oracle_timestamp": oracleTS,
					},
				}},
				Contracts: []bindings.Contract{{
					Address: poolID, Protocol: "blend", ContractType: "pool",
					FirstSeenLedger: ledger, Metadata: map[string]string{},
				}},
			},
		}
		if err := store.PersistLedger(ctx, "oracles_test", "event_backfill", ledger, time.Unix(1_700_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}

	readRow := func() (oracleTS string, updatedAt time.Time) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT metadata->>'oracle_timestamp', price_updated_at FROM assets WHERE contract_id=$1`, assetID).Scan(&oracleTS, &updatedAt); err != nil {
			t.Fatalf("read asset: %v", err)
		}
		return oracleTS, updatedAt
	}

	// 1. First fold stamps both the source observation time and the movement time.
	fold(400, "1.00", "1700000100")
	_, first := readRow()

	// 2. Same price, newer oracle round: the metadata timestamp refreshes but
	// price_updated_at must NOT move — freshness comes from the oracle
	// timestamp, not from numeric movement.
	fold(401, "1.00", "1700000200")
	oracleTS, updatedAt := readRow()
	if oracleTS != "1700000200" {
		t.Fatalf("newer oracle round must refresh metadata.oracle_timestamp: got %q", oracleTS)
	}
	if !updatedAt.Equal(first) {
		t.Fatalf("unchanged price must not advance price_updated_at: was %s, now %s", first, updatedAt)
	}
}

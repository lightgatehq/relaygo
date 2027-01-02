package orion

import (
	"context"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
)

func truncateConfig(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(),
		`TRUNCATE blend_oracle_config, blend_oracle_price, blend_pool_config, blend_reserve_config`)
	if err != nil {
		t.Fatalf("truncate config: %v", err)
	}
}

func oraclePriceRec(ledger uint32, index int, priceRaw string) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.oracle_price", EntityKey: "CORACLE|" + itoa(index), Ledger: ledger,
		Payload: []byte(`{"oracle_id":"CORACLE","asset_index":` + itoa(index) + `,"price_raw":"` + priceRaw + `"}`)}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

func configWriter(t *testing.T) *Store {
	t.Helper()
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive, ConfigSchemas: blendSchemas(t)})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	truncateConfig(t, store)
	return store
}

func oracleRec(ledger uint32) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.oracle", EntityKey: "CORACLE", Ledger: ledger,
		Payload: []byte(`{"decimals":14,"assets":[{"asset_id":"CASSET","index":0},{"asset_id":"CASSET2","index":1}]}`)}
}
func poolRec(ledger uint32, status string) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.pool", EntityKey: "CPOOL", Ledger: ledger,
		Payload: []byte(`{"oracle":"CORACLE","backstop":"CBACKSTOP","status":"` + status + `","take_rate":"1000000","wasm_hash":"deadbeef"}`)}
}
func reserveRec(ledger uint32) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.reserve", EntityKey: "CPOOL|CASSET", Ledger: ledger,
		Payload: []byte(`{"pool_id":"CPOOL","asset_id":"CASSET","index":0,"decimals":7,"c_factor":"9000000","l_factor":"9500000","util_target":"7500000","max_util":"9500000","r_base":"100000","r_one":"400000","r_two":"2000000","r_three":"7500000","supply_cap":"0","reactivity":"20000","enabled":true}`)}
}

func persistConfig(t *testing.T, s *Store, ledger int64, recs ...bindings.ConfigRecord) {
	t.Helper()
	err := s.PersistLedger(context.Background(), "relay_blend", "event_backfill", ledger,
		time.Unix(1_700_000_000+ledger, 0).UTC(), nil, nil, recs)
	if err != nil {
		t.Fatalf("persist config @ %d: %v", ledger, err)
	}
}

func loadKinds(t *testing.T, s *Store) map[string]bindings.ConfigRecord {
	t.Helper()
	recs, err := s.LoadConfig(context.Background())
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	out := map[string]bindings.ConfigRecord{}
	for _, r := range recs {
		out[r.Kind+"|"+r.EntityKey] = r
	}
	return out
}

// TestConfig_RoundTripAndAnalytics proves the generic config store round-trips
// opaque records atomically with the cursor, rebuilds a seed via the adapter's
// HydrateConfig, and populates the manifest-declared generated columns for
// analytics — all through the single generic write path.
func TestConfig_RoundTripAndAnalytics(t *testing.T) {
	store := configWriter(t)
	ctx := context.Background()

	persistConfig(t, store, 100, oracleRec(100), oraclePriceRec(100, 0, "150000000000000"), oraclePriceRec(100, 1, "10000000000000"), poolRec(100, "active"), reserveRec(100))

	// The cursor advanced in the same tx as the config write (atomicity).
	var cursorLedger int64
	if err := store.pool.QueryRow(ctx, `SELECT ledger FROM cursors WHERE name='relay_blend'`).Scan(&cursorLedger); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursorLedger != 100 {
		t.Fatalf("cursor should have advanced to 100 atomically with config, got %d", cursorLedger)
	}

	loaded := loadKinds(t, store)
	if len(loaded) != 5 {
		t.Fatalf("expected 5 config records loaded (oracle + 2 prices + pool + reserve), got %d", len(loaded))
	}

	// Oracle price generated columns + the decimals-scaled analytics view.
	var priceRaw string
	var priceAssetIndex int
	if err := store.pool.QueryRow(ctx, `SELECT price_raw::text, asset_index FROM blend_oracle_price WHERE entity_key='CORACLE|0'`).Scan(&priceRaw, &priceAssetIndex); err != nil {
		t.Fatalf("query price generated cols: %v", err)
	}
	if priceRaw != "150000000000000" || priceAssetIndex != 0 {
		t.Fatalf("price generated cols wrong: price_raw=%s asset_index=%d", priceRaw, priceAssetIndex)
	}
	// The scaled-price view joins blend_oracle_config.decimals (14) so the raw
	// 150000000000000 reads back as 1.5 (150000000000000 / 10^14).
	var scaledNum float64
	if err := store.pool.QueryRow(ctx, `SELECT price_scaled FROM blend_oracle_price_scaled WHERE oracle_id='CORACLE' AND asset_index=0`).Scan(&scaledNum); err != nil {
		t.Fatalf("query scaled price view: %v", err)
	}
	if scaledNum < 1.4999 || scaledNum > 1.5001 {
		t.Fatalf("scaled price view wrong: got %v want ~1.5", scaledNum)
	}

	// Generated columns expose the jsonb payload to SQL analytics. The factor scale
	// (/1e7) is applied by the generated-column expression, so the raw 9000000 reads
	// back as 0.9. Compare the numeric value (round to a fixed scale) rather than the
	// full-precision text.
	var cFactor, takeRate, reactivity string
	var decimals, assetCount, reserveIndex int
	var status, poolID string
	var enabled bool
	if err := store.pool.QueryRow(ctx, `SELECT round(c_factor, 4)::text, reserve_index, pool_id, round(reactivity, 4)::text, enabled FROM blend_reserve_config WHERE entity_key='CPOOL|CASSET'`).Scan(&cFactor, &reserveIndex, &poolID, &reactivity, &enabled); err != nil {
		t.Fatalf("query reserve generated cols: %v", err)
	}
	if cFactor != "0.9000" || reserveIndex != 0 || poolID != "CPOOL" {
		t.Fatalf("reserve generated cols wrong: c_factor=%s index=%d pool_id=%s", cFactor, reserveIndex, poolID)
	}
	// reactivity (relay#27): the IR-curve reactivity constant, factor-scaled like
	// c_factor. enabled: the per-reserve "can act right now" flag — the concrete
	// field this issue exists to surface.
	if reactivity != "0.0020" || !enabled {
		t.Fatalf("reserve config gap-audit cols wrong: reactivity=%s enabled=%v", reactivity, enabled)
	}
	if err := store.pool.QueryRow(ctx, `SELECT status, round(backstop_take_rate, 4)::text FROM blend_pool_config WHERE entity_key='CPOOL'`).Scan(&status, &takeRate); err != nil {
		t.Fatalf("query pool generated cols: %v", err)
	}
	if status != "active" || takeRate != "0.1000" {
		t.Fatalf("pool generated cols wrong: status=%s take_rate=%s", status, takeRate)
	}
	if err := store.pool.QueryRow(ctx, `SELECT decimals, asset_count FROM blend_oracle_config WHERE entity_key='CORACLE'`).Scan(&decimals, &assetCount); err != nil {
		t.Fatalf("query oracle generated cols: %v", err)
	}
	if decimals != 14 || assetCount != 2 {
		t.Fatalf("oracle generated cols wrong: decimals=%d asset_count=%d", decimals, assetCount)
	}

	// The adapter rehydrates a seed LedgerState from the loaded records.
	adapter, _ := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	recs, _ := store.LoadConfig(ctx)
	seed, err := adapter.HydrateConfig(recs)
	if err != nil {
		t.Fatalf("hydrate: %v", err)
	}
	if len(seed.Pools) != 1 || seed.Pools[0].OracleContract != "CORACLE" || len(seed.Pools[0].Reserves) != 1 {
		t.Fatalf("hydrated pool wrong: %#v", seed.Pools)
	}
	// The oracle is reloaded COMPLETELY: map (2 assets) AND prices (2 indices), so a
	// restart resolves valuation on the first ledger with no null-HF window.
	if len(seed.Oracles) != 1 || len(seed.Oracles[0].Assets) != 2 || len(seed.Oracles[0].Prices) != 2 {
		t.Fatalf("hydrated oracle wrong (want 2 assets + 2 prices): %#v", seed.Oracles)
	}
}

// TestConfig_AppendOnChangeDeterministicAndTombstone proves the writer is
// append-on-change (re-folding a ledger is idempotent), reloads the latest per
// entity, and honours tombstones (a removed entity drops out of the reload set).
func TestConfig_AppendOnChangeDeterministicAndTombstone(t *testing.T) {
	store := configWriter(t)
	ctx := context.Background()

	rowCount := func(table string) int {
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}

	persistConfig(t, store, 100, poolRec(100, "active"))
	// Re-folding the same ledger overwrites in place — byte-identical, no new row.
	persistConfig(t, store, 100, poolRec(100, "active"))
	if n := rowCount("blend_pool_config"); n != 1 {
		t.Fatalf("re-folding a ledger must not add a row, got %d", n)
	}

	// A config change at a later ledger appends a new row; reload returns the latest.
	persistConfig(t, store, 200, poolRec(200, "frozen"))
	if n := rowCount("blend_pool_config"); n != 2 {
		t.Fatalf("a changed config must append a row, got %d", n)
	}
	loaded := loadKinds(t, store)
	if got := loaded["blend.pool|CPOOL"]; string(got.Payload) == "" || got.Ledger != 200 {
		t.Fatalf("reload must return the latest pool record (ledger 200), got %#v", got)
	}

	// Tombstone at a later ledger removes the entity from the reload set.
	persistConfig(t, store, 300, bindings.ConfigRecord{Kind: "blend.pool", EntityKey: "CPOOL", Ledger: 300, Removed: true})
	if _, ok := loadKinds(t, store)["blend.pool|CPOOL"]; ok {
		t.Fatal("a tombstoned entity must not appear in the reload set")
	}
}

package orion

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// TestContractProvenanceSurvivesFold proves the contracts upsert never erodes
// catalogue provenance: the relay.rs catalogue pass records wasm_hash and the
// metadata keys factory / deployment_ledger / deployment_time / share_token,
// and a later Go fold that carries none of them must leave them in place. A
// newer write's own keys still win, and a stale write only fills gaps — the
// same rule as relay.rs's CONTRACTS_UPSERT.
func TestContractProvenanceSurvivesFold(t *testing.T) {
	pool := newTestPool(t)
	store, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ctx := context.Background()
	const poolID = "CPOOLPROVENANCE"

	// The catalogue pass's row, as relay.rs writes it.
	if _, err := pool.Exec(ctx, `
		INSERT INTO contracts (address, protocol, contract_type, name, version, wasm_hash, status,
			status_updated_at, position_types, discovered_at_ledger, last_write_ledger, metadata, created_at)
		VALUES ($1, 'blend', 'pool', $1, 'v2', 'aaaa', 'active', now(),
			ARRAY['supply']::position_type[], 100, 100,
			'{"source":"relayrs","factory":"CFACTORY","deployment_ledger":100,"deployment_time":"2024-01-01T00:00:00Z","share_token":"CSHARE"}'::jsonb,
			now())`, poolID); err != nil {
		t.Fatalf("seed catalogue row: %v", err)
	}

	fold := func(ledger int64, wasm string, meta map[string]string) {
		t.Helper()
		write := AdapterLedgerWrite{
			AdapterID: "blend", Protocol: "blend", Version: "v1",
			Output: &bindings.TransformOutput{
				LedgerSeq: ledger,
				Contracts: []bindings.Contract{{
					Address: poolID, Protocol: "blend", ContractType: "pool",
					FirstSeenLedger: ledger, WasmHash: wasm, Metadata: meta,
				}},
			},
		}
		if err := store.PersistLedger(ctx, "prov_test", "event_backfill", ledger, time.Unix(1_700_000_000+ledger, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
			t.Fatalf("persist ledger %d: %v", ledger, err)
		}
	}
	read := func() (wasm string, meta map[string]any) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT COALESCE(wasm_hash,''), metadata FROM contracts WHERE address=$1`, poolID).Scan(&wasm, &meta); err != nil {
			t.Fatalf("read contract: %v", err)
		}
		return wasm, meta
	}
	wantKeys := func(meta map[string]any, want map[string]any) {
		t.Helper()
		for k, v := range want {
			if got, ok := meta[k]; !ok || got != v {
				t.Fatalf("metadata[%q] = %v (present %v), want %v; full %v", k, got, ok, v, meta)
			}
		}
	}

	// 1. A newer fold carrying no wasm hash and only its own key: provenance stays.
	fold(200, "", map[string]string{"scalar_version": "v2"})
	wasm, meta := read()
	if wasm != "aaaa" {
		t.Fatalf("wasm_hash = %q after a fold that carried none, want the catalogue's aaaa", wasm)
	}
	wantKeys(meta, map[string]any{
		"factory": "CFACTORY", "deployment_ledger": float64(100),
		"deployment_time": "2024-01-01T00:00:00Z", "share_token": "CSHARE",
		"scalar_version": "v2",
	})

	// 2. A newer fold with a real hash and an overlapping key: the newer values win.
	fold(300, "bbbb", map[string]string{"factory": "CNEWFACTORY"})
	wasm, meta = read()
	if wasm != "bbbb" {
		t.Fatalf("wasm_hash = %q, want the newer bbbb", wasm)
	}
	wantKeys(meta, map[string]any{"factory": "CNEWFACTORY", "share_token": "CSHARE"})

	// 3. A stale fold: it fills a missing key, never overwrites a present one.
	fold(250, "cccc", map[string]string{"factory": "CSTALE", "stale_only": "x"})
	wasm, meta = read()
	if wasm != "bbbb" {
		t.Fatalf("wasm_hash = %q after a stale fold, want bbbb kept", wasm)
	}
	wantKeys(meta, map[string]any{"factory": "CNEWFACTORY", "stale_only": "x"})
}

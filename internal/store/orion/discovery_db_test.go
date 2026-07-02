package orion

import (
	"context"
	"testing"
)

// TestDiscoveredContractsLifecycle proves the discovery registry's ratification
// lifecycle against the migrated schema: a discovery lands live=false at its
// deploy ledger; re-discovery widens the seen window without downgrading;
// auto-ratify flips live and stamps ratified_by/ratified_at exactly once; and
// only live rows are served to the fold seed.
func TestDiscoveredContractsLifecycle(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const poolID = "CPOOLDISCOVERED"
	write := []DiscoveredContractWrite{{
		ContractID:      poolID,
		Kind:            "pool",
		FirstSeenLedger: 100,
		Metadata:        map[string]string{"factory_id": "CFACTORY", "deploy_tx": "abc"},
	}}

	// discovered: live=false, no ratification stamp.
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write, false); err != nil {
		t.Fatalf("upsert discovered: %v", err)
	}
	var live bool
	var protocol, kind string
	var firstSeen, lastSeen int64
	var ratifiedBy *string
	if err := pool.QueryRow(ctx, `
		SELECT live, protocol, kind, first_seen_ledger, last_seen_ledger, ratified_by
		FROM discovered_contracts WHERE contract_id = $1
	`, poolID).Scan(&live, &protocol, &kind, &firstSeen, &lastSeen, &ratifiedBy); err != nil {
		t.Fatalf("read discovered row: %v", err)
	}
	if live || protocol != "blend" || kind != "pool" || firstSeen != 100 || lastSeen != 100 || ratifiedBy != nil {
		t.Fatalf("unexpected discovered row: live=%v protocol=%s kind=%s first=%d last=%d ratified_by=%v",
			live, protocol, kind, firstSeen, lastSeen, ratifiedBy)
	}

	// Not live -> not served.
	ids, err := store.LoadLiveDiscoveredContracts(ctx, "blend")
	if err != nil {
		t.Fatalf("load live: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected no live contracts before ratification, got %v", ids)
	}

	// re-discovery at a later ledger widens last_seen, keeps first_seen.
	write[0].FirstSeenLedger = 150
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write, false); err != nil {
		t.Fatalf("re-upsert: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT first_seen_ledger, last_seen_ledger FROM discovered_contracts WHERE contract_id = $1
	`, poolID).Scan(&firstSeen, &lastSeen); err != nil {
		t.Fatalf("read widened row: %v", err)
	}
	if firstSeen != 100 || lastSeen != 150 {
		t.Fatalf("expected seen window [100,150], got [%d,%d]", firstSeen, lastSeen)
	}

	// ratified (auto): live=true + stamp.
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write, true); err != nil {
		t.Fatalf("auto-ratify upsert: %v", err)
	}
	var ratifiedByVal string
	if err := pool.QueryRow(ctx, `
		SELECT live, ratified_by FROM discovered_contracts WHERE contract_id = $1
	`, poolID).Scan(&live, &ratifiedByVal); err != nil {
		t.Fatalf("read ratified row: %v", err)
	}
	if !live || ratifiedByVal != "auto_ratify" {
		t.Fatalf("expected live auto_ratify row, got live=%v ratified_by=%q", live, ratifiedByVal)
	}

	// A later re-discovery never downgrades or re-stamps.
	var ratifiedAt1, ratifiedAt2 string
	if err := pool.QueryRow(ctx, `SELECT ratified_at::text FROM discovered_contracts WHERE contract_id = $1`, poolID).Scan(&ratifiedAt1); err != nil {
		t.Fatalf("read ratified_at: %v", err)
	}
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write, true); err != nil {
		t.Fatalf("re-upsert after ratification: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT live, ratified_at::text FROM discovered_contracts WHERE contract_id = $1`, poolID).Scan(&live, &ratifiedAt2); err != nil {
		t.Fatalf("re-read ratified row: %v", err)
	}
	if !live || ratifiedAt1 != ratifiedAt2 {
		t.Fatalf("expected ratification to be stable, got live=%v ratified_at %q -> %q", live, ratifiedAt1, ratifiedAt2)
	}

	// live -> served, scoped by protocol.
	ids, err = store.LoadLiveDiscoveredContracts(ctx, "blend")
	if err != nil {
		t.Fatalf("load live after ratification: %v", err)
	}
	if len(ids) != 1 || ids[0] != poolID {
		t.Fatalf("expected [%s], got %v", poolID, ids)
	}
	ids, err = store.LoadLiveDiscoveredContracts(ctx, "otherproto")
	if err != nil {
		t.Fatalf("load live other protocol: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected protocol scoping, got %v", ids)
	}
}

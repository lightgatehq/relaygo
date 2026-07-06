package orion

import (
	"context"
	"testing"
)

// TestDiscoveredContractsLifecycle proves the discovery registry's gated
// ratification lifecycle against the migrated schema: a discovery lands
// live=false with no stamp (and is pending); re-discovery widens the seen
// window without state changes; RatifyDiscoveredContracts flips pending rows
// live with the audit stamp exactly once; an operator-demoted row (live=false,
// stamp kept — the incident mitigation shape) is never auto-re-ratified; and
// the live/pending load sets are protocol-scoped and disjoint.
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

	// discovered: live=false, no ratification stamp, pending.
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write); err != nil {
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
	if ids, err := store.LoadLiveDiscoveredContracts(ctx, "blend"); err != nil || len(ids) != 0 {
		t.Fatalf("expected no live contracts before ratification, got %v err=%v", ids, err)
	}
	if ids, err := store.LoadPendingDiscoveredContracts(ctx, "blend"); err != nil || len(ids) != 1 || ids[0] != poolID {
		t.Fatalf("expected pending [%s], got %v err=%v", poolID, ids, err)
	}

	// re-discovery at a later ledger widens last_seen, keeps first_seen, stays pending.
	write[0].FirstSeenLedger = 150
	if err := store.UpsertDiscoveredContracts(ctx, "blend", write); err != nil {
		t.Fatalf("re-upsert: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT first_seen_ledger, last_seen_ledger, live FROM discovered_contracts WHERE contract_id = $1
	`, poolID).Scan(&firstSeen, &lastSeen, &live); err != nil {
		t.Fatalf("read widened row: %v", err)
	}
	if firstSeen != 100 || lastSeen != 150 || live {
		t.Fatalf("expected pending seen window [100,150], got [%d,%d] live=%v", firstSeen, lastSeen, live)
	}

	// ratified: flips live + stamps, and reports exactly what it flipped.
	flipped, err := store.RatifyDiscoveredContracts(ctx, "blend", []string{poolID})
	if err != nil {
		t.Fatalf("ratify: %v", err)
	}
	if len(flipped) != 1 || flipped[0] != poolID {
		t.Fatalf("expected ratify to flip [%s], got %v", poolID, flipped)
	}
	var ratifiedByVal, ratifiedAt1 string
	if err := pool.QueryRow(ctx, `
		SELECT live, ratified_by, ratified_at::text FROM discovered_contracts WHERE contract_id = $1
	`, poolID).Scan(&live, &ratifiedByVal, &ratifiedAt1); err != nil {
		t.Fatalf("read ratified row: %v", err)
	}
	if !live || ratifiedByVal != "auto_ratify" {
		t.Fatalf("expected live auto_ratify row, got live=%v ratified_by=%q", live, ratifiedByVal)
	}

	// A second ratify is a no-op (already live): nothing flips, stamp stable.
	flipped, err = store.RatifyDiscoveredContracts(ctx, "blend", []string{poolID})
	if err != nil {
		t.Fatalf("re-ratify: %v", err)
	}
	var ratifiedAt2 string
	if err := pool.QueryRow(ctx, `SELECT ratified_at::text FROM discovered_contracts WHERE contract_id = $1`, poolID).Scan(&ratifiedAt2); err != nil {
		t.Fatalf("re-read ratified row: %v", err)
	}
	if len(flipped) != 0 || ratifiedAt1 != ratifiedAt2 {
		t.Fatalf("expected stable ratification, got flipped=%v ratified_at %q -> %q", flipped, ratifiedAt1, ratifiedAt2)
	}

	// live -> served, no longer pending, protocol-scoped.
	if ids, err := store.LoadLiveDiscoveredContracts(ctx, "blend"); err != nil || len(ids) != 1 || ids[0] != poolID {
		t.Fatalf("expected live [%s], got %v err=%v", poolID, ids, err)
	}
	if ids, err := store.LoadPendingDiscoveredContracts(ctx, "blend"); err != nil || len(ids) != 0 {
		t.Fatalf("expected no pending after ratification, got %v err=%v", ids, err)
	}
	if ids, err := store.LoadLiveDiscoveredContracts(ctx, "otherproto"); err != nil || len(ids) != 0 {
		t.Fatalf("expected protocol scoping, got %v err=%v", ids, err)
	}

	// operator demotion (the incident mitigation shape): live=false, audit kept.
	// It is neither pending nor live, and auto-ratify NEVER puts it back.
	if _, err := pool.Exec(ctx, `UPDATE discovered_contracts SET live=false WHERE contract_id=$1`, poolID); err != nil {
		t.Fatalf("demote: %v", err)
	}
	if ids, err := store.LoadPendingDiscoveredContracts(ctx, "blend"); err != nil || len(ids) != 0 {
		t.Fatalf("demoted row must not be pending, got %v err=%v", ids, err)
	}
	flipped, err = store.RatifyDiscoveredContracts(ctx, "blend", []string{poolID})
	if err != nil {
		t.Fatalf("ratify demoted: %v", err)
	}
	if len(flipped) != 0 {
		t.Fatalf("auto-ratify must never re-flip an operator-demoted row, flipped %v", flipped)
	}
	if err := pool.QueryRow(ctx, `SELECT live FROM discovered_contracts WHERE contract_id=$1`, poolID).Scan(&live); err != nil {
		t.Fatalf("read demoted row: %v", err)
	}
	if live {
		t.Fatal("demoted row went live again")
	}
}

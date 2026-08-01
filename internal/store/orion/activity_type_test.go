package orion

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

// exactEventNames are the 17 contract event names added to the activity_type
// enum in migration 017 (#75) — the ones the old substring classifier never
// matched, so their activities were silently dropped (#65). fill_auction is the
// on-chain shape of a liquidation.
var exactEventNames = []string{
	"supply", "supply_collateral", "withdraw_collateral", "claim",
	"new_auction", "fill_auction", "delete_auction",
	"set_status", "set_reserve", "queue_set_reserve", "cancel_set_reserve",
	"update_pool", "set_admin", "gulp", "gulp_emissions",
	"reserve_emission_update", "defaulted_debt",
}

// TestPersistLedgerStoresExactContractEventNames is the #65/#75 acceptance gate
// at the store layer: an activity carrying one of the new exact event names
// round-trips through PersistLedger into blend_activities under its own type,
// proving the widened Postgres enum (migration 017), the normalizeActivityType
// allow-list, and the lifecycle_synthetic_identity CHECK constraint all agree.
// Before this change a fill_auction activity was quarantined upstream and never
// reached the feed — hiding every liquidation.
func TestPersistLedgerStoresExactContractEventNames(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(62986500)
	closeTime := time.Unix(1_700_000_000, 0).UTC()

	activities := make([]bindings.Activity, 0, len(exactEventNames))
	for i, name := range exactEventNames {
		activities = append(activities, bindings.Activity{
			Protocol:     "blend",
			Address:      "GWALLETLIQUIDATED",
			ContractID:   "CPOOL",
			ActivityType: contracts.ActivityType(name),
			AssetID:      "CASSET",
			AmountRaw:    "1000",
			TxHash:       "tx_" + name,
			EventIndex:   i,
			LedgerSeq:    ledger,
			Timestamp:    closeTime,
		})
	}

	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output:    &bindings.TransformOutput{Activities: activities},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	for _, name := range exactEventNames {
		var stored string
		err := pool.QueryRow(ctx, `
			SELECT activity_type::text FROM blend_activities WHERE tx_hash = $1
		`, "tx_"+name).Scan(&stored)
		if err != nil {
			t.Fatalf("query blend_activities for %q: %v", name, err)
		}
		if stored != name {
			t.Fatalf("activity %q stored under type %q, want exact name %q", name, stored, name)
		}
	}

	// The whole point of #65: the liquidation (fill_auction) is now visible in
	// the feed with its own type, not coerced to contract_status_change.
	var liquidations int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_activities WHERE activity_type = 'fill_auction'
	`).Scan(&liquidations); err != nil {
		t.Fatalf("count fill_auction: %v", err)
	}
	if liquidations != 1 {
		t.Fatalf("expected 1 fill_auction (liquidation) row, got %d", liquidations)
	}
}

// TestNormalizeActivityTypePassesExactEventNames pins the Go-side allow-list:
// every exact event name (plus the legacy 14) passes through unchanged, and a
// genuinely unrecognized name still falls back to contract_status_change.
func TestNormalizeActivityTypePassesExactEventNames(t *testing.T) {
	passthrough := append([]string{
		"deposit", "withdraw", "borrow", "repay", "liquidation", "claim_rewards",
		"flash_loan", "bad_debt", "swap", "add_liquidity", "remove_liquidity",
		"mint", "burn", "contract_status_change",
	}, exactEventNames...)

	for _, name := range passthrough {
		if got := normalizeActivityType(name); got != name {
			t.Errorf("normalizeActivityType(%q) = %q, want passthrough %q", name, got, name)
		}
	}

	for _, unknown := range []string{"totally_made_up_event", "", "auction"} {
		if got := normalizeActivityType(unknown); got != "contract_status_change" {
			t.Errorf("normalizeActivityType(%q) = %q, want contract_status_change fallback", unknown, got)
		}
	}
}

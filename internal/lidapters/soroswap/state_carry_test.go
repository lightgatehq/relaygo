package soroswap

// Carried-mirror fold equivalence and cost (#67): the carried path must be
// byte-identical (JSON) to the paranoid reseed path over a real mainnet
// fixture window, and a quiet carried fold must cost O(1) regardless of how
// many LP positions have accumulated.

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/strkey"
)

// TestCarriedFoldMatchesParanoidOverFixtureWindow folds the same real-fixture
// ledger window twice: once carried (prior IS the adapter's own last output)
// and once paranoid (prior re-cloned every ledger, breaking pointer identity
// so the mirror reseeds — the reference path). Every ledger's output and
// dirty set must match exactly, quiet ledgers included.
func TestCarriedFoldMatchesParanoidOverFixtureWindow(t *testing.T) {
	removal := func(base, contractID string) bindings.ContractDataChange {
		c := fixtureChange(t, contractID, base, "persistent", "Removed")
		c.ValueXDR = nil
		c.Live = false
		return c
	}
	window := [][]bindings.ContractDataChange{
		{
			fixtureChange(t, factoryID, "pubnet-L062344317-soroswap-factory-pairindex-fact-n0", "persistent", "Updated"),
			fixtureChange(t, cdlmPair, "pubnet-L063750862-soroswap-pair-instance-cdlm-layoutu32", "instance", "Updated"),
		},
		nil, // quiet
		{
			fixtureChange(t, cdlmPair, "pubnet-L063415332-soroswap-pair-balance-cdlm-gb77", "persistent", "Updated"),
			fixtureChange(t, cccdPair, "pubnet-L063750872-soroswap-pair-instance-cccd-layoutu32", "instance", "Updated"),
		},
		{
			fixtureChange(t, cccdPair, "pubnet-L055467506-soroswap-pair-balance-cccd-cccd-minlock", "persistent", "Updated"),
		},
		{
			removal("pubnet-L063415332-soroswap-pair-balance-cdlm-gb77", cdlmPair),
		},
		nil, // quiet
	}

	carried := mainnetAdapter(t)
	paranoid := mainnetAdapter(t)
	var carriedPrior, paranoidPrior *bindings.LedgerState
	for i, changes := range window {
		seq := int64(63750000 + i)
		carriedNext, err := carried.DecodeState(carriedPrior, changes, seq)
		if err != nil {
			t.Fatalf("ledger %d carried: %v", seq, err)
		}
		carriedDirty := append([]bindings.DirtyPosition(nil), carried.LastDirtyPositions()...)
		paranoidNext, err := paranoid.DecodeState(cloneState(paranoidPrior), changes, seq)
		if err != nil {
			t.Fatalf("ledger %d paranoid: %v", seq, err)
		}
		cj, _ := json.Marshal(carriedNext)
		pj, _ := json.Marshal(paranoidNext)
		if string(cj) != string(pj) {
			t.Fatalf("ledger %d state diverges:\ncarried:  %s\nparanoid: %s", seq, cj, pj)
		}
		if !reflect.DeepEqual(carriedDirty, paranoid.LastDirtyPositions()) {
			t.Fatalf("ledger %d dirty sets diverge:\ncarried:  %+v\nparanoid: %+v", seq, carriedDirty, paranoid.LastDirtyPositions())
		}
		if changes == nil && i > 0 && carriedNext != carriedPrior {
			t.Fatalf("ledger %d: quiet carried fold materialized a new state", seq)
		}
		carriedPrior, paranoidPrior = carriedNext, paranoidNext
	}
}

// TestQuietFoldCostFlatUnderAccumulation pins the carried fold's quiet-ledger
// cost: 10x accumulated positions may cost at most 2x the small-state
// allocations (it should be ~1x). The paranoid reseed path is measured
// alongside to prove the measurement can see O(n) growth.
func TestQuietFoldCostFlatUnderAccumulation(t *testing.T) {
	build := func(n int) *bindings.LedgerState {
		s := &bindings.LedgerState{AMMPools: []bindings.AMMPoolState{{
			Protocol: "soroswap", ContractID: cdlmPair, PoolType: "constant_product",
		}}}
		for i := 0; i < n; i++ {
			var raw [32]byte
			raw[0], raw[1], raw[2] = byte(i>>16), byte(i>>8), byte(i)
			s.AMMPositions = append(s.AMMPositions, bindings.AMMPositionState{
				Address:        strkey.MustEncode(strkey.VersionByteAccountID, raw[:]),
				PoolContractID: cdlmPair,
				SharesRaw:      "500",
				HadShares:      true,
			})
		}
		return s
	}
	carriedCost := func(n int) float64 {
		a := mainnetAdapter(t)
		state, err := a.DecodeState(build(n), nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		return testing.AllocsPerRun(20, func() {
			next, err := a.DecodeState(state, nil, 2)
			if err != nil {
				t.Fatal(err)
			}
			state = next
		})
	}
	paranoidCost := func(n int) float64 {
		a := mainnetAdapter(t)
		state := build(n)
		return testing.AllocsPerRun(5, func() {
			if _, err := a.DecodeState(cloneState(state), nil, 2); err != nil {
				t.Fatal(err)
			}
		})
	}

	carriedSmall, carriedLarge := carriedCost(2000), carriedCost(20000)
	paranoidSmall, paranoidLarge := paranoidCost(2000), paranoidCost(20000)
	t.Logf("quiet fold allocs: carried %.0f -> %.0f (10x positions), paranoid %.0f -> %.0f",
		carriedSmall, carriedLarge, paranoidSmall, paranoidLarge)
	if carriedLarge > carriedSmall*2+8 {
		t.Fatalf("carried quiet fold grew with state: %.0f -> %.0f allocs (threshold 2x)", carriedSmall, carriedLarge)
	}
	if paranoidLarge < paranoidSmall*4 {
		t.Fatalf("paranoid path no longer scales with state (%.0f -> %.0f); measurement assumptions stale", paranoidSmall, paranoidLarge)
	}
}

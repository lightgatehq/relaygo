package aquarius

// Carried-mirror fold equivalence and cost (#67): the carried path must be
// byte-identical (JSON) to the paranoid reseed path over a real mainnet
// fixture window, and a quiet carried fold must cost O(1) regardless of how
// many positions have accumulated.

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/strkey"
)

func carryTestAdapter(t *testing.T) *Adapter {
	t.Helper()
	a, err := NewWithConfig(Config{
		PoolWasmHashes: mainnetWasmMap(),
		PoolSeeds: []PoolSeed{{
			ContractID: cpPoolID,
			PoolType:   "constant_product",
			Positions:  []PoolSeedPosition{{Address: cpLP, SharesRaw: "12345"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	a.RegisterContracts(cpPoolID, concPoolID, cpShareID)
	return a
}

// TestCarriedFoldMatchesParanoidOverFixtureWindow folds the same real-fixture
// ledger window twice: once carried (prior IS the adapter's own last output)
// and once paranoid (prior re-cloned every ledger, breaking pointer identity
// so the mirror reseeds — the reference path). Every ledger's output and
// dirty set must match exactly, quiet ledgers included.
func TestCarriedFoldMatchesParanoidOverFixtureWindow(t *testing.T) {
	removal := func(base, contractID string) bindings.ContractDataChange {
		c := fixtureChange(t, contractID, base)
		c.ValueXDR = nil
		c.Live = false
		c.ChangeType = "LedgerEntryChangeTypeLedgerEntryRemoved"
		return c
	}
	window := [][]bindings.ContractDataChange{
		{
			fixtureChange(t, cpPoolID, "pubnet-L063750870-aquarius-pool-instance-ccy2-layoutcp"),
			fixtureChange(t, concPoolID, "pubnet-L063751196-aquarius-pool-instance-cbbm-layoutconc"),
		},
		nil, // quiet
		{
			fixtureChange(t, cpShareID, "pubnet-L057586946-aquarius-sharetoken-balance-cboh-gc7i"),
			fixtureChange(t, concPoolID, "pubnet-L063066122-aquarius-pool-position-cbbm-gaoa-inrange"),
		},
		{
			fixtureChange(t, cpPoolID, "pubnet-L058422172-aquarius-pool-workingbalance-ccy2-gc7i"),
			fixtureChange(t, cpPoolID, "pubnet-L058422172-aquarius-pool-userrewarddata-ccy2-gc7i"),
		},
		{
			removal("pubnet-L063066122-aquarius-pool-position-cbbm-gaoa-inrange", concPoolID),
		},
		nil, // quiet
	}

	carried := carryTestAdapter(t)
	paranoid := carryTestAdapter(t)
	var carriedPrior, paranoidPrior *bindings.LedgerState
	for i, changes := range window {
		seq := int64(63750000 + i)
		carriedNext, err := carried.DecodeState(carriedPrior, changes, seq)
		if err != nil {
			t.Fatalf("ledger %d carried: %v", seq, err)
		}
		carriedDirty := append([]bindings.DirtyAMMPosition(nil), carried.LastDirtyAMMPositions()...)
		// cloneState returns a fresh pointer, so the reference adapter can
		// never trust its mirror: every ledger reseeds — the paranoid path.
		paranoidNext, err := paranoid.DecodeState(cloneState(paranoidPrior), changes, seq)
		if err != nil {
			t.Fatalf("ledger %d paranoid: %v", seq, err)
		}
		cj, _ := json.Marshal(carriedNext)
		pj, _ := json.Marshal(paranoidNext)
		if string(cj) != string(pj) {
			t.Fatalf("ledger %d state diverges:\ncarried:  %s\nparanoid: %s", seq, cj, pj)
		}
		if !reflect.DeepEqual(carriedDirty, paranoid.LastDirtyAMMPositions()) {
			t.Fatalf("ledger %d dirty sets diverge:\ncarried:  %+v\nparanoid: %+v", seq, carriedDirty, paranoid.LastDirtyAMMPositions())
		}
		if changes == nil && i > 0 && carriedNext != carriedPrior {
			t.Fatalf("ledger %d: quiet carried fold materialized a new state", seq)
		}
		carriedPrior, paranoidPrior = carriedNext, paranoidNext
	}
}

// TestQuietFoldCostFlatUnderAccumulation pins the carried fold's quiet-ledger
// cost: 10x accumulated positions may cost at most 2x the small-state
// allocations (it should be ~1x — the quiet path returns the last output).
// The paranoid reseed path is measured alongside to prove the measurement
// can see O(n) growth.
func TestQuietFoldCostFlatUnderAccumulation(t *testing.T) {
	build := func(n int) *bindings.LedgerState {
		s := &bindings.LedgerState{AMMPools: []bindings.AMMPoolState{{
			Protocol: "aquarius", ContractID: cpPoolID, PoolType: "constant_product",
		}}}
		for i := 0; i < n; i++ {
			var raw [32]byte
			raw[0], raw[1], raw[2] = byte(i>>16), byte(i>>8), byte(i)
			s.AMMPositions = append(s.AMMPositions, bindings.AMMPositionState{
				Address:        strkey.MustEncode(strkey.VersionByteAccountID, raw[:]),
				PoolContractID: cpPoolID,
				SharesRaw:      "500",
				HadShares:      true,
			})
		}
		return s
	}
	carriedCost := func(n int) float64 {
		a, err := NewWithConfig(Config{})
		if err != nil {
			t.Fatal(err)
		}
		a.RegisterContracts(cpPoolID)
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
		a, err := NewWithConfig(Config{})
		if err != nil {
			t.Fatal(err)
		}
		a.RegisterContracts(cpPoolID)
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

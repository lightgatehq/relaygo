package fxdao

// Carried-mirror fold equivalence and cost (#67): the carried path must be
// byte-identical (JSON) to the paranoid reseed path over a real mainnet
// fixture window, and a quiet carried fold must cost O(1) regardless of how
// many vaults have accumulated.

import (
	"encoding/json"
	"fmt"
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
	window := [][]bindings.ContractDataChange{
		goldenLedgerChanges(t),
		nil, // quiet
		{
			change(t, "pubnet-L062448349-fxdao-vault-gdvz-usd-key.xdr", "pubnet-L062473181-fxdao-vault-gdvz-usd-val.xdr", "persistent", "Updated"),
		},
		{
			change(t, "pubnet-L062448349-fxdao-vault-gbwt-usd-key.xdr", "", "persistent", "Removed"),
		},
		{
			change(t, "pubnet-L062448349-fxdao-vaults-instance-ccun-key.xdr", "pubnet-L062645363-fxdao-vaults-instance-ccun-final-val.xdr", "instance", "Updated"),
		},
		nil, // quiet
	}

	carried := testAdapter(t)
	paranoid := testAdapter(t)
	var carriedPrior, paranoidPrior *bindings.LedgerState
	for i, changes := range window {
		seq := int64(62448300 + i)
		carriedNext, err := carried.DecodeState(carriedPrior, changes, seq)
		if err != nil {
			t.Fatalf("ledger %d carried: %v", seq, err)
		}
		carriedDirty := append([]DirtyVault(nil), carried.LastDirtyVaults()...)
		paranoidNext, err := paranoid.DecodeState(cloneState(paranoidPrior), changes, seq)
		if err != nil {
			t.Fatalf("ledger %d paranoid: %v", seq, err)
		}
		cj, _ := json.Marshal(carriedNext)
		pj, _ := json.Marshal(paranoidNext)
		if string(cj) != string(pj) {
			t.Fatalf("ledger %d state diverges:\ncarried:  %s\nparanoid: %s", seq, cj, pj)
		}
		if !reflect.DeepEqual(carriedDirty, paranoid.LastDirtyVaults()) {
			t.Fatalf("ledger %d dirty sets diverge:\ncarried:  %+v\nparanoid: %+v", seq, carriedDirty, paranoid.LastDirtyVaults())
		}
		if changes == nil && i > 0 && carriedNext != carriedPrior {
			t.Fatalf("ledger %d: quiet carried fold materialized a new state", seq)
		}
		carriedPrior, paranoidPrior = carriedNext, paranoidNext
	}
}

// TestQuietFoldCostFlatUnderAccumulation pins the carried fold's quiet-ledger
// cost: 10x accumulated vaults may cost at most 2x the small-state
// allocations (it should be ~1x). The paranoid reseed path is measured
// alongside to prove the measurement can see O(n) growth.
func TestQuietFoldCostFlatUnderAccumulation(t *testing.T) {
	build := func(n int) *bindings.LedgerState {
		s := &bindings.LedgerState{}
		for i := 0; i < n; i++ {
			var raw [32]byte
			raw[0], raw[1], raw[2] = byte(i>>16), byte(i>>8), byte(i)
			s.Vaults = append(s.Vaults, bindings.VaultState{
				Protocol:      "fxdao",
				ContractID:    vaultsContract,
				Account:       strkey.MustEncode(strkey.VersionByteAccountID, raw[:]),
				Denomination:  "USD",
				IndexRaw:      fmt.Sprint(1000 + i),
				CollateralRaw: "5000",
				DebtRaw:       "100",
				HadVault:      true,
			})
		}
		return s
	}
	carriedCost := func(n int) float64 {
		a := testAdapter(t)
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
		a := testAdapter(t)
		state := build(n)
		return testing.AllocsPerRun(5, func() {
			if _, err := a.DecodeState(cloneState(state), nil, 2); err != nil {
				t.Fatal(err)
			}
		})
	}

	carriedSmall, carriedLarge := carriedCost(2000), carriedCost(20000)
	paranoidSmall, paranoidLarge := paranoidCost(2000), paranoidCost(20000)
	t.Logf("quiet fold allocs: carried %.0f -> %.0f (10x vaults), paranoid %.0f -> %.0f",
		carriedSmall, carriedLarge, paranoidSmall, paranoidLarge)
	if carriedLarge > carriedSmall*2+8 {
		t.Fatalf("carried quiet fold grew with state: %.0f -> %.0f allocs (threshold 2x)", carriedSmall, carriedLarge)
	}
	if paranoidLarge < paranoidSmall*4 {
		t.Fatalf("paranoid path no longer scales with state (%.0f -> %.0f); measurement assumptions stale", paranoidSmall, paranoidLarge)
	}
}

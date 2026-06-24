package blendstate

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestFilterRelevantChangesKeepsBlendKeysAndDropsUnrelated(t *testing.T) {
	t.Parallel()

	poolID := testContractAddressString(t, 1)
	otherID := testContractAddressString(t, 9)
	assetID := testContractAddressString(t, 2)

	discovered := map[string]DiscoveredContract{
		poolID: {ContractID: poolID, Kind: discoveredKindPool},
	}
	changes := []ContractDataChange{
		testContractDataChange(t, poolID, variantVal(t, "ResData", addressVal(t, 2)), mapVal(t, map[string]xdr.ScVal{
			"d_rate": i128Val(1),
			"b_rate": i128Val(1),
		})),
		testContractDataChange(t, otherID, symbolVal(t, "NotBlend"), i128Val(123)),
	}

	got := FilterRelevantChanges(changes, discovered, config.BlendStateSyncDiscoveryConfig{})
	if len(got) != 1 {
		t.Fatalf("expected one relevant change, got %d", len(got))
	}
	if got[0].ContractID != poolID {
		t.Fatalf("expected pool change to be kept, got %s", got[0].ContractID)
	}
	if !isTypedBlendContractData(got[0]) {
		t.Fatalf("expected kept change to be typed Blend data for asset %s", assetID)
	}
}

func TestTypedMirrorMatchesDenseMirrorForRepresentativeState(t *testing.T) {
	t.Parallel()

	poolID := testContractAddressString(t, 1)
	backstopID := testContractAddressString(t, 4)

	changes := []ContractDataChange{
		testContractDataChange(t, poolID, symbolVal(t, "Config"), mapVal(t, map[string]xdr.ScVal{
			"oracle":     addressVal(t, 3),
			"bstop_rate": u32Val(1_000_000),
			"status":     u32Val(1),
		})),
		testContractDataChange(t, poolID, symbolVal(t, "Backstop"), addressVal(t, 4)),
		testContractDataChange(t, poolID, symbolVal(t, "ResList"), vecVal(addressVal(t, 2))),
		testContractDataChange(t, poolID, variantVal(t, "ResConfig", addressVal(t, 2)), mapVal(t, map[string]xdr.ScVal{
			"index":    u32Val(1),
			"decimals": u32Val(7),
			"c_factor": u32Val(8_000_000),
			"l_factor": u32Val(9_000_000),
		})),
		testContractDataChange(t, poolID, variantVal(t, "ResData", addressVal(t, 2)), mapVal(t, map[string]xdr.ScVal{
			"d_rate":   i128Val(1_000_000),
			"b_rate":   i128Val(1_000_000),
			"b_supply": i128Val(100),
			"d_supply": i128Val(20),
		})),
		testContractDataChange(t, poolID, variantVal(t, "Positions", addressVal(t, 5)), mapVal(t, map[string]xdr.ScVal{
			"supply":      intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(700)}),
			"collateral":  intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(300)}),
			"liabilities": intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(250)}),
		})),
		testContractDataChange(t, backstopID, variantVal(t, "PoolBalance", addressVal(t, 1)), mapVal(t, map[string]xdr.ScVal{
			"shares": i128Val(2000),
			"tokens": i128Val(5000),
		})),
		testContractDataChange(t, backstopID, variantVal(t, "UserBalance", mapVal(t, map[string]xdr.ScVal{
			"pool": addressVal(t, 1),
			"user": addressVal(t, 5),
		})), mapVal(t, map[string]xdr.ScVal{
			"shares": i128Val(400),
		})),
	}

	dense := LoadMirror(changes).BuildLedgerState()
	typed := NewTypedMirror()
	typed.Apply(changes, 123)
	got := typed.BuildLedgerState()

	if len(got.Pools) != len(dense.Pools) || len(got.Users) != len(dense.Users) || len(got.Backstops) != len(dense.Backstops) {
		t.Fatalf("typed state counts do not match dense: got pools=%d users=%d backstops=%d dense pools=%d users=%d backstops=%d",
			len(got.Pools), len(got.Users), len(got.Backstops), len(dense.Pools), len(dense.Users), len(dense.Backstops))
	}
}

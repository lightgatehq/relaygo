package blendstate

import (
	"encoding/hex"
	"testing"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestDiscoverContractsFromMirrorAndChanges(t *testing.T) {
	t.Parallel()

	poolID := testContractAddressString(t, 1)
	assetID := testContractAddressString(t, 2)
	oracleID := testContractAddressString(t, 3)
	backstopID := testContractAddressString(t, 4)
	factoryID := testContractAddressString(t, 6)
	emitterID := testContractAddressString(t, 7)

	var wasm xdr.Hash
	wasm[0] = 9
	wasmHex := hex.EncodeToString(wasm[:])

	cfg := config.BlendStateSyncDiscoveryConfig{
		FactoryContracts:  []string{factoryID},
		BackstopContracts: []string{backstopID},
		EmitterContracts:  []string{emitterID},
		V2WasmHashes:      []string{wasmHex},
	}
	changes := []ContractDataChange{
		testContractDataChange(t, poolID, symbolVal(t, "Config"), mapVal(t, map[string]xdr.ScVal{
			"oracle":     addressVal(t, 3),
			"bstop_rate": u32Val(1_000_000),
			"status":     u32Val(1),
		})),
		testContractDataChange(t, poolID, symbolVal(t, "Backstop"), addressVal(t, 4)),
		testContractDataChange(t, poolID, symbolVal(t, "ResList"), vecVal(addressVal(t, 2))),
		testContractDataChange(t, poolID, ledgerKeyContractInstanceVal(), contractInstanceVal(t, wasm)),
		testContractDataChange(t, poolID, variantVal(t, "ResConfig", addressVal(t, 2)), mapVal(t, map[string]xdr.ScVal{
			"index":    u32Val(1),
			"decimals": u32Val(7),
		})),
	}

	fromMirror := DiscoverContractsFromMirror(LoadMirror(changes), cfg, 123)
	foundMirror := toDiscoveredMap(fromMirror)
	if foundMirror[poolID].Kind != discoveredKindPool {
		t.Fatalf("expected discovered pool %s, got %+v", poolID, foundMirror[poolID])
	}
	if foundMirror[oracleID].Kind != discoveredKindOracle {
		t.Fatalf("expected discovered oracle %s, got %+v", oracleID, foundMirror[oracleID])
	}
	if foundMirror[backstopID].Kind != discoveredKindBackstop {
		t.Fatalf("expected discovered backstop %s, got %+v", backstopID, foundMirror[backstopID])
	}
	if foundMirror[factoryID].Kind != discoveredKindFactory {
		t.Fatalf("expected seed factory %s, got %+v", factoryID, foundMirror[factoryID])
	}
	if foundMirror[emitterID].Kind != discoveredKindEmitter {
		t.Fatalf("expected seed emitter %s, got %+v", emitterID, foundMirror[emitterID])
	}

	fromChanges := DiscoverContractsFromChanges(changes, cfg, 124)
	foundChanges := toDiscoveredMap(fromChanges)
	if foundChanges[poolID].Kind != discoveredKindPool {
		t.Fatalf("expected discovered pool from changes %s, got %+v", poolID, foundChanges[poolID])
	}
	if foundChanges[oracleID].Kind != discoveredKindOracle {
		t.Fatalf("expected discovered oracle from changes %s, got %+v", oracleID, foundChanges[oracleID])
	}
	if foundChanges[backstopID].Kind != discoveredKindBackstop {
		t.Fatalf("expected discovered backstop from changes %s, got %+v", backstopID, foundChanges[backstopID])
	}
	_ = assetID
}

func TestEnrichLedgerStatePoolWasmHashesUsesSingleConfiguredV2Hash(t *testing.T) {
	t.Parallel()

	state := contractsv1.LedgerState{
		Pools: []contractsv1.PoolState{{
			ContractID: "CPOOL",
			Reserves: []contractsv1.ReserveState{{
				AssetID:  "CASSET",
				BRateRaw: "1000000000000",
				DRateRaw: "1000000000000",
			}},
		}},
	}

	EnrichLedgerStatePoolWasmHashes(&state, []string{"known-v2"})
	if state.Pools[0].WasmHash != "known-v2" {
		t.Fatalf("expected configured wasm hash, got %q", state.Pools[0].WasmHash)
	}
}

func TestEnrichLedgerStatePoolWasmHashesDoesNotGuessMultipleHashes(t *testing.T) {
	t.Parallel()

	state := contractsv1.LedgerState{
		Pools: []contractsv1.PoolState{{
			ContractID: "CPOOL",
			Reserves: []contractsv1.ReserveState{{
				AssetID:  "CASSET",
				BRateRaw: "1000000000000",
				DRateRaw: "1000000000000",
			}},
		}},
	}

	EnrichLedgerStatePoolWasmHashes(&state, []string{"v2-a", "v2-b"})
	if state.Pools[0].WasmHash != "" {
		t.Fatalf("did not expect guessed wasm hash, got %q", state.Pools[0].WasmHash)
	}
}

func toDiscoveredMap(items []DiscoveredContract) map[string]DiscoveredContract {
	out := make(map[string]DiscoveredContract, len(items))
	for _, item := range items {
		out[item.ContractID] = item
	}
	return out
}

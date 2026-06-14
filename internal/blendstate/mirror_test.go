package blendstate

import (
	"encoding/hex"
	"sort"
	"testing"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestMirrorBuildsLedgerStateFromBlendContractData(t *testing.T) {
	t.Parallel()

	poolID := testContractAddressString(t, 1)
	assetID := testContractAddressString(t, 2)
	oracleID := testContractAddressString(t, 3)
	backstopID := testContractAddressString(t, 4)
	userID := testContractAddressString(t, 5)

	var wasm xdr.Hash
	wasm[0] = 9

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
			"index":      u32Val(1),
			"decimals":   u32Val(7),
			"c_factor":   u32Val(8_000_000),
			"l_factor":   u32Val(9_000_000),
			"util":       u32Val(8_500_000),
			"max_util":   u32Val(9_500_000),
			"r_base":     u32Val(100_000),
			"r_one":      u32Val(200_000),
			"r_two":      u32Val(300_000),
			"r_three":    u32Val(400_000),
			"supply_cap": i128Val(1_000_000_000),
			"enabled":    boolVal(true),
		})),
		testContractDataChange(t, poolID, variantVal(t, "ResData", addressVal(t, 2)), mapVal(t, map[string]xdr.ScVal{
			"d_rate":   i128Val(1_000_000_000_000),
			"b_rate":   i128Val(1_000_000_000_000),
			"ir_mod":   i128Val(10_000_000),
			"b_supply": i128Val(1000),
			"d_supply": i128Val(250),
		})),
		testContractDataChange(t, poolID, variantVal(t, "Positions", addressVal(t, 5)), mapVal(t, map[string]xdr.ScVal{
			"supply":      intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(700)}),
			"collateral":  intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(300)}),
			"liabilities": intMapVal(t, map[uint32]xdr.ScVal{1: i128Val(250)}),
		})),
		testContractDataChange(t, backstopID, variantVal(t, "PoolBalance", addressVal(t, 1)), mapVal(t, map[string]xdr.ScVal{
			"shares": i128Val(2000),
			"tokens": i128Val(5000),
			"q4w":    i128Val(100),
		})),
		testContractDataChange(t, backstopID, variantVal(t, "UserBalance", mapVal(t, map[string]xdr.ScVal{
			"pool": addressVal(t, 1),
			"user": addressVal(t, 5),
		})), mapVal(t, map[string]xdr.ScVal{
			"shares": i128Val(400),
			"q4w": vecVal(mapVal(t, map[string]xdr.ScVal{
				"amount": i128Val(50),
				"exp":    u64Val(1_700_000_000),
			})),
		})),
	}

	state := LoadMirror(changes).BuildLedgerState()
	if len(state.Pools) != 1 {
		t.Fatalf("expected one pool, got %d", len(state.Pools))
	}
	pool := state.Pools[0]
	if pool.ContractID != poolID || pool.OracleContract != oracleID || pool.BackstopContract != backstopID {
		t.Fatalf("unexpected pool contracts: %+v", pool)
	}
	if pool.PoolStatus != "active" || pool.BackstopTakeRate != "1000000" {
		t.Fatalf("unexpected pool config: %+v", pool)
	}
	if pool.WasmHash != hex.EncodeToString(wasm[:]) {
		t.Fatalf("expected wasm hash %s, got %s", hex.EncodeToString(wasm[:]), pool.WasmHash)
	}
	if len(pool.Reserves) != 1 {
		t.Fatalf("expected one reserve, got %d", len(pool.Reserves))
	}
	reserve := pool.Reserves[0]
	if reserve.AssetID != assetID || reserve.ReserveIndex != 1 || reserve.AssetDecimals != 7 {
		t.Fatalf("unexpected reserve identity: %+v", reserve)
	}
	if reserve.BRateRaw != "1000000000000" || reserve.DSupplyRaw != "250" || reserve.CFactorRaw != "8000000" {
		t.Fatalf("unexpected reserve values: %+v", reserve)
	}

	wantPositions := map[contractsv1.PositionType]string{
		contractsv1.PositionTypeSupply:     "700",
		contractsv1.PositionTypeCollateral: "300",
		contractsv1.PositionTypeLiability:  "250",
	}
	if len(state.Users) != len(wantPositions) {
		t.Fatalf("expected %d user positions, got %d", len(wantPositions), len(state.Users))
	}
	for _, position := range state.Users {
		if position.Address != userID || position.PoolContractID != poolID || position.AssetID != assetID {
			t.Fatalf("unexpected user position identity: %+v", position)
		}
		want, ok := wantPositions[position.PositionType]
		if !ok {
			t.Fatalf("unexpected position type %s", position.PositionType)
		}
		got := position.BTokensRaw
		if position.PositionType == contractsv1.PositionTypeLiability {
			got = position.DTokensRaw
		}
		if got != want {
			t.Fatalf("expected %s amount %s, got %s", position.PositionType, want, got)
		}
	}

	if len(state.Backstops) != 1 {
		t.Fatalf("expected one backstop position, got %d", len(state.Backstops))
	}
	backstop := state.Backstops[0]
	if backstop.Address != userID || backstop.PoolContractID != poolID {
		t.Fatalf("unexpected backstop identity: %+v", backstop)
	}
	if backstop.UserSharesRaw != "400" || backstop.PoolSharesRaw != "2000" || backstop.PoolTokensRaw != "5000" {
		t.Fatalf("unexpected backstop values: %+v", backstop)
	}
	if len(backstop.Q4W) != 1 || backstop.Q4W[0].SharesRaw != "50" || !backstop.Q4W[0].UnlockAt.Equal(time.Unix(1_700_000_000, 0).UTC()) {
		t.Fatalf("unexpected q4w entries: %+v", backstop.Q4W)
	}
}

func testContractDataChange(t *testing.T, contractID string, key, value xdr.ScVal) ContractDataChange {
	t.Helper()
	keyXDR, err := xdr.MarshalBase64(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	valueXDR, err := xdr.MarshalBase64(value)
	if err != nil {
		t.Fatalf("marshal value: %v", err)
	}
	return ContractDataChange{
		ContractID: contractID,
		KeyHash:    keyXDR,
		KeyXDR:     keyXDR,
		Durability: "ContractDataDurabilityPersistent",
		ValueXDR:   &valueXDR,
		Live:       true,
	}
}

func testContractAddressString(t *testing.T, seed byte) string {
	t.Helper()
	value := addressVal(t, seed)
	address, ok := scAddress(value)
	if !ok {
		t.Fatalf("decode address")
	}
	return address
}

func addressVal(t *testing.T, seed byte) xdr.ScVal {
	t.Helper()
	var hash xdr.Hash
	hash[0] = seed
	contractID := xdr.ContractId(hash)
	address, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, contractID)
	if err != nil {
		t.Fatalf("contract address: %v", err)
	}
	return xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &address}
}

func symbolVal(t *testing.T, raw string) xdr.ScVal {
	t.Helper()
	sym := xdr.ScSymbol(raw)
	value, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, sym)
	if err != nil {
		t.Fatalf("symbol: %v", err)
	}
	return value
}

func u32Val(value uint32) xdr.ScVal {
	raw := xdr.Uint32(value)
	return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &raw}
}

func u64Val(value uint64) xdr.ScVal {
	raw := xdr.Uint64(value)
	return xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &raw}
}

func i128Val(value int64) xdr.ScVal {
	raw := xdr.Int128Parts{Hi: 0, Lo: xdr.Uint64(value)}
	return xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &raw}
}

func boolVal(value bool) xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &value}
}

func vecVal(items ...xdr.ScVal) xdr.ScVal {
	vec := xdr.ScVec(items)
	ptr := &vec
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &ptr}
}

func variantVal(t *testing.T, name string, args ...xdr.ScVal) xdr.ScVal {
	t.Helper()
	items := append([]xdr.ScVal{symbolVal(t, name)}, args...)
	return vecVal(items...)
}

func mapVal(t *testing.T, fields map[string]xdr.ScVal) xdr.ScVal {
	t.Helper()
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	entries := make([]xdr.ScMapEntry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, xdr.ScMapEntry{Key: symbolVal(t, key), Val: fields[key]})
	}
	raw := xdr.ScMap(entries)
	ptr := &raw
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &ptr}
}

func intMapVal(t *testing.T, fields map[uint32]xdr.ScVal) xdr.ScVal {
	t.Helper()
	keys := make([]int, 0, len(fields))
	for key := range fields {
		keys = append(keys, int(key))
	}
	sort.Ints(keys)
	entries := make([]xdr.ScMapEntry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, xdr.ScMapEntry{Key: u32Val(uint32(key)), Val: fields[uint32(key)]})
	}
	raw := xdr.ScMap(entries)
	ptr := &raw
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &ptr}
}

func ledgerKeyContractInstanceVal() xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance}
}

func contractInstanceVal(t *testing.T, wasm xdr.Hash) xdr.ScVal {
	t.Helper()
	executable, err := xdr.NewContractExecutable(xdr.ContractExecutableTypeContractExecutableWasm, wasm)
	if err != nil {
		t.Fatalf("contract executable: %v", err)
	}
	instance := xdr.ScContractInstance{Executable: executable}
	return xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &instance}
}

package blendstate

import (
	"context"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

type stubLedgerEntriesClient struct {
	requests  []protocol.GetLedgerEntriesRequest
	responses []protocol.GetLedgerEntriesResponse
}

func (s *stubLedgerEntriesClient) GetLedgerEntries(_ context.Context, request protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	s.requests = append(s.requests, request)
	if len(s.responses) == 0 {
		return protocol.GetLedgerEntriesResponse{}, nil
	}
	resp := s.responses[0]
	s.responses = s.responses[1:]
	return resp, nil
}

func (s *stubLedgerEntriesClient) Close() error { return nil }

func TestBootstrapStaticContractDataFetchesResConfigFromResList(t *testing.T) {
	t.Parallel()

	poolID := testContractAddressString(t, 1)
	assetID := testContractAddressString(t, 2)
	backstopID := testContractAddressString(t, 3)

	var wasm xdr.Hash
	wasm[0] = 9

	client := &stubLedgerEntriesClient{
		responses: []protocol.GetLedgerEntriesResponse{
			{
				Entries: []protocol.LedgerEntryResult{
					ledgerEntryResult(t, poolID, symbolKey("Config"), mapVal(t, map[string]xdr.ScVal{
						"oracle":     addressVal(t, 4),
						"bstop_rate": u32Val(1_000_000),
						"status":     u32Val(1),
					}), 100),
					ledgerEntryResult(t, poolID, symbolKey("Backstop"), addressVal(t, 3), 100),
					ledgerEntryResult(t, poolID, symbolKey("ResList"), vecVal(addressVal(t, 2)), 100),
					ledgerEntryResult(t, poolID, ledgerKeyContractInstanceVal(), contractInstanceVal(t, wasm), 100),
				},
			},
			{
				Entries: []protocol.LedgerEntryResult{
					ledgerEntryResult(t, poolID, variantKey("ResConfig", addressKey(assetID)), mapVal(t, map[string]xdr.ScVal{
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
					}), 101),
				},
			},
		},
	}

	changes, err := bootstrapStaticContractDataWithClient(context.Background(), client, NewMirror(), map[string]DiscoveredContract{
		poolID: {
			ContractID:      poolID,
			Kind:            discoveredKindPool,
			FirstSeenLedger: 1,
			LastSeenLedger:  1,
		},
		backstopID: {
			ContractID:      backstopID,
			Kind:            discoveredKindBackstop,
			FirstSeenLedger: 1,
			LastSeenLedger:  1,
		},
	})
	if err != nil {
		t.Fatalf("bootstrap static contract data: %v", err)
	}

	if len(client.requests) != 2 {
		t.Fatalf("expected 2 rpc calls, got %d", len(client.requests))
	}
	if got := len(client.requests[0].Keys); got != 4 {
		t.Fatalf("expected 4 stage-one keys, got %d", got)
	}
	if got := len(client.requests[1].Keys); got != 1 {
		t.Fatalf("expected 1 stage-two key, got %d", got)
	}

	state := LoadMirror(changes).BuildLedgerState()
	if len(state.Pools) != 1 {
		t.Fatalf("expected one pool, got %d", len(state.Pools))
	}
	if len(state.Pools[0].Reserves) != 1 {
		t.Fatalf("expected one reserve, got %d", len(state.Pools[0].Reserves))
	}
	reserve := state.Pools[0].Reserves[0]
	if reserve.AssetID != assetID {
		t.Fatalf("expected reserve asset %s, got %s", assetID, reserve.AssetID)
	}
	if reserve.AssetDecimals != 7 || reserve.CFactorRaw != "8000000" || reserve.LFactorRaw != "9000000" {
		t.Fatalf("expected populated reserve config, got %+v", reserve)
	}
}

func ledgerEntryResult(t *testing.T, contractID string, key, value xdr.ScVal, lastModified uint32) protocol.LedgerEntryResult {
	t.Helper()
	dataXDR, err := xdr.MarshalBase64(contractDataEntryForTest(t, contractID, key, value))
	if err != nil {
		t.Fatalf("marshal ledger entry data: %v", err)
	}
	return protocol.LedgerEntryResult{
		DataXDR:            dataXDR,
		LastModifiedLedger: lastModified,
	}
}

func contractDataEntryForTest(t *testing.T, contractID string, key, value xdr.ScVal) xdr.LedgerEntryData {
	t.Helper()
	raw := strkeyMustDecodeContract(t, contractID)
	var hash xdr.Hash
	copy(hash[:], raw)
	contractHash := xdr.ContractId(hash)
	return xdr.LedgerEntryData{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.ContractDataEntry{
			Contract: xdr.ScAddress{
				Type:       xdr.ScAddressTypeScAddressTypeContract,
				ContractId: &contractHash,
			},
			Key:        key,
			Durability: xdr.ContractDataDurabilityPersistent,
			Val:        value,
		},
	}
}

func strkeyMustDecodeContract(t *testing.T, contractID string) []byte {
	t.Helper()
	raw, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		t.Fatalf("decode contract id %s: %v", contractID, err)
	}
	return raw
}

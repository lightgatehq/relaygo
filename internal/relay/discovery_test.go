package relay

import (
	"context"
	"errors"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

type fakeLedgerEntriesClient struct {
	requests  []protocol.GetLedgerEntriesRequest
	responses []protocol.GetLedgerEntriesResponse
	err       error
}

func (f *fakeLedgerEntriesClient) GetLedgerEntries(_ context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	f.requests = append(f.requests, req)
	if f.err != nil {
		return protocol.GetLedgerEntriesResponse{}, f.err
	}
	if len(f.responses) == 0 {
		return protocol.GetLedgerEntriesResponse{}, nil
	}
	resp := f.responses[0]
	f.responses = f.responses[1:]
	return resp, nil
}

func (f *fakeLedgerEntriesClient) Close() error { return nil }

func TestEnumeratePools(t *testing.T) {
	t.Parallel()

	factoryID := testContractAddress(t, 1)
	poolA := testContractAddress(t, 2)
	poolB := testContractAddress(t, 3)
	poolC := testContractAddress(t, 4)

	tests := []struct {
		name    string
		client  *fakeLedgerEntriesClient
		factory string
		want    []string
		wantErr bool
	}{
		{
			name: "is-pool registry map (address keys)",
			client: &fakeLedgerEntriesClient{responses: []protocol.GetLedgerEntriesResponse{
				instanceStorageResponse(t, factoryID, []xdr.ScMapEntry{
					{Key: contractAddressVal(t, poolA), Val: boolScVal(true)},
					{Key: contractAddressVal(t, poolB), Val: boolScVal(true)},
				}),
			}},
			factory: factoryID,
			want:    []string{poolA, poolB},
		},
		{
			name: "pools vec under symbol key",
			client: &fakeLedgerEntriesClient{responses: []protocol.GetLedgerEntriesResponse{
				instanceStorageResponse(t, factoryID, []xdr.ScMapEntry{
					{Key: symbolScVal("Pools"), Val: vecScVal(
						contractAddressVal(t, poolA),
						contractAddressVal(t, poolB),
						contractAddressVal(t, poolC),
					)},
				}),
			}},
			factory: factoryID,
			want:    []string{poolA, poolB, poolC},
		},
		{
			name:    "empty factory contract id",
			client:  &fakeLedgerEntriesClient{},
			factory: "   ",
			wantErr: true,
		},
		{
			name:    "missing factory entry",
			client:  &fakeLedgerEntriesClient{responses: []protocol.GetLedgerEntriesResponse{{}}},
			factory: factoryID,
			wantErr: true,
		},
		{
			name: "factory entry without storage",
			client: &fakeLedgerEntriesClient{responses: []protocol.GetLedgerEntriesResponse{
				instanceStorageResponse(t, factoryID, nil),
			}},
			factory: factoryID,
			wantErr: true,
		},
		{
			name:    "client error is wrapped",
			client:  &fakeLedgerEntriesClient{err: errors.New("boom")},
			factory: factoryID,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := EnumeratePools(context.Background(), tt.client, tt.factory)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (pools=%v)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("EnumeratePools: %v", err)
			}
			if !equalStrings(got, tt.want) {
				t.Fatalf("pools mismatch: got %v want %v", got, tt.want)
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func instanceStorageResponse(t *testing.T, contractID string, storage []xdr.ScMapEntry) protocol.GetLedgerEntriesResponse {
	t.Helper()
	var storagePtr *xdr.ScMap
	if storage != nil {
		m := xdr.ScMap(storage)
		storagePtr = &m
	}
	executable := xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &xdr.Hash{}}
	instance := xdr.ScContractInstance{Executable: executable, Storage: storagePtr}
	val := xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &instance}

	entry := xdr.LedgerEntryData{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.ContractDataEntry{
			Contract:   contractScAddress(t, contractID),
			Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
			Durability: xdr.ContractDataDurabilityPersistent,
			Val:        val,
		},
	}
	dataXDR, err := xdr.MarshalBase64(entry)
	if err != nil {
		t.Fatalf("marshal ledger entry: %v", err)
	}
	return protocol.GetLedgerEntriesResponse{
		Entries: []protocol.LedgerEntryResult{{DataXDR: dataXDR, LastModifiedLedger: 100}},
	}
}

func testContractAddress(t *testing.T, seed byte) string {
	t.Helper()
	var hash xdr.Hash
	hash[0] = seed
	addr, err := strkey.Encode(strkey.VersionByteContract, hash[:])
	if err != nil {
		t.Fatalf("encode contract address: %v", err)
	}
	return addr
}

func contractScAddress(t *testing.T, contractID string) xdr.ScAddress {
	t.Helper()
	raw, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		t.Fatalf("decode contract id %s: %v", contractID, err)
	}
	var hash xdr.Hash
	copy(hash[:], raw)
	cid := xdr.ContractId(hash)
	return xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &cid}
}

func contractAddressVal(t *testing.T, contractID string) xdr.ScVal {
	t.Helper()
	addr := contractScAddress(t, contractID)
	return xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &addr}
}

func symbolScVal(raw string) xdr.ScVal {
	sym := xdr.ScSymbol(raw)
	return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym}
}

func boolScVal(v bool) xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &v}
}

func vecScVal(items ...xdr.ScVal) xdr.ScVal {
	vec := xdr.ScVec(items)
	ptr := &vec
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &ptr}
}

package blendstate

import (
	"testing"

	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestExtractContractDataChangesFromLedgerCloseMeta(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		changes   xdr.LedgerEntryChanges
		wantType  string
		wantLive  bool
		wantValue bool
	}{
		{
			name:      "create",
			changes:   xdr.LedgerEntryChanges{ledgerEntryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryCreated, contractDataLedgerEntry(t, "value-create"))},
			wantType:  xdr.LedgerEntryChangeTypeLedgerEntryCreated.String(),
			wantLive:  true,
			wantValue: true,
		},
		{
			name: "update",
			changes: xdr.LedgerEntryChanges{
				ledgerEntryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryState, contractDataLedgerEntry(t, "value-before")),
				ledgerEntryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryUpdated, contractDataLedgerEntry(t, "value-after")),
			},
			wantType:  xdr.LedgerEntryChangeTypeLedgerEntryUpdated.String(),
			wantLive:  true,
			wantValue: true,
		},
		{
			name: "restore",
			changes: xdr.LedgerEntryChanges{
				ledgerEntryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryRestored, contractDataLedgerEntry(t, "value-restored")),
			},
			wantType:  xdr.LedgerEntryChangeTypeLedgerEntryRestored.String(),
			wantLive:  true,
			wantValue: true,
		},
		{
			name: "remove",
			changes: xdr.LedgerEntryChanges{
				ledgerEntryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryState, contractDataLedgerEntry(t, "value-before")),
				ledgerEntryRemove(t, contractDataLedgerEntry(t, "value-before")),
			},
			wantType:  xdr.LedgerEntryChangeTypeLedgerEntryRemoved.String(),
			wantLive:  false,
			wantValue: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw, err := ledgerCloseMetaWithChanges(t, tt.changes).MarshalBinary()
			if err != nil {
				t.Fatalf("marshal lcm: %v", err)
			}

			got, err := ExtractContractDataChanges(network.TestNetworkPassphrase, raw)
			if err != nil {
				t.Fatalf("extract changes: %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("expected one contract-data change, got %d", len(got))
			}
			if got[0].ChangeType != tt.wantType {
				t.Fatalf("expected change type %s, got %s", tt.wantType, got[0].ChangeType)
			}
			if got[0].Live != tt.wantLive {
				t.Fatalf("expected live=%t, got %t", tt.wantLive, got[0].Live)
			}
			if (got[0].ValueXDR != nil) != tt.wantValue {
				t.Fatalf("expected value presence %t, got %t", tt.wantValue, got[0].ValueXDR != nil)
			}
		})
	}
}

func ledgerCloseMetaWithChanges(t *testing.T, changes xdr.LedgerEntryChanges) xdr.LedgerCloseMeta {
	t.Helper()

	txEnv := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1: &xdr.TransactionV1Envelope{
			Tx: xdr.Transaction{
				Ext:           xdr.TransactionExt{V: 0},
				SourceAccount: xdr.MustMuxedAddress("GACMZD5VJXTRLKVET72CETCYKELPNCOTTBDC6DHFEUPLG5DHEK534JQX"),
				Fee:           100,
				SeqNum:        1,
				Operations:    []xdr.Operation{},
			},
			Signatures: []xdr.DecoratedSignature{},
		},
	}
	txHash, err := network.HashTransactionInEnvelope(txEnv, network.TestNetworkPassphrase)
	if err != nil {
		t.Fatalf("hash tx: %v", err)
	}

	return xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{LedgerVersion: 20},
			},
			TxSet: xdr.TransactionSet{Txs: []xdr.TransactionEnvelope{txEnv}},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result: xdr.TransactionResultPair{
					TransactionHash: xdr.Hash(txHash),
					Result: xdr.TransactionResult{
						FeeCharged: 100,
						Result: xdr.TransactionResultResult{
							Code:    xdr.TransactionResultCodeTxSuccess,
							Results: &[]xdr.OperationResult{},
						},
						Ext: xdr.TransactionResultExt{V: 0},
					},
				},
				TxApplyProcessing: xdr.TransactionMeta{
					V: 2,
					V2: &xdr.TransactionMetaV2{
						TxChangesAfter: changes,
					},
				},
			}},
		},
	}
}

func contractDataLedgerEntry(t *testing.T, value string) xdr.LedgerEntry {
	t.Helper()

	contractHash := xdr.Hash{1, 2, 3, 4}
	contractID := xdr.ContractId(contractHash)
	contract, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, contractID)
	if err != nil {
		t.Fatalf("contract address: %v", err)
	}
	keySym := xdr.ScSymbol("PoolConfig")
	key, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, keySym)
	if err != nil {
		t.Fatalf("key scval: %v", err)
	}
	valStr := xdr.ScString(value)
	val, err := xdr.NewScVal(xdr.ScValTypeScvString, valStr)
	if err != nil {
		t.Fatalf("value scval: %v", err)
	}
	return xdr.LedgerEntry{
		Data: xdr.LedgerEntryData{
			Type: xdr.LedgerEntryTypeContractData,
			ContractData: &xdr.ContractDataEntry{
				Contract:   contract,
				Key:        key,
				Val:        val,
				Durability: xdr.ContractDataDurabilityPersistent,
			},
		},
	}
}

func ledgerEntryChange(t *testing.T, changeType xdr.LedgerEntryChangeType, entry xdr.LedgerEntry) xdr.LedgerEntryChange {
	t.Helper()
	change, err := xdr.NewLedgerEntryChange(changeType, entry)
	if err != nil {
		t.Fatalf("ledger entry change: %v", err)
	}
	return change
}

func ledgerEntryRemove(t *testing.T, entry xdr.LedgerEntry) xdr.LedgerEntryChange {
	t.Helper()
	key, err := entry.LedgerKey()
	if err != nil {
		t.Fatalf("ledger key: %v", err)
	}
	change, err := xdr.NewLedgerEntryChange(xdr.LedgerEntryChangeTypeLedgerEntryRemoved, key)
	if err != nil {
		t.Fatalf("remove change: %v", err)
	}
	return change
}

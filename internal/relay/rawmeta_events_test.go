package relay

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestRawContractEventsFromMetaExtractsV3AndV4Events(t *testing.T) {
	for _, version := range []string{"v3", "v4"} {
		t.Run(version, func(t *testing.T) {
			contract, contractID := rawMetaTestContract(t, 0x44)
			event := rawMetaTestEvent(t, contract, "supply")
			txHash := strings.Repeat("ab", 32)
			raw := rawMetaCloseMeta(t, 123, txHash, []xdr.ContractEvent{event}, version)

			got, err := rawContractEventsFromMeta(raw)
			if err != nil {
				t.Fatalf("extract events: %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("got %d events, want 1", len(got))
			}
			if got[0].TransactionHash != txHash {
				t.Fatalf("tx hash = %q, want %q", got[0].TransactionHash, txHash)
			}
			if got[0].EventIndex != 0 {
				t.Fatalf("event index = %d, want 0", got[0].EventIndex)
			}
			if got[0].ContractID != contractID {
				t.Fatalf("contract id = %q, want %q", got[0].ContractID, contractID)
			}
			if !strings.Contains(got[0].Topic, "supply") {
				t.Fatalf("topic %q does not contain supply", got[0].Topic)
			}
			if len(got[0].Raw) == 0 {
				t.Fatalf("expected raw event bytes")
			}
		})
	}
}

func rawMetaTestContract(t *testing.T, seed byte) (xdr.ContractId, string) {
	t.Helper()
	var hash xdr.Hash
	hash[31] = seed
	id := xdr.ContractId(hash)
	str, err := strkey.Encode(strkey.VersionByteContract, id[:])
	if err != nil {
		t.Fatalf("encode contract id: %v", err)
	}
	return id, str
}

func rawMetaTestEvent(t *testing.T, contract xdr.ContractId, topic string) xdr.ContractEvent {
	t.Helper()
	sym := xdr.ScSymbol(topic)
	body, err := xdr.NewContractEventBody(0, xdr.ContractEventV0{
		Topics: []xdr.ScVal{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}},
		Data:   xdr.ScVal{Type: xdr.ScValTypeScvVoid},
	})
	if err != nil {
		t.Fatalf("contract event body: %v", err)
	}
	contractCopy := contract
	return xdr.ContractEvent{
		Type:       xdr.ContractEventTypeContract,
		ContractId: &contractCopy,
		Body:       body,
	}
}

func rawMetaCloseMeta(t *testing.T, ledgerSeq uint32, txHashHex string, events []xdr.ContractEvent, metaVersion string) []byte {
	t.Helper()
	var meta xdr.TransactionMeta
	var err error
	switch metaVersion {
	case "v3":
		meta, err = xdr.NewTransactionMeta(3, xdr.TransactionMetaV3{
			SorobanMeta: &xdr.SorobanTransactionMeta{
				Events:      events,
				ReturnValue: xdr.ScVal{Type: xdr.ScValTypeScvVoid},
			},
		})
	case "v4":
		meta, err = xdr.NewTransactionMeta(4, xdr.TransactionMetaV4{
			Operations: []xdr.OperationMetaV2{{Events: events}},
		})
	default:
		t.Fatalf("unknown meta version %q", metaVersion)
	}
	if err != nil {
		t.Fatalf("transaction meta: %v", err)
	}

	txHashBytes, err := hex.DecodeString(txHashHex)
	if err != nil {
		t.Fatalf("decode tx hash: %v", err)
	}
	var txHash xdr.Hash
	copy(txHash[:], txHashBytes)

	resultResult, err := xdr.NewTransactionResultResult(xdr.TransactionResultCodeTxSuccess, []xdr.OperationResult{})
	if err != nil {
		t.Fatalf("transaction result: %v", err)
	}

	lcm := xdr.LedgerCloseMeta{
		V: 1,
		V1: &xdr.LedgerCloseMetaV1{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{LedgerVersion: 23, LedgerSeq: xdr.Uint32(ledgerSeq)},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V:       1,
				V1TxSet: &xdr.TransactionSetV1{Phases: []xdr.TransactionPhase{}},
			},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result: xdr.TransactionResultPair{
					TransactionHash: txHash,
					Result:          xdr.TransactionResult{Result: resultResult},
				},
				TxApplyProcessing: meta,
			}},
		},
	}
	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal close meta: %v", err)
	}
	return raw
}

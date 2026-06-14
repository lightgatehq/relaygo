package blendstate

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	stellar_ingest "github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func ExtractContractDataChanges(networkPassphrase string, rawMeta []byte) ([]ContractDataChange, error) {
	var lcm xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(rawMeta, &lcm); err != nil {
		return nil, fmt.Errorf("decode LedgerCloseMeta: %w", err)
	}

	reader, err := stellar_ingest.NewLedgerChangeReaderFromLedgerCloseMeta(networkPassphrase, lcm)
	if err != nil {
		return nil, fmt.Errorf("build ledger change reader: %w", err)
	}
	defer reader.Close()

	out := make([]ContractDataChange, 0, 32)
	for {
		change, err := reader.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("read ledger change: %w", err)
		}
		if change.Type != xdr.LedgerEntryTypeContractData {
			continue
		}
		converted, ok, err := contractDataChangeFromIngestChange(change)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, converted)
		}
	}
	return out, nil
}

func contractDataChangeFromIngestChange(change stellar_ingest.Change) (ContractDataChange, bool, error) {
	var entry xdr.ContractDataEntry
	var ok bool
	live := true
	switch change.ChangeType {
	case xdr.LedgerEntryChangeTypeLedgerEntryCreated,
		xdr.LedgerEntryChangeTypeLedgerEntryUpdated,
		xdr.LedgerEntryChangeTypeLedgerEntryRestored:
		if change.Post == nil {
			return ContractDataChange{}, false, nil
		}
		entry, ok = change.Post.Data.GetContractData()
	case xdr.LedgerEntryChangeTypeLedgerEntryRemoved:
		if change.Pre == nil {
			return ContractDataChange{}, false, nil
		}
		entry, ok = change.Pre.Data.GetContractData()
		live = false
	default:
		return ContractDataChange{}, false, nil
	}
	if !ok {
		return ContractDataChange{}, false, nil
	}
	return contractDataChangeFromEntry(entry, change.ChangeType.String(), live)
}

func contractDataChangeFromEntry(entry xdr.ContractDataEntry, changeType string, live bool) (ContractDataChange, bool, error) {
	contractID, err := entry.Contract.String()
	if err != nil {
		return ContractDataChange{}, false, fmt.Errorf("encode contract id: %w", err)
	}
	keyBytes, err := entry.Key.MarshalBinary()
	if err != nil {
		return ContractDataChange{}, false, fmt.Errorf("marshal contract-data key: %w", err)
	}
	keyHash := sha256.Sum256(keyBytes)
	keyXDR, err := xdr.MarshalBase64(entry.Key)
	if err != nil {
		return ContractDataChange{}, false, fmt.Errorf("marshal contract-data key xdr: %w", err)
	}

	var valueXDR *string
	valueJSON := []byte(`null`)
	if live {
		encoded, err := xdr.MarshalBase64(entry.Val)
		if err != nil {
			return ContractDataChange{}, false, fmt.Errorf("marshal contract-data value xdr: %w", err)
		}
		valueXDR = &encoded
		valueJSON = scValJSONRaw(entry.Val)
	}

	return ContractDataChange{
		ContractID: contractID,
		KeyHash:    hex.EncodeToString(keyHash[:]),
		KeyXDR:     keyXDR,
		KeyJSON:    scValJSONRaw(entry.Key),
		Durability: entry.Durability.String(),
		ValueXDR:   valueXDR,
		ValueJSON:  valueJSON,
		ChangeType: changeType,
		Live:       live,
	}, true, nil
}

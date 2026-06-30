package relay

import (
	"context"
	"fmt"
	"net/http"
	"time"

	rpc "github.com/stellar/go-stellar-sdk/clients/rpcclient"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// D-07: the pool-discovery GetLedgerEntries client + scval helpers used by the
// one-shot PoolFactory enumeration (discovery.go / `discover-pools`). Relocated
// here from the deleted cross-binary state-sync package: only the *state-fold*
// decode moved to lidapters; this RPC read seam is pool-discovery, not
// acquisition, and stays relay-side next to its sole consumer (EnumeratePools).
// The relay never acquires/round-trips ledger STATE — that is the projector's job.

// LedgerEntriesClient is the read seam used to fetch ledger-pinned contract data.
// It is satisfied both by the Stellar RPC client and by the captive-core-served
// GetLedgerEntries endpoint (D-06): callers pass a ledger-pinned endpoint so
// reads reflect the backfill window, not current network state.
type LedgerEntriesClient interface {
	GetLedgerEntries(context.Context, protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error)
	Close() error
}

// NewLedgerEntriesClient builds a LedgerEntriesClient pointed at the given
// GetLedgerEntries-serving URL (Stellar RPC or captive-core HTTP port).
func NewLedgerEntriesClient(url string) LedgerEntriesClient {
	return rpc.NewClient(url, &http.Client{Timeout: 15 * time.Second})
}

// fetchedEntry pairs a decoded contract-data value with the ledger at which it
// was last modified.
type fetchedEntry struct {
	Value              xdr.ScVal
	LastModifiedLedger uint32
}

// fetchContractDataValues fetches the given base64-encoded ledger keys and
// returns the decoded contract-data ScVal for each entry that resolves.
func fetchContractDataValues(ctx context.Context, client LedgerEntriesClient, ledgerKeys []string) ([]fetchedEntry, error) {
	if len(ledgerKeys) == 0 {
		return nil, nil
	}
	resp, err := client.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: ledgerKeys})
	if err != nil {
		return nil, fmt.Errorf("fetch contract data from ledger entries: %w", err)
	}

	out := make([]fetchedEntry, 0, len(resp.Entries))
	for _, entry := range resp.Entries {
		if entry.DataXDR == "" {
			continue
		}
		var ledgerEntry xdr.LedgerEntryData
		if err := xdr.SafeUnmarshalBase64(entry.DataXDR, &ledgerEntry); err != nil {
			return nil, fmt.Errorf("decode ledger entry: %w", err)
		}
		contractData, ok := ledgerEntry.GetContractData()
		if !ok {
			continue
		}
		out = append(out, fetchedEntry{
			Value:              contractData.Val,
			LastModifiedLedger: entry.LastModifiedLedger,
		})
	}
	return out, nil
}

// contractInstanceLedgerKey builds the base64-encoded LedgerKey for a contract's
// instance storage entry (executable + instance storage map, one ledger entry).
func contractInstanceLedgerKey(contractID string) (string, error) {
	return contractDataLedgerKey(contractID, contractInstanceKeyScVal())
}

// contractInstanceStorage returns the instance storage map of a contract instance
// ScVal. Keys may be non-symbol, so the raw map entries are returned.
func contractInstanceStorage(value xdr.ScVal) (xdr.ScMap, bool) {
	instance, ok := value.GetInstance()
	if !ok || instance.Storage == nil {
		return nil, false
	}
	return *instance.Storage, true
}

func contractDataLedgerKey(contractID string, key xdr.ScVal) (string, error) {
	raw, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		return "", fmt.Errorf("decode contract id %s: %w", contractID, err)
	}
	var hash xdr.Hash
	copy(hash[:], raw)
	contractHash := xdr.ContractId(hash)
	ledgerKey := xdr.LedgerKey{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.LedgerKeyContractData{
			Contract: xdr.ScAddress{
				Type:       xdr.ScAddressTypeScAddressTypeContract,
				ContractId: &contractHash,
			},
			Key:        key,
			Durability: xdr.ContractDataDurabilityPersistent,
		},
	}
	encoded, err := xdr.MarshalBase64(ledgerKey)
	if err != nil {
		return "", fmt.Errorf("marshal contract data ledger key for %s: %w", contractID, err)
	}
	return encoded, nil
}

func contractInstanceKeyScVal() xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance}
}

// scValAddress decodes an ScVal address to its strkey string form.
func scValAddress(v xdr.ScVal) (string, bool) {
	address, ok := v.GetAddress()
	if !ok {
		return "", false
	}
	encoded, err := address.String()
	if err != nil {
		return "", false
	}
	return encoded, true
}

// scValVec returns the elements of an ScVal vec.
func scValVec(v xdr.ScVal) ([]xdr.ScVal, bool) {
	vec, ok := v.GetVec()
	if !ok || vec == nil {
		return nil, false
	}
	return []xdr.ScVal(*vec), true
}

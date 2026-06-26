package blendstate

import (
	"context"
	"fmt"
	"net/http"
	"time"

	rpc "github.com/stellar/go-stellar-sdk/clients/rpcclient"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// LedgerEntriesClient is the read seam used to fetch ledger-pinned contract
// data. It is satisfied both by the Stellar RPC client and by the
// captive-core-served GetLedgerEntries endpoint (D-06): callers pass a
// ledger-pinned endpoint so reads reflect the backfill window, not current
// network state.
type LedgerEntriesClient interface {
	GetLedgerEntries(context.Context, protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error)
	Close() error
}

// NewLedgerEntriesClient builds a LedgerEntriesClient pointed at the given
// GetLedgerEntries-serving URL (Stellar RPC or captive-core HTTP port).
func NewLedgerEntriesClient(url string) LedgerEntriesClient {
	return rpc.NewClient(url, &http.Client{Timeout: 15 * time.Second})
}

// FetchedEntry pairs a decoded contract-data value with the ledger at which it
// was last modified.
type FetchedEntry struct {
	Value              xdr.ScVal
	LastModifiedLedger uint32
}

// FetchContractDataValues fetches the given base64-encoded ledger keys and
// returns the decoded contract-data ScVal for each entry that resolves. It is
// the single shared GetLedgerEntries + XDR-unmarshal primitive reused by the
// bootstrap and pool-discovery paths.
func FetchContractDataValues(ctx context.Context, client LedgerEntriesClient, ledgerKeys []string) ([]FetchedEntry, error) {
	if len(ledgerKeys) == 0 {
		return nil, nil
	}
	resp, err := client.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: ledgerKeys})
	if err != nil {
		return nil, fmt.Errorf("fetch contract data from ledger entries: %w", err)
	}

	out := make([]FetchedEntry, 0, len(resp.Entries))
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
		out = append(out, FetchedEntry{
			Value:              contractData.Val,
			LastModifiedLedger: entry.LastModifiedLedger,
		})
	}
	return out, nil
}

// ContractInstanceLedgerKey builds the base64-encoded LedgerKey for a
// contract's instance storage entry. The instance entry carries the contract's
// executable plus its instance storage map in a single ledger entry, so it can
// be read in one GetLedgerEntries call.
func ContractInstanceLedgerKey(contractID string) (string, error) {
	return contractDataLedgerKey(contractID, contractInstanceLedgerKey())
}

// ContractInstanceStorage returns the instance storage map of a contract
// instance ScVal as a name->value lookup is not possible (keys may be
// non-symbol), so the raw map entries are returned for the caller to decode.
func ContractInstanceStorage(value xdr.ScVal) (xdr.ScMap, bool) {
	instance, ok := value.GetInstance()
	if !ok || instance.Storage == nil {
		return nil, false
	}
	return *instance.Storage, true
}

// ScValAddress decodes an ScVal address to its strkey string form.
func ScValAddress(v xdr.ScVal) (string, bool) {
	return scAddress(v)
}

// ScValVec returns the elements of an ScVal vec.
func ScValVec(v xdr.ScVal) ([]xdr.ScVal, bool) {
	return scVec(v)
}

// ScValSymbol decodes an ScVal symbol (or string) to its Go string form.
func ScValSymbol(v xdr.ScVal) (string, bool) {
	return scSymbol(v)
}

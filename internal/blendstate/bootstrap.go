package blendstate

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	rpc "github.com/stellar/go-stellar-sdk/clients/rpcclient"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

const bootstrapChangeType = "rpc_bootstrap"

type ledgerEntriesClient interface {
	GetLedgerEntries(context.Context, protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error)
	Close() error
}

func BootstrapStaticContractData(ctx context.Context, rpcURL string, mirror *Mirror, discovered map[string]DiscoveredContract) ([]ContractDataChange, error) {
	if strings.TrimSpace(rpcURL) == "" {
		return nil, nil
	}
	client := rpc.NewClient(rpcURL, &http.Client{Timeout: 15 * time.Second})
	defer client.Close()
	return bootstrapStaticContractDataWithClient(ctx, client, mirror, discovered)
}

func bootstrapStaticContractDataWithClient(ctx context.Context, client ledgerEntriesClient, mirror *Mirror, discovered map[string]DiscoveredContract) ([]ContractDataChange, error) {
	poolIDs := poolIDsFromDiscovered(discovered)
	if len(poolIDs) == 0 {
		return nil, nil
	}

	stageOneKeys := make([]string, 0, len(poolIDs)*4)
	for _, poolID := range poolIDs {
		for _, key := range []xdr.ScVal{
			symbolKey("Config"),
			symbolKey("Backstop"),
			symbolKey("ResList"),
			contractInstanceLedgerKey(),
		} {
			encoded, err := contractDataLedgerKey(poolID, key)
			if err != nil {
				return nil, err
			}
			stageOneKeys = append(stageOneKeys, encoded)
		}
	}

	stageOneChanges, err := fetchContractDataChanges(ctx, client, stageOneKeys)
	if err != nil {
		return nil, err
	}

	nextMirror := mirror.Clone()
	nextMirror.Apply(stageOneChanges)

	stageTwoKeys := make([]string, 0, len(poolIDs)*4)
	for _, pool := range nextMirror.BuildLedgerState().Pools {
		for _, reserve := range pool.Reserves {
			if strings.TrimSpace(reserve.AssetID) == "" {
				continue
			}
			encoded, err := contractDataLedgerKey(pool.ContractID, variantKey("ResConfig", addressKey(reserve.AssetID)))
			if err != nil {
				return nil, err
			}
			stageTwoKeys = append(stageTwoKeys, encoded)
		}
	}

	stageTwoChanges, err := fetchContractDataChanges(ctx, client, stageTwoKeys)
	if err != nil {
		return nil, err
	}

	return dedupeContractDataChanges(append(stageOneChanges, stageTwoChanges...)), nil
}

func fetchContractDataChanges(ctx context.Context, client ledgerEntriesClient, ledgerKeys []string) ([]ContractDataChange, error) {
	if len(ledgerKeys) == 0 {
		return nil, nil
	}
	resp, err := client.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: ledgerKeys})
	if err != nil {
		return nil, fmt.Errorf("fetch static contract data from rpc: %w", err)
	}

	out := make([]ContractDataChange, 0, len(resp.Entries))
	for _, entry := range resp.Entries {
		if strings.TrimSpace(entry.DataXDR) == "" {
			continue
		}
		var ledgerEntry xdr.LedgerEntryData
		if err := xdr.SafeUnmarshalBase64(entry.DataXDR, &ledgerEntry); err != nil {
			return nil, fmt.Errorf("decode rpc ledger entry: %w", err)
		}
		contractData, ok := ledgerEntry.GetContractData()
		if !ok {
			continue
		}
		change, ok, err := contractDataChangeFromEntry(contractData, bootstrapChangeType, true)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		change.LastModifiedLedger = entry.LastModifiedLedger
		out = append(out, change)
	}
	return out, nil
}

func poolIDsFromDiscovered(discovered map[string]DiscoveredContract) []string {
	poolIDs := make([]string, 0, len(discovered))
	for _, item := range discovered {
		if item.Kind == discoveredKindPool && strings.TrimSpace(item.ContractID) != "" {
			poolIDs = append(poolIDs, item.ContractID)
		}
	}
	sort.Strings(poolIDs)
	return poolIDs
}

func dedupeContractDataChanges(changes []ContractDataChange) []ContractDataChange {
	if len(changes) == 0 {
		return nil
	}
	byMirrorKey := make(map[string]ContractDataChange, len(changes))
	for _, change := range changes {
		byMirrorKey[mirrorKey(change)] = change
	}
	keys := make([]string, 0, len(byMirrorKey))
	for key := range byMirrorKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]ContractDataChange, 0, len(keys))
	for _, key := range keys {
		out = append(out, byMirrorKey[key])
	}
	return out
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

func addressKey(contractID string) xdr.ScVal {
	raw := strkey.MustDecode(strkey.VersionByteContract, contractID)
	var hash xdr.Hash
	copy(hash[:], raw)
	contractHash := xdr.ContractId(hash)
	return xdr.ScVal{
		Type: xdr.ScValTypeScvAddress,
		Address: &xdr.ScAddress{
			Type:       xdr.ScAddressTypeScAddressTypeContract,
			ContractId: &contractHash,
		},
	}
}

func symbolKey(raw string) xdr.ScVal {
	sym := xdr.ScSymbol(raw)
	return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym}
}

func variantKey(name string, args ...xdr.ScVal) xdr.ScVal {
	items := make(xdr.ScVec, 0, len(args)+1)
	items = append(items, symbolKey(name))
	items = append(items, args...)
	ptr := &items
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &ptr}
}

func contractInstanceLedgerKey() xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance}
}

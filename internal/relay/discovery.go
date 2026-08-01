package relay

import (
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// EnumeratePools performs the one-shot PoolFactory enumeration: it reads the
// factory contract's instance storage via GetLedgerEntries and returns the
// addresses of every pool the factory has deployed.
//
// The read is ledger-pinned to whatever window the supplied client points at —
// pass a captive-core-served GetLedgerEntries endpoint so the enumeration
// reflects the backfill window start, not current Soroban-RPC state. The
// factory records each deployed pool in its instance storage; the
// Blend PoolFactory keeps this either as a vec of deployed-pool addresses or as
// a map keyed by pool address (with a truthy value). Both layouts are decoded
// here. A missing or empty factory entry yields an empty slice plus a wrapped
// error so callers can distinguish "no pools" from a successful read.
func EnumeratePools(ctx context.Context, client LedgerEntriesClient, factoryContractID string) ([]string, error) {
	factoryContractID = strings.TrimSpace(factoryContractID)
	if factoryContractID == "" {
		return nil, fmt.Errorf("enumerate pools: factory contract id is required")
	}

	key, err := contractInstanceLedgerKey(factoryContractID)
	if err != nil {
		return nil, fmt.Errorf("enumerate pools: build factory instance key for %s: %w", factoryContractID, err)
	}

	entries, err := fetchContractDataValues(ctx, client, []string{key})
	if err != nil {
		return nil, fmt.Errorf("enumerate pools: read factory %s instance storage: %w", factoryContractID, err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("enumerate pools: factory %s instance entry missing or empty", factoryContractID)
	}

	storage, ok := contractInstanceStorage(entries[0].Value)
	if !ok {
		return nil, fmt.Errorf("enumerate pools: factory %s entry is not a contract instance with storage", factoryContractID)
	}

	pools := poolsFromInstanceStorage(storage)
	if len(pools) == 0 {
		return nil, fmt.Errorf("enumerate pools: factory %s instance storage holds no deployed pools", factoryContractID)
	}
	return pools, nil
}

// poolsFromInstanceStorage decodes deployed-pool addresses out of the
// PoolFactory's instance storage map. It accepts two layouts:
//
//   - a vec value (e.g. under a "Pools"/"DeployedPools" symbol key) whose
//     elements are pool addresses, and
//   - map entries whose KEY is a pool address with a truthy value (the
//     factory's is-pool registry).
func poolsFromInstanceStorage(storage xdr.ScMap) []string {
	seen := map[string]struct{}{}

	add := func(addr string) {
		addr = strings.TrimSpace(addr)
		if addr != "" {
			seen[addr] = struct{}{}
		}
	}

	for _, entry := range storage {
		// Layout 1: key is a pool address (the is-pool registry map).
		if addr, ok := scValAddress(entry.Key); ok {
			add(addr)
			continue
		}

		// Layout 2: value is a vec of pool addresses.
		if items, ok := scValVec(entry.Val); ok {
			for _, item := range items {
				if addr, ok := scValAddress(item); ok {
					add(addr)
				}
			}
			continue
		}

		// Layout 3: value is a single pool address.
		if addr, ok := scValAddress(entry.Val); ok {
			add(addr)
		}
	}

	out := make([]string, 0, len(seen))
	for addr := range seen {
		out = append(out, addr)
	}
	sort.Strings(out)
	return out
}

// discoverAquariusPools scans one ledger's close-meta for Aquarius router
// `add_pool` contract events and returns the deployed pools. Aquarius pools
// deploy permissionlessly through the router — the router's add_pool event is
// the one on-chain enumeration signal, so per-ledger discovery scans for it
// exactly the way Blend discovery scans the PoolFactory's deploy event. The
// event shape: topic[0] is the symbol "add_pool"; the event data is a vec
// whose first element is the deployed pool's contract address.
func discoverAquariusPools(meta xdr.LedgerCloseMeta, routers map[string]struct{}) ([]DiscoveredContract, error) {
	if len(routers) == 0 {
		return nil, nil
	}
	ledgerSeq := int64(meta.LedgerSequence())
	var out []DiscoveredContract
	for i := 0; i < meta.CountTransactions(); i++ {
		txHash := meta.TransactionHash(i)
		for _, event := range contractEventsFromTransactionMeta(meta.TxApplyProcessing(i)) {
			router := contractID(event)
			if _, ok := routers[router]; !ok {
				continue
			}
			v0, ok := event.Body.GetV0()
			if !ok || len(v0.Topics) == 0 {
				continue
			}
			sym, ok := v0.Topics[0].GetSym()
			if !ok || string(sym) != "add_pool" {
				continue
			}
			items, ok := scValVec(v0.Data)
			if !ok || len(items) == 0 {
				continue
			}
			pool, ok := scValAddress(items[0])
			if !ok || !strings.HasPrefix(pool, "C") {
				continue
			}
			out = append(out, DiscoveredContract{
				ContractID: pool,
				Kind:       "pool",
				FactoryID:  router,
				LedgerSeq:  ledgerSeq,
				TxHash:     hex.EncodeToString(txHash[:]),
			})
		}
	}
	return out, nil
}

// discoverSoroswapPairs scans one ledger's close-meta for Soroswap factory
// `new_pair` contract events and returns the deployed pairs. Pairs deploy
// permissionlessly through the factory — its new_pair event is the on-chain
// enumeration signal (the factory's PairAddressesNIndexed registry writes are
// the adapter-side twin the fold also honors). Topic shape, from the pinned
// protocol sources: the FIRST topic is an ScString contract label
// ("SoroswapFactory"), the event NAME is the SECOND topic, a Symbol; the data
// is a symbol-keyed map whose "pair" entry carries the deployed pair's
// contract address.
func discoverSoroswapPairs(meta xdr.LedgerCloseMeta, factories map[string]struct{}) ([]DiscoveredContract, error) {
	if len(factories) == 0 {
		return nil, nil
	}
	ledgerSeq := int64(meta.LedgerSequence())
	var out []DiscoveredContract
	for i := 0; i < meta.CountTransactions(); i++ {
		txHash := meta.TransactionHash(i)
		for _, event := range contractEventsFromTransactionMeta(meta.TxApplyProcessing(i)) {
			factory := contractID(event)
			if _, ok := factories[factory]; !ok {
				continue
			}
			v0, ok := event.Body.GetV0()
			if !ok || len(v0.Topics) < 2 {
				continue
			}
			sym, ok := v0.Topics[1].GetSym()
			if !ok || string(sym) != "new_pair" {
				continue
			}
			entries, ok := v0.Data.GetMap()
			if !ok || entries == nil {
				continue
			}
			pair := ""
			for _, entry := range *entries {
				key, ok := entry.Key.GetSym()
				if !ok || string(key) != "pair" {
					continue
				}
				if addr, ok := scValAddress(entry.Val); ok {
					pair = addr
				}
			}
			if !strings.HasPrefix(pair, "C") {
				continue
			}
			out = append(out, DiscoveredContract{
				ContractID: pair,
				Kind:       "pair",
				FactoryID:  factory,
				LedgerSeq:  ledgerSeq,
				TxHash:     hex.EncodeToString(txHash[:]),
			})
		}
	}
	return out, nil
}

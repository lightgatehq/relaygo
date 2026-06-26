package relay

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/blendstate"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// EnumeratePools performs the one-shot PoolFactory enumeration (D-07): it reads
// the factory contract's instance storage via GetLedgerEntries and returns the
// addresses of every pool the factory has deployed.
//
// The read is ledger-pinned to whatever window the supplied client points at
// (D-06: pass a captive-core-served GetLedgerEntries endpoint so the
// enumeration reflects the backfill window start, not current Soroban-RPC
// state). The factory records each deployed pool in its instance storage; the
// Blend PoolFactory keeps this either as a vec of deployed-pool addresses or as
// a map keyed by pool address (with a truthy value). Both layouts are decoded
// here. A missing or empty factory entry yields an empty slice plus a wrapped
// error so callers can distinguish "no pools" from a successful read.
func EnumeratePools(ctx context.Context, client blendstate.LedgerEntriesClient, factoryContractID string) ([]string, error) {
	factoryContractID = strings.TrimSpace(factoryContractID)
	if factoryContractID == "" {
		return nil, fmt.Errorf("enumerate pools: factory contract id is required")
	}

	key, err := blendstate.ContractInstanceLedgerKey(factoryContractID)
	if err != nil {
		return nil, fmt.Errorf("enumerate pools: build factory instance key for %s: %w", factoryContractID, err)
	}

	entries, err := blendstate.FetchContractDataValues(ctx, client, []string{key})
	if err != nil {
		return nil, fmt.Errorf("enumerate pools: read factory %s instance storage: %w", factoryContractID, err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("enumerate pools: factory %s instance entry missing or empty", factoryContractID)
	}

	storage, ok := blendstate.ContractInstanceStorage(entries[0].Value)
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
		if addr, ok := blendstate.ScValAddress(entry.Key); ok {
			add(addr)
			continue
		}

		// Layout 2: value is a vec of pool addresses.
		if items, ok := blendstate.ScValVec(entry.Val); ok {
			for _, item := range items {
				if addr, ok := blendstate.ScValAddress(item); ok {
					add(addr)
				}
			}
			continue
		}

		// Layout 3: value is a single pool address.
		if addr, ok := blendstate.ScValAddress(entry.Val); ok {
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

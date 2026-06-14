package blendstate

import (
	"encoding/json"
	"strings"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/orion/lightgate-relay/internal/config"
)

const (
	discoveredKindContract = "contract"
	discoveredKindFactory  = "factory"
	discoveredKindBackstop = "backstop"
	discoveredKindEmitter  = "emitter"
	discoveredKindPool     = "pool"
	discoveredKindOracle   = "oracle"
)

func SeedDiscoveredContracts(cfg config.BlendStateSyncDiscoveryConfig, ledgerSeq int64) []DiscoveredContract {
	out := make([]DiscoveredContract, 0, len(cfg.ContractIDs)+len(cfg.FactoryContracts)+len(cfg.BackstopContracts)+len(cfg.EmitterContracts)+len(cfg.PoolContracts))
	add := func(values []string, kind string) {
		for _, value := range values {
			if value == "" {
				continue
			}
			out = append(out, DiscoveredContract{
				ContractID:      value,
				Kind:            kind,
				FirstSeenLedger: ledgerSeq,
				LastSeenLedger:  ledgerSeq,
				Metadata:        json.RawMessage(`{}`),
			})
		}
	}
	add(cfg.ContractIDs, discoveredKindContract)
	add(cfg.FactoryContracts, discoveredKindFactory)
	add(cfg.BackstopContracts, discoveredKindBackstop)
	add(cfg.EmitterContracts, discoveredKindEmitter)
	add(cfg.PoolContracts, discoveredKindPool)
	return dedupeDiscoveredContracts(out)
}

func DiscoverContractsFromMirror(mirror *Mirror, cfg config.BlendStateSyncDiscoveryConfig, ledgerSeq int64) []DiscoveredContract {
	state := mirror.BuildLedgerState()
	EnrichLedgerStatePoolWasmHashes(&state, cfg.V2WasmHashes)
	out := SeedDiscoveredContracts(cfg, ledgerSeq)
	for _, pool := range state.Pools {
		out = append(out, discoveredContract(pool.ContractID, discoveredKindPool, ledgerSeq, map[string]string{
			"wasm_hash": pool.WasmHash,
		}))
		if pool.BackstopContract != "" {
			out = append(out, discoveredContract(pool.BackstopContract, discoveredKindBackstop, ledgerSeq, map[string]string{
				"pool_contract": pool.ContractID,
			}))
		}
		if pool.OracleContract != "" {
			out = append(out, discoveredContract(pool.OracleContract, discoveredKindOracle, ledgerSeq, map[string]string{
				"pool_contract": pool.ContractID,
			}))
		}
	}
	return dedupeDiscoveredContracts(out)
}

func EnrichLedgerStatePoolWasmHashes(state *contractsv1.LedgerState, configuredV2Hashes []string) {
	if state == nil {
		return
	}
	unique := map[string]struct{}{}
	for _, hash := range configuredV2Hashes {
		hash = strings.TrimSpace(hash)
		if hash != "" {
			unique[hash] = struct{}{}
		}
	}
	if len(unique) != 1 {
		return
	}
	hash := ""
	for value := range unique {
		hash = value
	}
	for i := range state.Pools {
		if strings.TrimSpace(state.Pools[i].WasmHash) == "" && ledgerStatePoolLooksBlend(state.Pools[i]) {
			state.Pools[i].WasmHash = hash
		}
	}
}

func ledgerStatePoolLooksBlend(pool contractsv1.PoolState) bool {
	if pool.ContractID == "" || len(pool.Reserves) == 0 {
		return false
	}
	for _, reserve := range pool.Reserves {
		if reserve.AssetID != "" && reserve.BRateRaw != "" && reserve.DRateRaw != "" {
			return true
		}
	}
	return false
}

func DiscoverContractsFromChanges(changes []ContractDataChange, cfg config.BlendStateSyncDiscoveryConfig, ledgerSeq int64) []DiscoveredContract {
	v2Hashes := make(map[string]struct{}, len(cfg.V2WasmHashes))
	for _, hash := range cfg.V2WasmHashes {
		if hash != "" {
			v2Hashes[hash] = struct{}{}
		}
	}

	out := make([]DiscoveredContract, 0, len(changes))
	for _, change := range changes {
		key, ok := decodeScValBase64(change.KeyXDR)
		if !ok {
			continue
		}

		if change.ValueXDR != nil {
			if value, ok := decodeScValBase64(*change.ValueXDR); ok {
				if wasmHash, ok := contractInstanceWasmHash(value); ok {
					if _, matched := v2Hashes[wasmHash]; matched {
						out = append(out, discoveredContract(change.ContractID, discoveredKindPool, ledgerSeq, map[string]string{
							"wasm_hash": wasmHash,
						}))
					}
				}
			}
		}

		if change.ValueXDR == nil {
			continue
		}
		value, ok := decodeScValBase64(*change.ValueXDR)
		if !ok {
			continue
		}

		if sym, ok := scSymbol(key); ok {
			switch sym {
			case "Config":
				if !isPoolConfig(value) {
					continue
				}
				out = append(out, discoveredContract(change.ContractID, discoveredKindPool, ledgerSeq, nil))
				if fields := scMapFields(value); fields != nil {
					if oracle, ok := fieldAddress(fields, "oracle"); ok {
						out = append(out, discoveredContract(oracle, discoveredKindOracle, ledgerSeq, map[string]string{
							"pool_contract": change.ContractID,
						}))
					}
				}
			case "Backstop":
				out = append(out, discoveredContract(change.ContractID, discoveredKindPool, ledgerSeq, nil))
				if backstop, ok := scAddress(value); ok {
					out = append(out, discoveredContract(backstop, discoveredKindBackstop, ledgerSeq, map[string]string{
						"pool_contract": change.ContractID,
					}))
				}
			case "ResList":
				out = append(out, discoveredContract(change.ContractID, discoveredKindPool, ledgerSeq, nil))
			}
		}
	}

	return dedupeDiscoveredContracts(out)
}

func MergeDiscoveredContracts(current map[string]DiscoveredContract, updates []DiscoveredContract) []DiscoveredContract {
	changed := make([]DiscoveredContract, 0, len(updates))
	for _, update := range updates {
		if update.ContractID == "" {
			continue
		}
		existing, ok := current[update.ContractID]
		if !ok {
			current[update.ContractID] = update
			changed = append(changed, update)
			continue
		}

		next := existing
		if next.Kind == "" || next.Kind == discoveredKindContract {
			next.Kind = update.Kind
		}
		if update.Kind != "" && update.Kind != discoveredKindContract {
			next.Kind = update.Kind
		}
		if next.FirstSeenLedger == 0 || (update.FirstSeenLedger > 0 && update.FirstSeenLedger < next.FirstSeenLedger) {
			next.FirstSeenLedger = update.FirstSeenLedger
		}
		if update.LastSeenLedger > next.LastSeenLedger {
			next.LastSeenLedger = update.LastSeenLedger
		}
		if len(update.Metadata) > 0 && string(update.Metadata) != "{}" {
			next.Metadata = update.Metadata
		}
		if discoveredContractChanged(existing, next) {
			current[update.ContractID] = next
			changed = append(changed, next)
		}
	}
	return dedupeDiscoveredContracts(changed)
}

func discoveredContractChanged(before, after DiscoveredContract) bool {
	return before.ContractID != after.ContractID ||
		before.Kind != after.Kind ||
		before.FirstSeenLedger != after.FirstSeenLedger ||
		before.LastSeenLedger != after.LastSeenLedger ||
		strings.TrimSpace(string(before.Metadata)) != strings.TrimSpace(string(after.Metadata))
}

func DiscoveredContractIDs(current map[string]DiscoveredContract) []string {
	out := make([]string, 0, len(current))
	for contractID := range current {
		if contractID != "" {
			out = append(out, contractID)
		}
	}
	return out
}

func discoveredContract(contractID, kind string, ledgerSeq int64, metadata map[string]string) DiscoveredContract {
	raw := json.RawMessage(`{}`)
	if len(metadata) > 0 {
		if encoded, err := json.Marshal(metadata); err == nil {
			raw = encoded
		}
	}
	return DiscoveredContract{
		ContractID:      contractID,
		Kind:            kind,
		FirstSeenLedger: ledgerSeq,
		LastSeenLedger:  ledgerSeq,
		Metadata:        raw,
	}
}

func dedupeDiscoveredContracts(in []DiscoveredContract) []DiscoveredContract {
	byID := make(map[string]DiscoveredContract, len(in))
	for _, item := range in {
		if item.ContractID == "" {
			continue
		}
		if existing, ok := byID[item.ContractID]; ok {
			merged := existing
			if merged.Kind == "" || merged.Kind == discoveredKindContract {
				merged.Kind = item.Kind
			}
			if item.Kind != "" && item.Kind != discoveredKindContract {
				merged.Kind = item.Kind
			}
			if merged.FirstSeenLedger == 0 || (item.FirstSeenLedger > 0 && item.FirstSeenLedger < merged.FirstSeenLedger) {
				merged.FirstSeenLedger = item.FirstSeenLedger
			}
			if item.LastSeenLedger > merged.LastSeenLedger {
				merged.LastSeenLedger = item.LastSeenLedger
			}
			if len(item.Metadata) > 0 && string(item.Metadata) != "{}" {
				merged.Metadata = item.Metadata
			}
			byID[item.ContractID] = merged
			continue
		}
		byID[item.ContractID] = item
	}

	out := make([]DiscoveredContract, 0, len(byID))
	for _, item := range byID {
		if len(item.Metadata) == 0 {
			item.Metadata = json.RawMessage(`{}`)
		}
		out = append(out, item)
	}
	return out
}

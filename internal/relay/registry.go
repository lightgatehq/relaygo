package relay

import (
	"fmt"
	"strings"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend"
	"github.com/daccred/lidapters/blend/discovery"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// DiscoveredContract is one contract enumerated from a factory deploy event in a
// ledger's bronze raw_meta, in the relay's protocol-agnostic vocabulary. LedgerSeq
// is the DEPLOY ledger — it becomes discovered_contracts.first_seen_ledger, the
// replay floor that captures the pool's own bootstrap Sets. (It is NOT a safe
// floor for the pool's oracle, which deploys earlier and outside the factory —
// oracle floors stay hand-curated in lidapters deployments.toml.)
type DiscoveredContract struct {
	ContractID string
	Kind       string
	FactoryID  string
	LedgerSeq  int64
	TxHash     string
}

type ProtocolAdapter interface {
	ID() string
	Protocol() string
	Transform(input bindings.TransformInput) (*bindings.TransformOutput, error)
}

type AdapterRegistration struct {
	ProtocolID              string
	ProtocolDisplayName     string
	ProtocolIndexingMode    string
	ProtocolHasActivityFeed bool
	ProtocolStatus          string
	SupportedPositionTypes  []string
	AdapterID               string
	ContractTypes           []string
	ContractIDs             map[string]struct{}
	ContractResolver        *BlendContractResolver
	V2WasmHashes            map[string]struct{}
	Adapter                 ProtocolAdapter
	// Projector is the relay-owned, protocol-agnostic state core that folds each
	// ledger's bronze raw_meta into typed state via the injected adapter's
	// DecodeState. It replaces the retired cross-process DB round-trip state reader.
	Projector *state.Projector
	// priorState threads the projector's accumulator prior->next across ledgers.
	// It lives on the edge (the registration), NOT on the pure projector, and is
	// advanced once per ledger in processBundle. Single-goroutine per Service.Run,
	// so no locking is required.
	priorState      *bindings.LedgerState
	// needsFullBuild marks that the NEXT fold for this adapter must request a
	// full-build decode (fullBuild=true, ProjectExtractedWithConfigMode)
	// regardless of checkpoint cadence: set whenever priorState is seeded from
	// somewhere other than the previous ledger's own fold output — cold-start
	// config hydration and checkpoint restore (see seedConfigFromGold /
	// restoreFoldCheckpointNamed) — and cleared once that fold actually runs
	// with fullBuild=true. Ordinary per-ledger folds never set it; the
	// checkpoint-cadence gate (shouldCheckpoint) is the other, independent
	// trigger for fullBuild in the same fold loop.
	needsFullBuild bool
	// priorKeysByPair caches, per (address, pool) pair that has been dirty at
	// least once since this process started, the (asset_id, position_type)
	// keys it held on-chain as of the last ledger it was dirty. It replaces
	// re-scanning the WHOLE previous accumulator's Users slice
	// (previousState.Users) every dirty ledger in tombstonesForDroppedKeys
	// with an O(dirty) cache read: the cache is populated as a byproduct of
	// the single state.Users scan emitDirtyPositions already does for
	// "surviving" keys, so it costs nothing extra. A pair absent from the
	// cache (never dirty yet this process lifetime) falls back to gold via
	// GoldActivePositionsFetcher exactly as an absent previousState.Users
	// entry did — same restart-blind-spot semantics, unchanged. Lazily
	// initialized; single-goroutine per Service.Run, like priorState.
	priorKeysByPair map[[2]string]dirtyPairKeys
	FactoryContract map[string]struct{}
	// DiscoverContracts scans one ledger's bronze raw_meta for this protocol's
	// factory deploy events and returns the deployed contracts. nil when discovery
	// is not configured (no factory contracts). The protocol-specific decode stays
	// behind this closure so the Service's per-ledger hook imports no adapter
	// package.
	DiscoverContracts func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error)
	// DiscoveryAutoRatify auto-ratifies discoveries whose pricing floor holds
	// (testnet). When false, discoveries are recorded live=false and wait for a
	// human sign-off.
	DiscoveryAutoRatify bool
	// PendingRatification is the auto-ratify work-list: discovered contracts
	// (live=false, no ratification stamp) whose pricing floor is re-evaluated
	// after every ledger fold. Populated at discovery time and re-seeded from
	// gold on cold start. Single-goroutine per Service.Run, like priorState.
	PendingRatification map[string]struct{}
	// PricingFloorSatisfied reports whether a discovered contract's pricing
	// dependency is satisfiable from the folded state: its folded config names an
	// oracle AND that oracle is adapter-owned/curated, so its prices will fold.
	// Auto-ratification never flips a contract live before this holds — a pool
	// that goes live with an unpriced oracle serves null valuations (the
	// CCTYPOKC… incident). Protocol-specific, so it is a closure built in the
	// composition root like DiscoverContracts. nil when discovery is unwired.
	PricingFloorSatisfied func(state *bindings.LedgerState, contractID string) bool
	// RegisterOwned feeds discovered/ratified contract IDs into the adapter's
	// owned set so the projector's OwnsContract filter folds their contract_data.
	// Ownership is deliberately granted at DISCOVERY (pre-fold), not ratification:
	// the pool's bootstrap Sets must fold for the pricing floor to ever be
	// evaluable. Owned-but-pending contracts are folded, never served — the
	// resolver and event routing only see ratified (live=true) contracts.
	RegisterOwned func(ids ...string)
	// RegisterOwnedAssets feeds a pool's reserve-asset contract IDs into the
	// adapter's registered-asset set (lidapters#8) so the projector folds each
	// reserve token's own contract_data on the SAC/SEP-41 decode path. nil when
	// the adapter does not support asset-metadata decode.
	RegisterOwnedAssets func(ids ...string)
}

type Registry struct {
	byAdapterID map[string]*AdapterRegistration
	all         []*AdapterRegistration
}

func NewRegistry(cfg config.RelayRegistryConfig, pool *pgxpool.Pool, networkPassphrase string) (*Registry, error) {
	r := &Registry{
		byAdapterID: map[string]*AdapterRegistration{},
		all:         make([]*AdapterRegistration, 0, 1),
	}

	if cfg.Blend.Enabled {
		v2Hashes := make(map[string]struct{}, len(cfg.Blend.V2WasmHashes))
		for _, hash := range cfg.Blend.V2WasmHashes {
			if h := strings.TrimSpace(hash); h != "" {
				v2Hashes[h] = struct{}{}
			}
		}
		contractIDs := make(map[string]struct{}, len(cfg.Blend.ContractIDs))
		for _, contractRef := range cfg.Blend.ContractIDs {
			if id := strings.TrimSpace(contractRef.ID); id != "" {
				contractIDs[id] = struct{}{}
			}
		}

		adapter, err := blend.New(blend.Config{
			AdapterID:      cfg.Blend.AdapterID,
			Protocol:       cfg.Blend.ProtocolID,
			AllowUnknownV2: cfg.Blend.AllowUnknownV2,
			V2WasmHashes:   v2Hashes,
			// Whole-strategy selection, once, at construction: paranoid (empty /
			// default) keeps the stateless reference reducer; incremental opts
			// into lidapters' persistent-builder fold (byte-identical output,
			// enforced by lidapters' parity gate). An unknown value errors here,
			// at startup, not mid-fold.
			StateMode: blend.StateMode(strings.TrimSpace(cfg.Blend.StateFoldStrategy)),
		})
		if err != nil {
			return nil, fmt.Errorf("create blend adapter: %w", err)
		}

		// Seed the adapter's owned-contract set from the configured pools so the
		// in-process projector's OwnsContract filter folds their contract_data.
		// Ownership is adapter-side; the relay's projector edge feeds discovered
		// pools — here, the config-time set.
		for contractID := range contractIDs {
			adapter.RegisterContracts(contractID)
		}

		// Mark each configured price oracle as owned as well. The projector folds
		// contract_data only for owned contracts, and a reserve's USD price is now
		// read from its oracle's stored entries, so an unowned oracle would have its
		// price changes filtered out before decode and reserves would never get a
		// price. Oracles are seeded statically here, from the first ledger of the
		// fold, rather than the moment a pool's config reveals its oracle address: a
		// pool's config and its oracle's price can both land in the same ledger, and a
		// registration done mid-fold could miss a price change ordered ahead of the
		// config it was waiting on. The canonical deploy's oracle is known up front,
		// so static registration is both simpler and deterministic.
		for _, oracleRef := range cfg.Blend.OracleContracts {
			if id := strings.TrimSpace(oracleRef.ID); id != "" {
				adapter.RegisterContracts(id)
			}
		}

		// Register each configured Reflector price feed. On mainnet the pools'
		// oracles (above) are aggregator VIEW contracts that never write a price;
		// the on-ledger writes live in the feed contracts, decoded on a dedicated
		// Reflector path in the adapter (round entries + the feed instance's asset
		// list). Static up-front registration for the same ordering reason as
		// oracles: a feed's round can land in the fold's very first ledger.
		for _, feedRef := range cfg.Blend.PriceFeeds {
			if id := strings.TrimSpace(feedRef.ID); id != "" {
				adapter.RegisterPriceFeeds(id)
			}
		}

		// Mark each configured backstop contract as owned too. A pool's
		// PoolBalance/UserBalance entries (the pool-level backstop total and
		// per-user backstop positions) live on the BACKSTOP contract's own
		// contract_data, not the pool's — so, same as oracles, an unowned
		// backstop contract means the projector filters those entries out before
		// decode and both stay empty forever. Static up-front registration for
		// the same ordering reason as oracles above.
		for _, backstopRef := range cfg.Blend.BackstopContracts {
			if id := strings.TrimSpace(backstopRef.ID); id != "" {
				adapter.RegisterContracts(id)
			}
		}

		// Build the relay-owned projector around the injected adapter. The
		// projector is the pure state core; it replaces the cross-process
		// blend-state DB round-trip reader entirely — state is now folded
		// in-process from bronze raw_meta, so the cfg.Blend.StateSource reader path
		// (db / fixture_db / snapshot) is gone.
		projector := state.NewProjector(adapter, networkPassphrase)

		reg := &AdapterRegistration{
			ProtocolID:              cfg.Blend.ProtocolID,
			ProtocolDisplayName:     "Blend",
			ProtocolIndexingMode:    "event_driven",
			ProtocolHasActivityFeed: true,
			ProtocolStatus:          "supported",
			SupportedPositionTypes:  []string{"supply", "collateral", "liability", "backstop"},
			AdapterID:               cfg.Blend.AdapterID,
			ContractTypes:           []string{"pool", "backstop", "factory"},
			ContractIDs:             contractIDs,
			ContractResolver:        NewBlendContractResolver(pool, cfg.Blend.ProtocolID, contractIDs, cfg.Blend.DiscoveryRefreshInterval),
			V2WasmHashes:            v2Hashes,
			Adapter:                 adapter,
			Projector:               projector,
			FactoryContract:         map[string]struct{}{},
			DiscoveryAutoRatify:     cfg.Blend.Discovery.AutoRatify,
			PendingRatification:     map[string]struct{}{},
			RegisterOwned:           adapter.RegisterContracts,
			RegisterOwnedAssets:     adapter.RegisterAssetContracts,
		}
		// The Blend pricing floor: the pool's folded config must name an oracle
		// and that oracle must be adapter-owned (statically curated via
		// oracle_contracts / deployments.toml pins) so its prices actually fold.
		// A third-party pool's oracle is NOT curated by default — such a pool
		// stays discovered-but-pending until an operator curates its oracle
		// (config change + restart), at which point the next folded ledger
		// re-evaluates and flips it live.
		reg.PricingFloorSatisfied = func(state *bindings.LedgerState, contractID string) bool {
			if state == nil {
				return false
			}
			for _, p := range state.Pools {
				if p.ContractID != contractID {
					continue
				}
				oracle := strings.TrimSpace(p.OracleContract)
				return oracle != "" && adapter.OwnsContract(oracle)
			}
			return false
		}
		// Event-based discovery (issue #8): Blend deploys every pool through the
		// PoolFactory, and the factory's `deploy` contract event is the one signal
		// emitted on both testnet and mainnet, so per-ledger enumeration scans the
		// raw close-meta for it. The closure keeps the blend/discovery import here
		// in the composition root; the Service hook stays protocol-agnostic.
		factoryIDs := make(map[string]struct{}, len(cfg.Blend.Discovery.FactoryContracts))
		for _, factoryRef := range cfg.Blend.Discovery.FactoryContracts {
			if id := strings.TrimSpace(factoryRef.ID); id != "" {
				factoryIDs[id] = struct{}{}
			}
		}
		if len(factoryIDs) > 0 {
			reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
				pools, err := discovery.DiscoverPoolsFromLedgerCloseMeta(meta, factoryIDs)
				if err != nil {
					return nil, err
				}
				out := make([]DiscoveredContract, 0, len(pools))
				for _, p := range pools {
					out = append(out, DiscoveredContract{
						ContractID: p.PoolID,
						Kind:       "pool",
						FactoryID:  p.FactoryID,
						LedgerSeq:  p.LedgerSeq,
						TxHash:     p.TxHash,
					})
				}
				return out, nil
			}
		}
		// Seed the factory-discovery set from the configured Blend contracts.
		// Operators feed one-shot EnumeratePools output back in via the Blend
		// config's pool_contracts / contract_ids; those flow into contractIDs above
		// and are mirrored here so ContractsTracked reflects the discovered pool set.
		for contractID := range contractIDs {
			reg.FactoryContract[contractID] = struct{}{}
		}
		r.add(reg)
	}

	return r, nil
}

func (r *Registry) add(reg *AdapterRegistration) {
	r.byAdapterID[reg.AdapterID] = reg
	r.all = append(r.all, reg)
}

func (r *Registry) All() []*AdapterRegistration {
	return r.all
}

func (r *Registry) Get(adapterID string) (*AdapterRegistration, bool) {
	v, ok := r.byAdapterID[adapterID]
	return v, ok
}

// ConfigSchemas aggregates the config-table declarations of every registered
// config-stateful adapter. The relay hands them to the gold writer (kind->table
// routing) and renders the config migration from them, importing no protocol
// package.
func (r *Registry) ConfigSchemas() []bindings.ConfigTableSchema {
	var out []bindings.ConfigTableSchema
	for _, reg := range r.all {
		if reg.Projector == nil {
			continue
		}
		if cs, ok := reg.Projector.ConfigStateful(); ok {
			out = append(out, cs.ConfigSchema()...)
		}
	}
	return out
}

func (a *AdapterRegistration) ContractsTracked() int {
	if a.ContractResolver != nil {
		return a.ContractResolver.Count()
	}
	seen := map[string]struct{}{}
	for contractID := range a.ContractIDs {
		seen[contractID] = struct{}{}
	}
	for contractID := range a.FactoryContract {
		seen[contractID] = struct{}{}
	}
	return len(seen)
}

// AddPools merges enumerated pool contract IDs (the pool_contracts produced by
// EnumeratePools / the discover-pools one-shot) into the tracked contract set
// so MatchesContract returns true for newly discovered pools without a relay
// restart. It is idempotent and ignores blank IDs.
func (a *AdapterRegistration) AddPools(poolIDs []string) {
	for _, poolID := range poolIDs {
		id := strings.TrimSpace(poolID)
		if id == "" {
			continue
		}
		if a.ContractIDs == nil {
			a.ContractIDs = map[string]struct{}{}
		}
		a.ContractIDs[id] = struct{}{}
		if a.FactoryContract == nil {
			a.FactoryContract = map[string]struct{}{}
		}
		a.FactoryContract[id] = struct{}{}
	}
}

func (a *AdapterRegistration) MatchesContract(contractID string) bool {
	if _, ok := a.ContractIDs[contractID]; ok {
		return true
	}
	if a.ContractResolver != nil {
		return a.ContractResolver.Has(contractID)
	}
	return false
}

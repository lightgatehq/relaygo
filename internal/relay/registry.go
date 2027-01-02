package relay

import (
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/lidapters/aquarius"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/discovery"
	"github.com/orion/lightgate-relay/internal/lidapters/fxdao"
	"github.com/orion/lightgate-relay/internal/lidapters/soroswap"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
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

// ProtocolAdapter is the minimal lidapters surface the relay requires of
// every protocol: identity plus the pure Transform from folded state to
// gold-shaped output.
type ProtocolAdapter interface {
	ID() string
	Protocol() string
	Transform(input bindings.TransformInput) (*bindings.TransformOutput, error)
}

// AdapterRegistration is one protocol's complete wiring: identity and
// display metadata, the contract set that scopes routing and folding, the
// projector that folds its state, and the optional protocol-specific hooks
// (discovery, emission, asset registration). The engine iterates these;
// nothing outside the registry knows protocol names.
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
	ContractResolver        ContractResolver
	// AMMRewardAsset is the pinned fallback reward-token contract (the AQUA
	// SAC) for AMM reward emission when a pool's folded instance has not yet
	// named its RewardToken inside the folded window. Empty for non-AMM
	// protocols.
	AMMRewardAsset string
	// AMMShareTokens maps a pool's LP share-token contract to its pool —
	// curated deployment data (the pin file's share_token/pool pairs). The
	// relay's AMM emission needs the mapping to attribute a share-token
	// Balance tombstone (removal / write-to-zero of a holding whose balance
	// entry predates the folded window) to its pool; the adapter's own
	// instance-derived mapping only covers balances the in-window fold saw.
	AMMShareTokens map[string]string
	// ammBook is the AMM emission's cross-ledger bookkeeping (zero-balance
	// holdings synthesized from pre-window state, removed range positions,
	// the last active ledger for the window-end snapshot). Lives on the edge
	// like priorState; single-goroutine per Service.Run.
	ammBook *ammBookkeeping
	// AMMGoldTables is the registration's gold table map: the per-protocol
	// prefixed tables this protocol's AMM slices land in (aquarius_*,
	// soroswap_*). The persist collectors are protocol-parameterized — this
	// map is the routing, so a new AMM protocol never copies a collector.
	// Zero for protocols without an AMM gold surface.
	AMMGoldTables orion.AMMGoldTables
	V2WasmHashes  map[string]struct{}
	// Versions is this protocol's contract-version gate: the checked-in
	// allow-list for the protocol plus the role every watched contract is
	// bound to. The projector runs it on every ledger before decode.
	Versions *versions.Gate
	// hold is set when the gate refused this protocol: from the refused
	// ledger on, nothing of this protocol folds or reaches gold, and the
	// relay's committed cursor stays behind the refusal (see version_hold.go).
	hold *versionHold
	// holdFrontier is the persisted hold frontier loaded at startup (nil when
	// none): the last ledger this protocol folded healthily before a refusal.
	holdFrontier *int64
	// clearHoldAfter is set by a pinned re-fold that starts at or before the
	// ledger after this protocol's hold frontier: once the relay commits past
	// that frontier with the protocol healthy, the hold row is deleted (the
	// re-fold has rebuilt the held range, so there is nothing to catch up).
	clearHoldAfter *int64
	// pendingDiscoveries are this ledger's factory discoveries, recorded in
	// gold only after the protocol's fold of the ledger passes the version
	// gate (a discovery of a contract running an unapproved build is never
	// recorded).
	pendingDiscoveries []orion.DiscoveredContractWrite
	// unratified are the discovered contracts no operator has ratified:
	// pending ones and those auto_ratify made live. Their refusals exclude
	// them instead of holding the protocol.
	unratified map[string]struct{}
	// configured are the contracts the configuration names (ContractIDs as
	// registered, before any discovery adds to it). A configured contract
	// that ends up excluded is an incident: over a reserve asset the health
	// reads unhealthy, and an exclusion from before it was configured holds
	// the protocol until a re-fold readmits it (RULE.md T12).
	configured map[string]struct{}
	// startBuildRecords are the builds verified at the resume point (seeded
	// before folding); they persist with the first ledger folded.
	startBuildRecords []bindings.ConfigRecord
	// liftedExclusions tombstone, with the first ledger a pinned re-fold
	// folds, the exclusions recorded inside its range: the re-fold decides
	// them again (see liftExclusionsForRefold).
	liftedExclusions []bindings.ConfigRecord
	// readmitAt is the ledger at which a pinned re-fold decides the
	// readmission of liftedExclusions (the cursor it started below): each is
	// lifted only if the re-fold carries the contract then (it folded it, so
	// its rows are back from the exclusion ledger) and did not exclude it
	// again (RULE.md T11, amendment (c)). Until then they stay on record.
	readmitAt int64
	// readmitSeen are the lifted contracts a record of the re-fold named.
	readmitSeen map[string]bool
	// readmitKnown are the lifted contracts gold already has a record of
	// (written before the exclusion, at or before the re-fold's cursor).
	readmitKnown map[string]bool
	Adapter      ProtocolAdapter
	// Projector is the relay-owned, protocol-agnostic state core that folds each
	// ledger's bronze raw_meta into typed state via the injected adapter's
	// DecodeState. It replaces the retired cross-process DB round-trip state reader.
	Projector *state.Projector
	// priorState threads the projector's accumulator prior->next across ledgers.
	// It lives on the edge (the registration), NOT on the pure projector, and is
	// advanced once per ledger in processBundle. Single-goroutine per Service.Run,
	// so no locking is required.
	priorState *bindings.LedgerState
	// priorKeysByPair caches, per (address, pool) pair, the (asset_id,
	// position_type) keys the pair held on-chain as of the last ledger this
	// process saw it — the tombstone diff's prior basis (issue #66 Tier 2),
	// replacing the whole previousState.Users walk with an O(dirty) read.
	// Populated three ways: maintained in place by emitDirtyPositions after
	// every dirty fold (an explicit empty set when a pair holds nothing —
	// "seen and empty" is distinct from "never seen"), seeded from gold's
	// active rows at cold start / crash-resume (seedPriorPositions), and
	// rebuilt from the restored accumulator at a checkpoint restore
	// (restoreFoldCheckpointNamed). A pair absent here falls back to gold at
	// diff time when the run context trusts gold (GoldActivePositionsFetcher).
	// Lazily initialized at the fold call site; single-goroutine per
	// Service.Run, like priorState.
	priorKeysByPair map[[2]string]pairKeySet
	FactoryContract map[string]struct{}
	// DiscoverContracts scans one ledger's bronze raw_meta for this protocol's
	// factory deploy events and returns the deployed contracts. nil when discovery
	// is not configured (no factory contracts). The protocol-specific decode stays
	// behind this closure so the Service's per-ledger hook imports no adapter
	// package.
	DiscoverContracts func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error)
	// DiscoveryAutoRatify auto-ratifies discoveries whose admission floor holds
	// (testnet). When false, discoveries are recorded live=false and wait for a
	// human sign-off.
	DiscoveryAutoRatify bool
	// PendingRatification is the auto-ratify work-list: discovered contracts
	// (live=false, no ratification stamp) whose admission floor is re-evaluated
	// after every ledger fold. Populated at discovery time and re-seeded from
	// gold on cold start. Single-goroutine per Service.Run, like priorState.
	PendingRatification map[string]struct{}
	// AdmissionFloorSatisfied reports whether a discovered contract has met its
	// protocol's minimum bar for being served. Auto-ratification never flips a
	// contract live before this holds. Protocol-specific, so it is a closure
	// built in the composition root like DiscoverContracts. nil when discovery
	// is unwired.
	//
	// The bar is NOT "this contract's positions will carry a USD value", and
	// this predicate must not be read as a pricing guarantee — it was called
	// PricingFloorSatisfied until that name led a reader to conclude the AMM
	// protocols gated on priceability. They do not, and cannot: the AMM
	// adapters compute no USD value at all (they stamp price_unavailable and
	// leave it to a downstream valuation), so there is no price for a
	// pool-level admission gate to check. Even where valuation does run,
	// priceability is a per-asset, time-varying property of a pool's reserves,
	// not a stable property of the pool that a one-time ratification could
	// settle.
	//
	// What each protocol actually checks:
	//   - Blend: the pool's folded config names an oracle AND that oracle is
	//     adapter-owned/curated. This one IS a pricing precondition — an
	//     uncurated oracle means prices never fold and the pool serves null
	//     valuations (the CCTYPOKC… incident) — though satisfying it still
	//     guarantees only that prices CAN fold, not that any given reserve
	//     has one.
	//   - Aquarius: the pool's layout is one we actually understand, i.e. its
	//     instance folded AND its wasm hash is a curated lineage. This is a
	//     decode-comprehension bar, not a pricing bar.
	AdmissionFloorSatisfied func(state *bindings.LedgerState, contractID string) bool
	// RegisterOwned feeds discovered/ratified contract IDs into the adapter's
	// owned set so the projector's OwnsContract filter folds their contract_data.
	// Ownership is deliberately granted at DISCOVERY (pre-fold), not ratification:
	// the pool's bootstrap Sets must fold for the admission floor to ever be
	// evaluable. Owned-but-pending contracts are folded, never served — the
	// resolver and event routing only see ratified (live=true) contracts.
	RegisterOwned func(ids ...string)
	// RegisterOwnedAssets feeds a pool's reserve-asset contract IDs into the
	// adapter's registered-asset set (lidapters#8) so the projector folds each
	// reserve token's own contract_data on the SAC/SEP-41 decode path. nil when
	// the adapter does not support asset-metadata decode.
	RegisterOwnedAssets func(ids ...string)
}

// Registry is the protocol roster for one relay run: the adapters enabled
// in config, fully wired. It is built once at startup and read-only after.
type Registry struct {
	byAdapterID map[string]*AdapterRegistration
	all         []*AdapterRegistration
}

// NewRegistry wires every enabled protocol block in cfg into a registered
// adapter: blend (lending), aquarius and soroswap (AMM), fxdao (vaults).
// The pool is gold — resolvers read discovered_contracts through it.
func NewRegistry(cfg config.RelayRegistryConfig, pool *pgxpool.Pool, networkPassphrase string) (*Registry, error) {
	allow, err := contractversions.Embedded()
	if err != nil {
		return nil, err
	}
	return NewRegistryWithVersions(cfg, pool, networkPassphrase, allow)
}

// newGate builds one protocol's version gate from the allow-list. An enabled
// protocol with no approvals fails here, at startup.
func newGate(allow *contractversions.Allowlist, protocol string) (*versions.Gate, error) {
	policy, err := allow.Policy(protocol)
	if err != nil {
		return nil, fmt.Errorf("contract versions for %s: %w", protocol, err)
	}
	return versions.NewGate(policy)
}

// bindRole binds contract ids to a role on a gate, trimming blanks.
func bindRole(gate *versions.Gate, role versions.Role, ids ...string) error {
	return gate.Bind(role, ids...)
}

// refIDs flattens contract refs to trimmed, non-empty ids.
func refIDs(refs []config.ContractRef) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		if id := strings.TrimSpace(ref.ID); id != "" {
			out = append(out, id)
		}
	}
	return out
}

// hashSet lists an allow-list role's WASM hashes as the adapter-side lookup
// table, so the adapters' own build tables derive from the same source.
func hashSet(gate *versions.Gate, role versions.Role) map[string]struct{} {
	out := map[string]struct{}{}
	for _, a := range gate.Policy().ForRole(role) {
		if a.Hash != "" {
			out[a.Hash] = struct{}{}
		}
	}
	return out
}

// NewRegistryWithVersions is NewRegistry with an explicit allow-list (tests
// and tools; production uses the embedded one).
func NewRegistryWithVersions(cfg config.RelayRegistryConfig, pool *pgxpool.Pool, networkPassphrase string, allow *contractversions.Allowlist) (*Registry, error) {
	if err := cfg.ValidateNoVersionOverrides(); err != nil {
		return nil, err
	}
	r := &Registry{
		byAdapterID: map[string]*AdapterRegistration{},
		all:         make([]*AdapterRegistration, 0, 1),
	}

	if cfg.Blend.Enabled {
		gate, err := newGate(allow, cfg.Blend.ProtocolID)
		if err != nil {
			return nil, err
		}
		// The V2 valuation's build table is the allow-list's pool role: one
		// source of truth, no separate config list.
		v2Hashes := hashSet(gate, versions.RolePool)
		contractIDs := make(map[string]struct{}, len(cfg.Blend.ContractIDs))
		for _, contractRef := range cfg.Blend.ContractIDs {
			if id := strings.TrimSpace(contractRef.ID); id != "" {
				contractIDs[id] = struct{}{}
			}
		}

		for role, ids := range map[versions.Role][]string{
			versions.RolePool:       refIDs(cfg.Blend.ContractIDs),
			versions.RoleOracle:     refIDs(cfg.Blend.OracleContracts),
			versions.RoleOracleFeed: refIDs(cfg.Blend.PriceFeeds),
			versions.RoleBackstop:   refIDs(cfg.Blend.BackstopContracts),
			versions.RoleComet:      refIDs(cfg.Blend.CometContracts),
			versions.RoleFactory:    refIDs(cfg.Blend.Discovery.FactoryContracts),
		} {
			if err := bindRole(gate, role, ids...); err != nil {
				return nil, err
			}
		}

		adapter, err := blend.New(blend.Config{
			AdapterID:    cfg.Blend.AdapterID,
			Protocol:     cfg.Blend.ProtocolID,
			V2WasmHashes: v2Hashes,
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

		// Register each configured Comet (BToken) LP contract into the adapter's
		// DISTINCT Comet set, before the projector is built below. The fold can
		// only learn a backstop's BToken address from the backstop instance's
		// deploy write — far too late, since the projector filters contract_data
		// through ownership before decode; a Comet learned mid-fold would fold
		// from a partial history and silently mis-value every linked backstop.
		// Static up-front registration for the same ordering reason as oracles.
		// A duplicate ID across the pool/oracle/backstop sets and this set would
		// route one contract's data onto two decode paths; reject it here, at
		// startup, rather than mis-route at fold time.
		for _, cometRef := range cfg.Blend.CometContracts {
			id := strings.TrimSpace(cometRef.ID)
			if id == "" {
				continue
			}
			if adapter.OwnsContract(id) {
				return nil, fmt.Errorf("comet contract %s is already registered as a pool, oracle, backstop, feed, or asset contract", id)
			}
			adapter.RegisterCometContracts(id)
		}

		// Build the relay-owned projector around the injected adapter. The
		// projector is the pure state core; it replaces the cross-process
		// blend-state DB round-trip reader entirely — state is now folded
		// in-process from bronze raw_meta, so the cfg.Blend.StateSource reader path
		// (db / fixture_db / snapshot) is gone.
		projector, err := state.NewProjector(adapter, gate, networkPassphrase)
		if err != nil {
			return nil, err
		}

		reg := &AdapterRegistration{
			Versions:                gate,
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
			RegisterOwnedAssets:     bindingAssets(gate, adapter.RegisterAssetContracts),
		}
		// The Blend admission floor, and the one floor that is also a genuine
		// pricing precondition: the pool's folded config must name an oracle
		// and that oracle must be adapter-owned (statically curated via
		// oracle_contracts / deployments.toml pins) so its prices actually fold.
		// A third-party pool's oracle is NOT curated by default — such a pool
		// stays discovered-but-pending until an operator curates its oracle
		// (config change + restart), at which point the next folded ledger
		// re-evaluates and flips it live.
		reg.AdmissionFloorSatisfied = func(state *bindings.LedgerState, contractID string) bool {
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

	if cfg.Aquarius.Enabled {
		gate, err := newGate(allow, cfg.Aquarius.ProtocolID)
		if err != nil {
			return nil, err
		}
		routers := make(map[string]struct{}, len(cfg.Aquarius.Routers))
		for _, routerRef := range cfg.Aquarius.Routers {
			if id := strings.TrimSpace(routerRef.ID); id != "" {
				routers[id] = struct{}{}
			}
		}
		contractIDs := make(map[string]struct{}, len(cfg.Aquarius.ContractIDs)+len(routers))
		for _, contractRef := range cfg.Aquarius.ContractIDs {
			if id := strings.TrimSpace(contractRef.ID); id != "" {
				contractIDs[id] = struct{}{}
			}
		}
		shareTokens := make(map[string]string, len(cfg.Aquarius.ShareTokens))
		for token, poolID := range cfg.Aquarius.ShareTokens {
			token, poolID = strings.TrimSpace(token), strings.TrimSpace(poolID)
			if token != "" && poolID != "" {
				shareTokens[token] = poolID
				contractIDs[token] = struct{}{}
			}
		}
		// Routers join the routed-contract set: the router-level activity
		// vocabulary (swap / deposit / withdraw / claim / add_pool /
		// config_rewards) is emitted on the ROUTER's own contract events, so
		// leaving the router out of MatchesContract would silently drop the
		// whole router half of the activity feed.
		for id := range routers {
			contractIDs[id] = struct{}{}
		}

		// Roles: routers, share tokens (the share_tokens map keys), and every
		// other curated contract is a pool. The reward asset is a token whose
		// metadata may fold, so it is bound as an asset.
		for id := range routers {
			if err := bindRole(gate, versions.RoleRouter, id); err != nil {
				return nil, err
			}
		}
		for token := range shareTokens {
			if err := bindRole(gate, versions.RoleShareToken, token); err != nil {
				return nil, err
			}
		}
		for id := range contractIDs {
			if _, isRouter := routers[id]; isRouter {
				continue
			}
			if _, isShare := shareTokens[id]; isShare {
				continue
			}
			if err := bindRole(gate, versions.RolePool, id); err != nil {
				return nil, err
			}
		}
		if asset := strings.TrimSpace(cfg.Aquarius.RewardAsset); asset != "" {
			if err := bindRole(gate, versions.RoleAsset, asset); err != nil {
				return nil, err
			}
		}
		// The pool build -> pool type table is the allow-list's pool role
		// (each approval's class), so classification and approval are one list.
		poolWasmHashes := map[string]string{}
		for _, a := range gate.Policy().ForRole(versions.RolePool) {
			if a.Hash != "" {
				poolWasmHashes[a.Hash] = a.Class
			}
		}

		adapter, err := aquarius.NewWithConfig(aquarius.Config{
			AdapterID:      cfg.Aquarius.AdapterID,
			Protocol:       cfg.Aquarius.ProtocolID,
			Routers:        routers,
			PoolWasmHashes: poolWasmHashes,
		})
		if err != nil {
			return nil, fmt.Errorf("create aquarius adapter: %w", err)
		}

		// Seed ownership from the curated contract set (pools AND share
		// tokens — LP position state rides Balance writes on the share token,
		// which must be owned before its first in-window write folds).
		for contractID := range contractIDs {
			adapter.RegisterContracts(contractID)
		}

		projector, err := state.NewProjector(adapter, gate, networkPassphrase)
		if err != nil {
			return nil, err
		}

		reg := &AdapterRegistration{
			Versions:                gate,
			ProtocolID:              cfg.Aquarius.ProtocolID,
			ProtocolDisplayName:     "Aquarius",
			ProtocolIndexingMode:    "event_driven",
			ProtocolHasActivityFeed: true,
			ProtocolStatus:          "supported",
			SupportedPositionTypes:  []string{"lp_principal", "range_principal", "unclaimed_fee"},
			AdapterID:               cfg.Aquarius.AdapterID,
			ContractTypes:           []string{"pool", "share_token", "router"},
			ContractIDs:             contractIDs,
			ContractResolver:        NewBlendContractResolver(pool, cfg.Aquarius.ProtocolID, contractIDs, cfg.Aquarius.DiscoveryRefreshInterval),
			AMMRewardAsset:          strings.TrimSpace(cfg.Aquarius.RewardAsset),
			AMMShareTokens:          shareTokens,
			AMMGoldTables: orion.AMMGoldTables{
				PoolSnapshots:     "aquarius_pool_snapshots",
				PositionSnapshots: "aquarius_position_snapshots",
				RewardSnapshots:   "aquarius_reward_snapshots",
				Activities:        "aquarius_activities",
				ConcentratedFrame: true,
			},
			Adapter:             adapter,
			Projector:           projector,
			FactoryContract:     map[string]struct{}{},
			DiscoveryAutoRatify: cfg.Aquarius.Discovery.AutoRatify,
			PendingRatification: map[string]struct{}{},
			RegisterOwned:       adapter.RegisterContracts,
			RegisterOwnedAssets: bindingAssets(gate, adapter.RegisterAssetContracts),
		}
		// A share token the adapter learns from its pool's instance (mirrored
		// into AMMShareTokens before the fold) plays the share-token role.
		gate.SetResolver(func(id string) (versions.Role, bool) {
			if _, ok := reg.AMMShareTokens[id]; ok {
				return versions.RoleShareToken, true
			}
			return "", false
		})
		// The Aquarius admission floor: the pool's instance storage has folded
		// AND its wasm hash is one of the curated lineages, so the layout the
		// fold just decoded is a layout we have actually verified.
		//
		// A decoded pool_type alone is not enough, which is why the hash is
		// checked separately. lidapters falls back to inferring pool_type
		// "volatile" for any two-token pool carrying nonzero reserves, so a
		// pool whose instance write does not expose an executable, or any pool
		// at all on a run with allow_unknown_wasm set, would decode a non-empty
		// type without anyone having confirmed what its storage layout means.
		// Admitting on that is a guess about an unaudited contract's internals;
		// this refuses it, and the pool stays discovered, recorded, and unserved
		// until its lineage is curated.
		poolWasmLineages := make(map[string]struct{}, len(poolWasmHashes))
		for hash, poolType := range poolWasmHashes {
			h := strings.ToLower(strings.TrimSpace(hash))
			if h != "" && strings.TrimSpace(poolType) != "" {
				poolWasmLineages[h] = struct{}{}
			}
		}
		reg.AdmissionFloorSatisfied = func(state *bindings.LedgerState, contractID string) bool {
			if state == nil {
				return false
			}
			for _, p := range state.AMMPools {
				if p.ContractID != contractID {
					continue
				}
				if p.PoolType == "" {
					return false
				}
				_, curated := poolWasmLineages[strings.ToLower(strings.TrimSpace(p.WasmHash))]
				return curated
			}
			return false
		}
		// Event-based discovery: Aquarius pools deploy permissionlessly
		// through the router, whose add_pool event is the one on-chain
		// enumeration signal (mirrored from the router event vocabulary).
		// Mainnet keeps hand-curated floors (auto_ratify false); testnet may
		// auto-ratify. The scan reads bronze raw close-meta only.
		if len(routers) > 0 {
			routerSet := routers
			reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
				return discoverAquariusPools(meta, routerSet)
			}
		}
		for contractID := range contractIDs {
			reg.FactoryContract[contractID] = struct{}{}
		}
		r.add(reg)
	}

	if cfg.Soroswap.Enabled {
		gate, err := newGate(allow, cfg.Soroswap.ProtocolID)
		if err != nil {
			return nil, err
		}
		factories := make(map[string]struct{}, len(cfg.Soroswap.Factories))
		for _, factoryRef := range cfg.Soroswap.Factories {
			if id := strings.TrimSpace(factoryRef.ID); id != "" {
				factories[id] = struct{}{}
			}
		}
		routers := make(map[string]struct{}, len(cfg.Soroswap.Routers))
		for _, routerRef := range cfg.Soroswap.Routers {
			if id := strings.TrimSpace(routerRef.ID); id != "" {
				routers[id] = struct{}{}
			}
		}
		pairHashes := hashSet(gate, versions.RolePool)
		pairs := make([]string, 0, len(cfg.Soroswap.ContractIDs))
		contractIDs := make(map[string]struct{}, len(cfg.Soroswap.ContractIDs)+len(factories)+len(routers))
		for _, contractRef := range cfg.Soroswap.ContractIDs {
			if id := strings.TrimSpace(contractRef.ID); id != "" {
				pairs = append(pairs, id)
				contractIDs[id] = struct{}{}
			}
		}
		// Factories and routers join the routed set so their events reach the
		// adapter's classifier (recognized non-activities / quarantine) — the
		// quarantine-don't-drop posture needs the events routed, not filtered.
		for id := range factories {
			contractIDs[id] = struct{}{}
		}
		for id := range routers {
			contractIDs[id] = struct{}{}
		}

		for role, ids := range map[versions.Role][]string{
			versions.RoleFactory: keys(factories),
			versions.RoleRouter:  keys(routers),
			versions.RolePool:    pairs,
		} {
			if err := bindRole(gate, role, ids...); err != nil {
				return nil, err
			}
		}

		adapter, err := soroswap.NewWithConfig(soroswap.Config{
			AdapterID:      cfg.Soroswap.AdapterID,
			Protocol:       cfg.Soroswap.ProtocolID,
			Factories:      factories,
			Routers:        routers,
			PairWasmHashes: pairHashes,
		})
		if err != nil {
			return nil, fmt.Errorf("create soroswap adapter: %w", err)
		}
		adapter.RegisterPairContracts(pairs...)

		// The wrapper hands DecodeState the SHORT change-variant names the
		// soroswap decoder compares against (see change_variants.go) —
		// removal and restore variants are chain truth the fold must see.
		wrapped := soroswapShortVariants{adapter}
		projector, err := state.NewProjector(wrapped, gate, networkPassphrase)
		if err != nil {
			return nil, err
		}
		// Pairs the adapter registers itself from the factory's pair registry
		// are pairs: the only contracts it owns besides the bound factories
		// and routers.
		gate.SetResolver(func(id string) (versions.Role, bool) {
			if adapter.OwnsContract(id) {
				return versions.RolePool, true
			}
			return "", false
		})

		// Each pair IS its own SEP-41 LP token: LP position state rides
		// Balance writes on the pair contract itself, so the share-token map
		// is the identity map over the pair set. Discovered pairs are added
		// by the RegisterOwned closure below (fold thread, like priorState).
		shareTokens := make(map[string]string, len(pairs))
		for _, id := range pairs {
			shareTokens[id] = id
		}

		reg := &AdapterRegistration{
			Versions:                gate,
			ProtocolID:              cfg.Soroswap.ProtocolID,
			ProtocolDisplayName:     "Soroswap",
			ProtocolIndexingMode:    "event_driven",
			ProtocolHasActivityFeed: true,
			ProtocolStatus:          "supported",
			SupportedPositionTypes:  []string{"lp_principal"},
			AdapterID:               cfg.Soroswap.AdapterID,
			ContractTypes:           []string{"pair", "factory", "router"},
			ContractIDs:             contractIDs,
			ContractResolver:        NewBlendContractResolver(pool, cfg.Soroswap.ProtocolID, contractIDs, cfg.Soroswap.DiscoveryRefreshInterval),
			AMMShareTokens:          shareTokens,
			AMMGoldTables: orion.AMMGoldTables{
				PoolSnapshots:     "soroswap_pair_snapshots",
				PositionSnapshots: "soroswap_position_snapshots",
				Activities:        "soroswap_activities",
			},
			Adapter:             wrapped,
			Projector:           projector,
			FactoryContract:     map[string]struct{}{},
			DiscoveryAutoRatify: cfg.Soroswap.Discovery.AutoRatify,
			PendingRatification: map[string]struct{}{},
			RegisterOwnedAssets: bindingAssets(gate, adapter.RegisterAssetContracts),
		}
		// Ownership registration doubles as the share-token identity-map
		// update: a discovered pair's Balance writes must attribute to the
		// pair the moment it is owned.
		reg.RegisterOwned = func(ids ...string) {
			adapter.RegisterPairContracts(ids...)
			for _, id := range ids {
				if id = strings.TrimSpace(id); id != "" {
					reg.AMMShareTokens[id] = id
				}
			}
		}
		// The Soroswap admission floor: the pair's instance storage has folded
		// (type, tokens, reserves decoded).
		//
		// This is the shape Aquarius had before its floor was tightened to also
		// require a curated wasm lineage, and it carries the same weakness: a
		// decoded pool_type can come from lidapters' inferred fallback rather
		// than from a verified layout. Left as-is deliberately rather than
		// changed alongside Aquarius — Soroswap pins its lineages as a plain
		// list rather than a hash->type map, so the equivalent check is a
		// separate decision about that config shape, not a mechanical copy.
		// Soroswap discovery does not auto-ratify on mainnet today.
		reg.AdmissionFloorSatisfied = func(state *bindings.LedgerState, contractID string) bool {
			if state == nil {
				return false
			}
			for _, p := range state.AMMPools {
				if p.ContractID == contractID {
					return p.PoolType != ""
				}
			}
			return false
		}
		// Event-based discovery: pairs deploy permissionlessly through the
		// factory, whose new_pair event is the enumeration signal. The scan
		// reads bronze raw close-meta only — never RPC, never an API.
		if len(factories) > 0 {
			factorySet := factories
			reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
				return discoverSoroswapPairs(meta, factorySet)
			}
		}
		for contractID := range contractIDs {
			reg.FactoryContract[contractID] = struct{}{}
		}
		r.add(reg)
	}

	if cfg.Fxdao.Enabled {
		gate, err := newGate(allow, cfg.Fxdao.ProtocolID)
		if err != nil {
			return nil, err
		}
		contractIDs := make(map[string]struct{}, len(cfg.Fxdao.ContractIDs))
		vaultsContracts := make(map[string]struct{}, len(cfg.Fxdao.ContractIDs))
		for _, contractRef := range cfg.Fxdao.ContractIDs {
			if id := strings.TrimSpace(contractRef.ID); id != "" {
				contractIDs[id] = struct{}{}
				vaultsContracts[id] = struct{}{}
			}
		}

		adapter, err := fxdao.NewWithConfig(fxdao.Config{
			AdapterID:       cfg.Fxdao.AdapterID,
			Protocol:        cfg.Fxdao.ProtocolID,
			VaultsContracts: vaultsContracts,
		})
		if err != nil {
			return nil, fmt.Errorf("create fxdao adapter: %w", err)
		}

		// Same short-variant wrapper as soroswap: FxDAO's 28-day-TTL vault
		// entries make archival and restore the COMMON case — the decoder
		// must see LedgerEntryRestored as a restore (live, variant preserved)
		// and only a genuine Removed as a close.
		if err := bindRole(gate, versions.RoleVault, keys(vaultsContracts)...); err != nil {
			return nil, err
		}
		wrapped := fxdaoShortVariants{adapter}
		projector, err := state.NewProjector(wrapped, gate, networkPassphrase)
		if err != nil {
			return nil, err
		}

		// FXDAO is a snapshot-only surface (has_activity_feed = false): the
		// vaults contract emits zero events by design, so there is no
		// activity vocabulary anywhere — vault state folds from
		// contract_data deltas only, and any event that DOES arrive on the
		// contract is quarantined by the adapter as an anomaly.
		r.add(&AdapterRegistration{
			Versions:                gate,
			ProtocolID:              cfg.Fxdao.ProtocolID,
			ProtocolDisplayName:     "FxDAO",
			ProtocolIndexingMode:    "storage_poll",
			ProtocolHasActivityFeed: false,
			ProtocolStatus:          "supported",
			SupportedPositionTypes:  []string{"vault"},
			AdapterID:               cfg.Fxdao.AdapterID,
			ContractTypes:           []string{"vaults"},
			ContractIDs:             contractIDs,
			ContractResolver:        NewBlendContractResolver(pool, cfg.Fxdao.ProtocolID, contractIDs, cfg.Fxdao.DiscoveryRefreshInterval),
			Adapter:                 wrapped,
			Projector:               projector,
			FactoryContract:         map[string]struct{}{},
			PendingRatification:     map[string]struct{}{},
			RegisterOwned:           adapter.RegisterContracts,
		})
	}

	return r, nil
}

// keys lists a set's members, sorted.
func keys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// bindingAssets wraps an adapter's asset registration so every registered
// token contract is also bound to the asset role on the version gate.
func bindingAssets(gate *versions.Gate, register func(ids ...string)) func(ids ...string) {
	return func(ids ...string) {
		for _, id := range ids {
			// An id already bound to another role keeps that role: its
			// instance is checked against it. Registration with the adapter
			// is unchanged either way, so the fold's output is too.
			_ = gate.Bind(versions.RoleAsset, id)
		}
		register(ids...)
	}
}

func (r *Registry) add(reg *AdapterRegistration) {
	if reg.configured == nil {
		reg.configured = make(map[string]struct{}, len(reg.ContractIDs))
		for id := range reg.ContractIDs {
			reg.configured[id] = struct{}{}
		}
	}
	r.byAdapterID[reg.AdapterID] = reg
	r.all = append(r.all, reg)
}

// replace swaps in a registration with the same adapter id (a protocol that
// caught up in a child pipeline rejoins with the child's fold state).
func (r *Registry) replace(reg *AdapterRegistration) {
	for i, cur := range r.all {
		if cur.AdapterID == reg.AdapterID {
			r.all[i] = reg
		}
	}
	r.byAdapterID[reg.AdapterID] = reg
}

// All returns the registrations in registration order; callers must not
// mutate the slice.
func (r *Registry) All() []*AdapterRegistration {
	return r.all
}

// Get looks a registration up by adapter ID.
func (r *Registry) Get(adapterID string) (*AdapterRegistration, bool) {
	v, ok := r.byAdapterID[adapterID]
	return v, ok
}

// ConfigSchemas aggregates the config-table declarations of every registered
// config-stateful adapter. The relay hands them to the gold writer (kind->table
// routing) and renders the config migration from them, importing no protocol
// package.
func (r *Registry) ConfigSchemas() []bindings.ConfigTableSchema {
	// The host's own verified-build records persist through the same engine.
	out := []bindings.ConfigTableSchema{state.BuildSchema, state.ExclusionSchema}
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

// ContractsTracked counts the contracts currently scoping this adapter —
// resolver-backed when discovery is live, otherwise the static pin sets.
// Exported to gold as protocol registration metadata.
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

// MatchesContract reports whether this adapter owns a contract: static pins
// first, then the discovery-backed resolver when one is wired.
func (a *AdapterRegistration) MatchesContract(contractID string) bool {
	if _, ok := a.ContractIDs[contractID]; ok {
		return true
	}
	if a.ContractResolver != nil {
		return a.ContractResolver.Has(contractID)
	}
	return false
}

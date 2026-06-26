package relay

import (
	"fmt"
	"strings"

	blendadapter "github.com/daccred/lidapters/adapters/blend"
	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

type ProtocolAdapter interface {
	ID() string
	Protocol() string
	Transform(input contractsv1.TransformInput) (*contractsv1.TransformOutput, error)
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
	BlendState              state.BlendStateReader
	FactoryContract         map[string]struct{}
}

type Registry struct {
	byAdapterID map[string]*AdapterRegistration
	all         []*AdapterRegistration
}

func NewRegistry(cfg config.RelayRegistryConfig, pool *pgxpool.Pool) (*Registry, error) {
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
		for _, contractID := range cfg.Blend.ContractIDs {
			if id := strings.TrimSpace(contractID); id != "" {
				contractIDs[id] = struct{}{}
			}
		}

		adapter, err := blendadapter.New(blendadapter.Config{
			AdapterID:      cfg.Blend.AdapterID,
			Protocol:       cfg.Blend.ProtocolID,
			AllowUnknownV2: cfg.Blend.AllowUnknownV2,
			V2WasmHashes:   v2Hashes,
		})
		if err != nil {
			return nil, fmt.Errorf("create blend adapter: %w", err)
		}

		var stateReader state.BlendStateReader = state.NoopBlendStateReader{}
		switch cfg.Blend.StateSource {
		case "db":
			stateReader = state.NewBlendSnapshotStateReader(pool, cfg.Blend.StateCacheTTL, cfg.Blend.StateSyncPipeline)
		case "fixture_db":
			stateReader = state.NewBlendFixtureStateReader(pool, cfg.Blend.StateCacheTTL)
		case "none":
		default:
			return nil, fmt.Errorf("unsupported blend state source: %s", cfg.Blend.StateSource)
		}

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
			ContractResolver:        NewBlendContractResolver(pool, contractIDs, cfg.Blend.DiscoveryRefreshInterval),
			V2WasmHashes:            v2Hashes,
			Adapter:                 adapter,
			BlendState:              stateReader,
			FactoryContract:         map[string]struct{}{},
		}
		// Seed the factory-discovery set from the configured Blend contracts.
		// Operators feed one-shot EnumeratePools output back in via the Blend
		// config's pool_contracts / contract_ids (D-07); those flow into
		// contractIDs above and are mirrored here so ContractsTracked reflects
		// the discovered pool set.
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

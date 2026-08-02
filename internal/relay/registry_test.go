package relay

import (
	"testing"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/config"
)

// TestOracleContractsRegisteredAsOwned proves the relay-side wire that lets a
// reserve ever receive an oracle price: an oracle listed in oracle_contracts is
// seeded into the adapter's owned set at registry build, so its contract_data
// survives the projector's OwnsContract filter and reaches the price decoder.
func TestOracleContractsRegisteredAsOwned(t *testing.T) {
	t.Parallel()

	const oracleID = "CCSXSQDUZLCRIGRWLCYK3F547PLBGSFTUVJRQCIXRO2ZDI3VIZKN3NH2"

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:         true,
			AdapterID:       "blend",
			ProtocolID:      "blend",
			ContractIDs:     config.ContractRefs("CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"),
			OracleContracts: config.ContractRefs(oracleID),
		},
	}

	// A nil pool is fine here: the resolver only touches it on discovery refresh,
	// which this ownership assertion never triggers.
	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}

	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if !owner.OwnsContract(oracleID) {
		t.Fatalf("expected oracle %s to be owned by the adapter after registration", oracleID)
	}
}

func TestPriceFeedContractsRegisteredAsOwned(t *testing.T) {
	t.Parallel()
	const feedID = "CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN"
	cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
		Enabled:    true,
		AdapterID:  "blend",
		ProtocolID: "blend",
		PriceFeeds: config.ContractRefs(feedID),
	}}
	registry, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, _ := registry.Get("blend")
	owner := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !owner.OwnsContract(feedID) {
		t.Fatalf("expected Reflector feed %s to be owned", feedID)
	}
}

// TestReserveAssetRegisteredViaRegisterOwnedAssets proves the relay-side wire
// lidapters#8 needs: RegisterOwnedAssets is populated on the registration and
// wired to the adapter's registered-asset set, so calling it (as processBundle
// does per ledger, off each pool's already-folded reserve list) makes the
// projector's OwnsContract filter fold that reserve asset's own contract_data
// on the SAC/SEP-41 decode path.
func TestReserveAssetRegisteredViaRegisterOwnedAssets(t *testing.T) {
	t.Parallel()

	const assetID = "CD27OKO3KMPQRSV4QCUQYGI5MF2LXZYJMGPR4YD7OY5OM5YZHEEEJIB3"

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:     true,
			AdapterID:   "blend",
			ProtocolID:  "blend",
			ContractIDs: config.ContractRefs("CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"),
		},
	}

	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}
	if registration.RegisterOwnedAssets == nil {
		t.Fatal("expected RegisterOwnedAssets to be wired on the registration")
	}

	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if owner.OwnsContract(assetID) {
		t.Fatalf("asset %s should not be owned before registration", assetID)
	}

	registration.RegisterOwnedAssets(assetID)

	if !owner.OwnsContract(assetID) {
		t.Fatalf("expected asset %s to be owned by the adapter after RegisterOwnedAssets", assetID)
	}
}

// TestBackstopContractsRegisteredAsOwned is the backstop twin of
// TestOracleContractsRegisteredAsOwned: a backstop contract listed in
// backstop_contracts must be seeded into the adapter's owned set at registry
// build, or its PoolBalance/UserBalance contract_data never survives the
// projector's OwnsContract filter and the pool-level backstop total (and
// per-user backstop positions) stay empty forever.
func TestBackstopContractsRegisteredAsOwned(t *testing.T) {
	t.Parallel()

	const backstopID = "CAYHGTDRE5KVG6XOEMPWFSTTK2IUF3QXTVCNC4D4YZ6SKBMGORC2UHRA"

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:           true,
			AdapterID:         "blend",
			ProtocolID:        "blend",
			ContractIDs:       config.ContractRefs("CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"),
			BackstopContracts: config.ContractRefs(backstopID),
		},
	}

	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}

	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if !owner.OwnsContract(backstopID) {
		t.Fatalf("expected backstop %s to be owned by the adapter after registration", backstopID)
	}
}

func TestContractsTrackedCountsUniqueContracts(t *testing.T) {
	t.Parallel()

	reg := &AdapterRegistration{
		ContractIDs: map[string]struct{}{
			"C1": {},
			"C2": {},
		},
		FactoryContract: map[string]struct{}{
			"C2": {},
			"C3": {},
		},
	}

	if got := reg.ContractsTracked(); got != 3 {
		t.Fatalf("expected 3 tracked contracts, got %d", got)
	}
}

func TestMatchesContractUsesDiscoveredResolver(t *testing.T) {
	t.Parallel()

	reg := &AdapterRegistration{
		ContractIDs: map[string]struct{}{
			"STATIC": {},
		},
		ContractResolver: &BlendContractResolver{
			staticIDs: map[string]struct{}{
				"STATIC": {},
			},
			discovered: map[string]struct{}{
				"DISCOVERED": {},
			},
		},
	}

	if !reg.MatchesContract("STATIC") {
		t.Fatal("expected static contract to match")
	}
	if !reg.MatchesContract("DISCOVERED") {
		t.Fatal("expected discovered contract to match")
	}
	if reg.MatchesContract("UNKNOWN") {
		t.Fatal("did not expect unknown contract to match")
	}
	if got := reg.ContractsTracked(); got != 2 {
		t.Fatalf("expected 2 tracked contracts with resolver, got %d", got)
	}
}

// TestDiscoveryWiringFromConfig proves the discovery config surface reaches the
// registration: configured factory contracts produce a non-nil per-ledger
// DiscoverContracts hook, the auto-ratify knob is carried, and RegisterOwned
// feeds ratified IDs into the adapter's owned set (the projector's OwnsContract
// filter). An empty factory list leaves discovery disabled.
func TestDiscoveryWiringFromConfig(t *testing.T) {
	t.Parallel()

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:    true,
			AdapterID:  "blend",
			ProtocolID: "blend",
			Discovery: config.RelayDiscoveryConfig{
				FactoryContracts: config.ContractRefs("CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"),
				AutoRatify:       true,
			},
		},
	}

	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}
	if registration.DiscoverContracts == nil {
		t.Fatal("expected DiscoverContracts to be wired when factory_contracts is set")
	}
	if !registration.DiscoveryAutoRatify {
		t.Fatal("expected DiscoveryAutoRatify to carry the auto_ratify knob")
	}
	if registration.RegisterOwned == nil {
		t.Fatal("expected RegisterOwned to be captured from the adapter")
	}

	const poolID = "CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"
	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if owner.OwnsContract(poolID) {
		t.Fatal("pool should not be owned before registration")
	}
	registration.RegisterOwned(poolID)
	if !owner.OwnsContract(poolID) {
		t.Fatal("expected RegisterOwned to feed the adapter's owned set")
	}

	// No factory contracts -> discovery disabled.
	cfg.Blend.Discovery = config.RelayDiscoveryConfig{}
	reg2, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry (no discovery): %v", err)
	}
	registration2, _ := reg2.Get("blend")
	if registration2.DiscoverContracts != nil {
		t.Fatal("expected DiscoverContracts to stay nil without factory_contracts")
	}
}

// TestPricingFloorSatisfied proves the auto-ratify gate's floor semantics: a
// discovered pool is ratifiable ONLY when its folded config names an oracle AND
// that oracle is adapter-owned/curated. Anything less (no state, unknown pool,
// empty oracle_ref, uncurated oracle) keeps it pending.
func TestPricingFloorSatisfied(t *testing.T) {
	t.Parallel()

	const (
		poolID   = "CCTYPOKCVTKGP4OYJH4OKP7DI5Z2FH6KRLHKS67BAIMCQSHEE4YXCZCV"
		oracleID = "CDDLN5C4AU6JLNA74S6BY6YLWUCCDUEL5LJKBAWACV4Q36AFKHOWRMLV"
	)

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:    true,
			AdapterID:  "blend",
			ProtocolID: "blend",
			Discovery: config.RelayDiscoveryConfig{
				FactoryContracts: config.ContractRefs("CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"),
				AutoRatify:       true,
			},
		},
	}
	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, _ := reg.Get("blend")
	if registration.PricingFloorSatisfied == nil {
		t.Fatal("expected PricingFloorSatisfied to be wired")
	}

	if registration.PricingFloorSatisfied(nil, poolID) {
		t.Fatal("nil state must not satisfy the floor")
	}
	if registration.PricingFloorSatisfied(&bindings.LedgerState{}, poolID) {
		t.Fatal("a pool absent from state must not satisfy the floor")
	}
	// Config folded but oracle_ref empty (the tombstoned/undecoded shape).
	state := &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: poolID, OracleContract: ""}}}
	if registration.PricingFloorSatisfied(state, poolID) {
		t.Fatal("an empty oracle_ref must not satisfy the floor")
	}
	// Oracle named but not curated (the CCTYPOKC… incident shape).
	state.Pools[0].OracleContract = oracleID
	if registration.PricingFloorSatisfied(state, poolID) {
		t.Fatal("an uncurated oracle must not satisfy the floor")
	}
	// Operator curates the oracle -> the same state now satisfies the floor.
	registration.RegisterOwned(oracleID)
	if !registration.PricingFloorSatisfied(state, poolID) {
		t.Fatal("a named, curated oracle must satisfy the floor")
	}
}

func TestCometContractsRegisteredAsOwned(t *testing.T) {
	t.Parallel()

	const cometID = "CAS3FL6TLZKDGGSISDBWGGPXT3NRR4DYTZD7YOD3HMYO6LTJUVGRVEAM"

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:        true,
			AdapterID:      "blend",
			ProtocolID:     "blend",
			ContractIDs:    config.ContractRefs("CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"),
			CometContracts: config.ContractRefs(cometID),
		},
	}

	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}

	// The Comet is owned from construction — before the projector's first
	// filtering pass — so a reserve/supply write in the fold's first ledger is
	// never filtered out ahead of decode (V1-09 D-02).
	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if !owner.OwnsContract(cometID) {
		t.Fatalf("expected comet %s to be owned by the adapter after registration", cometID)
	}
}

func TestCometContractDuplicateRejected(t *testing.T) {
	t.Parallel()

	const sharedID = "CAS3FL6TLZKDGGSISDBWGGPXT3NRR4DYTZD7YOD3HMYO6LTJUVGRVEAM"

	// The same contract ID as a pool AND a Comet would route one contract's
	// data onto two decode paths; construction must reject it, not mis-route.
	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:        true,
			AdapterID:      "blend",
			ProtocolID:     "blend",
			ContractIDs:    config.ContractRefs(sharedID),
			CometContracts: config.ContractRefs(sharedID),
		},
	}
	if _, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015"); err == nil {
		t.Fatal("a contract registered as both pool and comet must fail registry construction")
	}

	// A duplicate inside the comet list itself is equally ambiguous.
	cfg.Blend.ContractIDs = nil
	cfg.Blend.CometContracts = config.ContractRefs(sharedID, sharedID)
	if _, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015"); err == nil {
		t.Fatal("a duplicate comet contract must fail registry construction")
	}
}

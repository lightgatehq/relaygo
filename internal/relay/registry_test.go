package relay

import (
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/store/orion"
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
	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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
	registry, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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

	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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

	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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

	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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
	reg2, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
	if err != nil {
		t.Fatalf("new registry (no discovery): %v", err)
	}
	registration2, _ := reg2.Get("blend")
	if registration2.DiscoverContracts != nil {
		t.Fatal("expected DiscoverContracts to stay nil without factory_contracts")
	}
}

// TestAdmissionFloorSatisfied proves the auto-ratify gate's floor semantics: a
// discovered pool is ratifiable ONLY when its folded config names an oracle AND
// that oracle is adapter-owned/curated. Anything less (no state, unknown pool,
// empty oracle_ref, uncurated oracle) keeps it pending.
func TestAdmissionFloorSatisfied(t *testing.T) {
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
	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, _ := reg.Get("blend")
	if registration.AdmissionFloorSatisfied == nil {
		t.Fatal("expected AdmissionFloorSatisfied to be wired")
	}

	if registration.AdmissionFloorSatisfied(nil, poolID) {
		t.Fatal("nil state must not satisfy the floor")
	}
	if registration.AdmissionFloorSatisfied(&bindings.LedgerState{}, poolID) {
		t.Fatal("a pool absent from state must not satisfy the floor")
	}
	// Config folded but oracle_ref empty (the tombstoned/undecoded shape).
	state := &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: poolID, OracleContract: ""}}}
	if registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("an empty oracle_ref must not satisfy the floor")
	}
	// Oracle named but not curated (the CCTYPOKC… incident shape).
	state.Pools[0].OracleContract = oracleID
	if registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("an uncurated oracle must not satisfy the floor")
	}
	// Operator curates the oracle -> the same state now satisfies the floor.
	registration.RegisterOwned(oracleID)
	if !registration.AdmissionFloorSatisfied(state, poolID) {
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

	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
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
	if _, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist()); err == nil {
		t.Fatal("a contract registered as both pool and comet must fail registry construction")
	}

	// A duplicate inside the comet list itself is equally ambiguous.
	cfg.Blend.ContractIDs = nil
	cfg.Blend.CometContracts = config.ContractRefs(sharedID, sharedID)
	if _, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist()); err == nil {
		t.Fatal("a duplicate comet contract must fail registry construction")
	}
}

// TestRegistryRegistersTwoProtocols proves the registry is no longer
// single-protocol: with Blend and Aquarius both enabled it carries two
// registrations with independent metadata, adapters, and contract sets.
func TestRegistryRegistersTwoProtocols(t *testing.T) {
	t.Parallel()

	const (
		blendPool    = "CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"
		aquaRouter   = "CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"
		aquaPool     = "CBBMQBNHB2FYVZYV7VNHOJHUMTFJLR4PUMRVQYNW6RHIKZO2NQMIBUCV"
		aquaShareTok = "CBOHAVUYKQD4C7FIVXEDJCVLUZYUO6RN3VIKEDOTIJGDDV3QN33Y4T4D"
	)

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:     true,
			AdapterID:   "blend",
			ProtocolID:  "blend",
			ContractIDs: config.ContractRefs(blendPool),
		},
		Aquarius: config.RelayAquariusConfig{
			Enabled:     true,
			AdapterID:   "aquarius",
			ProtocolID:  "aquarius",
			Routers:     config.ContractRefs(aquaRouter),
			ContractIDs: config.ContractRefs(aquaPool, aquaShareTok),
		},
	}

	registry, err := NewRegistryWithVersions(cfg, nil, "Public Global Stellar Network ; September 2015", cvtest.Allowlist())
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	if got := len(registry.All()); got != 2 {
		t.Fatalf("expected 2 registrations, got %d", got)
	}

	blendReg, ok := registry.Get("blend")
	if !ok {
		t.Fatal("expected a blend registration")
	}
	aqReg, ok := registry.Get("aquarius")
	if !ok {
		t.Fatal("expected an aquarius registration")
	}

	if aqReg.ProtocolID != "aquarius" || aqReg.ProtocolDisplayName != "Aquarius" {
		t.Fatalf("aquarius metadata wrong: %q / %q", aqReg.ProtocolID, aqReg.ProtocolDisplayName)
	}
	if !aqReg.ProtocolHasActivityFeed {
		t.Fatal("aquarius must register HasActivityFeed=true")
	}
	if aqReg.ProtocolIndexingMode != "event_driven" || aqReg.ProtocolStatus != "supported" {
		t.Fatalf("aquarius indexing metadata wrong: %q / %q", aqReg.ProtocolIndexingMode, aqReg.ProtocolStatus)
	}
	if aqReg.Projector == nil {
		t.Fatal("aquarius registration must carry a projector")
	}
	if aqReg.DiscoverContracts == nil {
		t.Fatal("aquarius discovery closure must be wired when a router is configured")
	}

	// Both the router and the statically pinned contracts (pool + share
	// token) must be owned so the projector folds their contract_data.
	owner, ok := aqReg.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("aquarius adapter does not expose OwnsContract")
	}
	for _, id := range []string{aquaRouter, aquaPool, aquaShareTok} {
		if !owner.OwnsContract(id) {
			t.Fatalf("expected aquarius adapter to own %s", id)
		}
	}
	if !aqReg.MatchesContract(aquaPool) {
		t.Fatal("aquarius registration must match its pinned pool for event routing")
	}
	if blendReg.MatchesContract(aquaPool) {
		t.Fatal("blend registration must not match aquarius contracts")
	}

	// The resolver seam is an interface now — both protocols use the shared
	// DB-backed resolver without the registration naming a concrete type.
	var _ ContractResolver = aqReg.ContractResolver
	var _ ContractResolver = blendReg.ContractResolver
}

// TestRegistryRegistersSoroswapAndFxdao pins the two v2 registrations built
// on the genericized seams: Soroswap (an AMM whose pairs are their own LP
// tokens, activity feed under exact on-chain names) and FXDAO (snapshot-only:
// has_activity_feed=false is the registration-level contract that no fxdao
// activity row can ever exist — there is no feed table and no vocabulary).
func TestRegistryRegistersSoroswapAndFxdao(t *testing.T) {
	t.Parallel()

	const (
		ssFactory = "CA4HEQTL2WPEUYKYKCDOHCDNIV4QHNJ7EL4J4NQ6VADP7SYHVRYZ7AW2"
		ssRouter  = "CAG5LRYQ5JVEUI5TEID72EYOVX44TTUJT5BQR2J6J77FH65PCCFAJDDH"
		ssPair    = "CDLMAKG5TSJA6FGP7LLC2FKJRQW6DQYMEPP6FURFVULDEQMP3PRZ4ISI"
		fxVaults  = "CCUN4RXU5VNDHSF4S4RKV4ZJYMX2YWKOH6L4AKEKVNVDQ7HY5QIAO4UB"
	)

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend"},
		Soroswap: config.RelaySoroswapConfig{
			Enabled:     true,
			AdapterID:   "soroswap",
			ProtocolID:  "soroswap",
			Factories:   config.ContractRefs(ssFactory),
			Routers:     config.ContractRefs(ssRouter),
			ContractIDs: config.ContractRefs(ssPair),
		},
		Fxdao: config.RelayFxdaoConfig{
			Enabled:     true,
			AdapterID:   "fxdao",
			ProtocolID:  "fxdao",
			ContractIDs: config.ContractRefs(fxVaults),
		},
	}

	registry, err := NewRegistryWithVersions(cfg, nil, "Public Global Stellar Network ; September 2015", cvtest.Allowlist())
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	if got := len(registry.All()); got != 3 {
		t.Fatalf("expected 3 registrations, got %d", got)
	}

	ss, ok := registry.Get("soroswap")
	if !ok {
		t.Fatal("expected a soroswap registration")
	}
	if !ss.ProtocolHasActivityFeed {
		t.Fatal("soroswap must register HasActivityFeed=true")
	}
	if ss.ProtocolDisplayName != "Soroswap" || ss.ProtocolIndexingMode != "event_driven" {
		t.Fatalf("soroswap metadata wrong: %q / %q", ss.ProtocolDisplayName, ss.ProtocolIndexingMode)
	}
	if ss.DiscoverContracts == nil {
		t.Fatal("soroswap discovery closure must be wired when a factory is configured")
	}
	if ss.AMMGoldTables.PoolSnapshots != "soroswap_pair_snapshots" ||
		ss.AMMGoldTables.PositionSnapshots != "soroswap_position_snapshots" ||
		ss.AMMGoldTables.Activities != "soroswap_activities" {
		t.Fatalf("soroswap gold table map wrong: %+v", ss.AMMGoldTables)
	}
	if ss.AMMGoldTables.RewardSnapshots != "" || ss.AMMGoldTables.ConcentratedFrame {
		t.Fatalf("soroswap has no reward machinery and no tick frame: %+v", ss.AMMGoldTables)
	}
	// The pair is its own LP share token, and a discovered pair must join
	// the identity map the moment it is owned.
	if ss.AMMShareTokens[ssPair] != ssPair {
		t.Fatalf("curated pair must map to itself as share token, got %q", ss.AMMShareTokens[ssPair])
	}
	const discovered = "CAM7DY53G63XA4AJRS24Z6VFYAFSSF76C3RZ45BE5YU3FQS5255OOABP"
	ss.RegisterOwned(discovered)
	if ss.AMMShareTokens[discovered] != discovered {
		t.Fatal("RegisterOwned must extend the pair share-token identity map")
	}
	ssOwner, ok := ss.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("soroswap adapter does not expose OwnsContract")
	}
	for _, id := range []string{ssFactory, ssRouter, ssPair, discovered} {
		if !ssOwner.OwnsContract(id) {
			t.Fatalf("expected soroswap adapter to own %s", id)
		}
	}

	fx, ok := registry.Get("fxdao")
	if !ok {
		t.Fatal("expected an fxdao registration")
	}
	if fx.ProtocolHasActivityFeed {
		t.Fatal("fxdao must register HasActivityFeed=false — snapshot-only surface, zero events by design")
	}
	if fx.ProtocolDisplayName != "FxDAO" || fx.ProtocolIndexingMode != "storage_poll" {
		t.Fatalf("fxdao metadata wrong: %q / %q", fx.ProtocolDisplayName, fx.ProtocolIndexingMode)
	}
	if fx.AMMGoldTables != (orion.AMMGoldTables{}) {
		t.Fatalf("fxdao has no AMM gold surface, got %+v", fx.AMMGoldTables)
	}
	fxOwner, ok := fx.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("fxdao adapter does not expose OwnsContract")
	}
	if !fxOwner.OwnsContract(fxVaults) {
		t.Fatalf("expected fxdao adapter to own %s", fxVaults)
	}
}

// TestAquariusAdmissionFloorRequiresCuratedLineage is the Aquarius counterpart
// of the Blend floor test above, which for a long time was the only shape the
// gate had coverage for.
//
// The case that matters is a pool that decodes perfectly cleanly and still must
// not be admitted. lidapters infers pool_type "volatile" for any two-token pool
// carrying reserves, so a permissionlessly deployed pool running an unaudited
// wasm produces a complete-looking AMMPool with a non-empty type. Admitting on
// that alone is a guess about a contract whose storage layout nobody verified,
// and it is exactly the guess the old floor made.
func TestAquariusAdmissionFloorRequiresCuratedLineage(t *testing.T) {
	t.Parallel()

	const (
		poolID      = "CC642QYWXXR2HUZDNJ6KYN5LV5JFPFPT4Q6YNKLZLYEFWZZZ5SJYLA5G"
		curatedHash = "ae0da5a84b15805c5c7931ac567a8d1b34be3f26b483993d9ff80cb2c3de9852"
		unknownHash = "0badc0ffee0badc0ffee0badc0ffee0badc0ffee0badc0ffee0badc0ffee0bad"
	)

	cfg := config.RelayRegistryConfig{
		Aquarius: config.RelayAquariusConfig{
			Enabled:    true,
			AdapterID:  "aquarius",
			ProtocolID: "aquarius",
			Routers:    config.ContractRefs("CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"),
			Discovery:  config.RelayDiscoveryConfig{AutoRatify: true},
		},
	}
	allow := contractversions.FromAllowances(map[string][]versions.Allowance{"aquarius": {
		{Role: versions.RolePool, Hash: curatedHash, Class: "constant_product", Evidence: "test"},
	}})
	reg, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", allow)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	registration, _ := reg.Get("aquarius")
	if registration.AdmissionFloorSatisfied == nil {
		t.Fatal("expected AdmissionFloorSatisfied to be wired")
	}

	if registration.AdmissionFloorSatisfied(nil, poolID) {
		t.Fatal("nil state must not satisfy the floor")
	}
	if registration.AdmissionFloorSatisfied(&bindings.LedgerState{}, poolID) {
		t.Fatal("a pool absent from state must not satisfy the floor")
	}

	// Decodes cleanly, cannot be vouched for: the inferred "volatile" type with
	// no executable exposed at all. This is the regression the test exists for.
	state := &bindings.LedgerState{AMMPools: []bindings.AMMPoolState{{
		ContractID: poolID,
		PoolType:   "volatile",
		WasmHash:   "",
	}}}
	if registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("an inferred pool_type with no wasm hash must not satisfy the floor")
	}

	// Same, but with a hash that is simply not one we curated.
	state.AMMPools[0].WasmHash = unknownHash
	if registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("an uncurated wasm lineage must not satisfy the floor")
	}

	// A curated lineage whose instance has not folded yet is still not ready.
	state.AMMPools[0].WasmHash = curatedHash
	state.AMMPools[0].PoolType = ""
	if registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("an unfolded instance must not satisfy the floor")
	}

	// Both halves present: decoded, and a lineage we verified.
	state.AMMPools[0].PoolType = "constant_product"
	if !registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("a folded instance on a curated lineage must satisfy the floor")
	}
	// Hash comparison is case-insensitive: on-chain hex casing must not decide
	// whether a pool is served.
	state.AMMPools[0].WasmHash = strings.ToUpper(curatedHash)
	if !registration.AdmissionFloorSatisfied(state, poolID) {
		t.Fatal("wasm hash matching must be case-insensitive")
	}
}

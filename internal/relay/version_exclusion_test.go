package relay

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
	"gopkg.in/yaml.v3"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// Item 1. A refusal that is one pool's alone must exclude that pool,
// visibly, and never hold Blend. The real Blend adapter, the checked-in
// allow-list and real Blend storage writes: a pool's reserve list is its
// ResList entry, and a Stellar Asset Contract's transfer is a write to its
// storage.

// resListEntry is a Blend pool's ResList: its reserve assets, in order.
func resListEntry(t *testing.T, pool xdr.Hash, assets ...xdr.Hash) xdr.LedgerEntry {
	t.Helper()
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(pool))
	if err != nil {
		t.Fatal(err)
	}
	vec := xdr.ScVec{}
	for _, a := range assets {
		aa, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(a))
		if err != nil {
			t.Fatal(err)
		}
		vec = append(vec, xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &aa})
	}
	vp := &vec
	sym := xdr.ScSymbol("ResList")
	return xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   addr,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &vp},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}
}

func hashOf(t *testing.T, contract string) xdr.Hash {
	t.Helper()
	return realCase{contract: contract}.hash(t)
}

// exclusionRun is a real Blend registry with two configured pools (A, B)
// and factory discovery without auto-ratify, over a scripted range.
type exclusionRun struct {
	*enforcementRun
	poolA, poolB, found, sac, approvedSAC string
}

func newExclusionRun(t *testing.T, script func(e *exclusionRun) map[int64][]ledgerChange, from, to int64) *exclusionRun {
	t.Helper()
	e := &exclusionRun{
		poolA:       realCases[0].contract,
		poolB:       seededContract(t, 0xb1),
		found:       seededContract(t, 0xb2),
		sac:         seededContract(t, 0x5a), // a SAC no allowance names
		approvedSAC: blendReserveSACs[0],
	}
	cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
		ContractIDs: config.ContractRefs(e.poolA, e.poolB),
		Discovery:   config.RelayDiscoveryConfig{AutoRatify: false}}}
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatal(err)
	}
	byLedger := ledgerScript{}
	for seq, w := range script(e) {
		byLedger[seq] = map[string][]ledgerChange{"all": w}
	}
	e.enforcementRun = newEnforcementRun(t, nil, bundlesFor(t, from, to, byLedger))
	e.svc.Registry, e.svc.Router = registry, NewRouter(registry)
	return e
}

func (e *exclusionRun) pool(t *testing.T, id string, assets ...string) []ledgerChange {
	t.Helper()
	hs := make([]xdr.Hash, len(assets))
	for i, a := range assets {
		hs[i] = hashOf(t, a)
	}
	return []ledgerChange{
		{entry: instanceEntry(t, hashOf(t, id), realCases[0].build), created: true},
		{entry: resListEntry(t, hashOf(t, id), hs...), created: true},
	}
}

func (e *exclusionRun) relist(t *testing.T, id string, assets ...string) ledgerChange {
	hs := make([]xdr.Hash, len(assets))
	for i, a := range assets {
		hs[i] = hashOf(t, a)
	}
	return ledgerChange{entry: resListEntry(t, hashOf(t, id), hs...)}
}

func (e *exclusionRun) sacInstance(t *testing.T, id string) ledgerChange {
	return ledgerChange{entry: instanceEntry(t, hashOf(t, id), versions.StellarAsset)}
}

func (e *exclusionRun) write(t *testing.T, id string) ledgerChange {
	return ledgerChange{entry: storageEntry(t, hashOf(t, id), "Pos")}
}

func (e *exclusionRun) discover(t *testing.T, ledger int64, id string) {
	t.Helper()
	if err := e.svc.applyDiscoveries(context.Background(), ledger, map[string][]DiscoveredContract{
		"blend": {{ContractID: id, Kind: "pool", FactoryID: "CFACTORY", LedgerSeq: ledger}},
	}); err != nil {
		t.Fatal(err)
	}
}

func (e *exclusionRun) excluded(t *testing.T) map[string]string {
	t.Helper()
	reg, _ := e.svc.Registry.Get("blend")
	if reg.priorState == nil {
		return nil
	}
	return reg.priorState.Excluded
}

func (e *exclusionRun) requireExcluded(t *testing.T, want ...string) {
	t.Helper()
	got := e.excluded(t)
	if len(got) != len(want) {
		t.Fatalf("excluded = %v, want exactly %v", got, want)
	}
	for _, id := range want {
		if _, ok := got[id]; !ok {
			t.Fatalf("excluded = %v, want %s among them", got, id)
		}
	}
	snap := e.svc.Health.Snapshot()
	for _, id := range want {
		if _, ok := snap.ExcludedContracts["blend"][id]; !ok {
			t.Fatalf("health excluded_contracts = %v, missing %s", snap.ExcludedContracts, id)
		}
	}
}

func (e *exclusionRun) exclusionRows() map[int64][]string {
	out := map[int64][]string{}
	for _, lp := range *e.persisted {
		for _, c := range lp.ConfigRecords {
			if c.Kind == state.ExclusionKind {
				out[lp.LedgerSeq] = append(out[lp.LedgerSeq], strings.TrimPrefix(c.EntityKey, "blend|"))
			}
		}
	}
	return out
}

// A discovered pool, never ratified, lists an unnamed SAC as its reserve.
// The SAC's next transfer refuses (missing build without an endpoint,
// unknown with one). The pool and the SAC are excluded; Blend is not held,
// and the configured pools keep folding. The exclusion persists with the
// ledger, and a restart hydrates it: the next transfer is not refused again.
func TestRealBlendUnratifiedPoolWithUnnamedReserveIsExcluded(t *testing.T) {
	for _, withEndpoint := range []bool{false, true} {
		withEndpoint := withEndpoint
		t.Run(map[bool]string{false: "no_endpoint", true: "endpoint"}[withEndpoint], func(t *testing.T) {
			t.Parallel()
			script := func(e *exclusionRun) map[int64][]ledgerChange {
				s := map[int64][]ledgerChange{}
				s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
				s[11] = append(e.pool(t, e.found, e.sac), e.sacInstance(t, e.approvedSAC))
				s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA), e.write(t, e.poolB)}
				s[13] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA)}
				return s
			}
			e := newExclusionRun(t, script, 10, 13)
			if withEndpoint {
				e.svc.BuildSeeder = sacSeeder{e.sac}
			}
			e.fold(t, 10, 10)
			e.discover(t, 11, e.found)
			e.fold(t, 11, 13)
			requireFolding(t, e.enforcementRun, "blend")
			e.requireExcluded(t, e.found, e.sac)
			if got := e.exclusionRows()[12]; len(got) != 2 {
				t.Fatalf("exclusion records at 12 = %v, want the pool and the SAC", e.exclusionRows())
			}
			if got := e.buildRows("blend"); len(got[12]) != 0 && !withEndpoint {
				t.Fatalf("builds recorded at 12: %v", got[12])
			}

			// Restart at 13: the exclusion comes back from gold.
			var records []bindings.ConfigRecord
			for _, lp := range *e.persisted {
				records = append(records, lp.ConfigRecords...)
			}
			r2 := newExclusionRun(t, func(e2 *exclusionRun) map[int64][]ledgerChange {
				return map[int64][]ledgerChange{14: {e2.write(t, e2.sac), e2.write(t, e2.poolA)}}
			}, 13, 14)
			r2.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return records, nil }
			if err := r2.svc.seedConfigState(context.Background(), 13); err != nil {
				t.Fatal(err)
			}
			r2.discover(t, 13, r2.found)
			r2.fold(t, 14, 14)
			if reg, _ := r2.svc.Registry.Get("blend"); reg.hold != nil {
				t.Fatalf("held after the restart: %v", reg.hold.Refusal)
			}
			r2.requireExcluded(t, r2.found, r2.sac)
			if got := r2.exclusionRows(); len(got) != 0 {
				t.Fatalf("restart re-excluded: %v", got)
			}
		})
	}
}

// A ninth reserve on a live, configured pool: pool A's ResList gains an
// unnamed SAC. Its next transfer refuses as unknown (the endpoint reads it as
// a Stellar Asset Contract no allowance names). Pool A and the SAC are
// excluded; pool B keeps folding and Blend is not held.
func TestRealBlendNinthReserveOnALivePoolExcludesThatPool(t *testing.T) {
	t.Parallel()
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
		s[11] = []ledgerChange{e.relist(t, e.poolA, e.approvedSAC, e.sac), e.sacInstance(t, e.approvedSAC)}
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA), e.write(t, e.poolB), e.write(t, e.approvedSAC)}
		s[13] = []ledgerChange{e.write(t, e.poolB)}
		return s
	}
	e := newExclusionRun(t, script, 10, 13)
	e.svc.BuildSeeder = sacSeeder{e.sac}
	e.fold(t, 10, 13)
	requireFolding(t, e.enforcementRun, "blend")
	e.requireExcluded(t, e.poolA, e.sac)
	if got := e.exclusionRows()[12]; len(got) != 2 {
		t.Fatalf("exclusion records at 12 = %v", e.exclusionRows())
	}
}

// The pool's own refusal: a discovered, unratified pool deployed with a
// build the list does not approve is excluded, not a hold. A configured
// pool upgraded to such a build still holds Blend: that refusal is Blend's.
func TestRealBlendUnratifiedPoolUnknownBuildIsExcludedConfiguredHolds(t *testing.T) {
	t.Parallel()
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = e.pool(t, e.poolA, e.approvedSAC)
		s[11] = []ledgerChange{{entry: instanceEntry(t, hashOf(t, e.found), buildUnknown), created: true}}
		s[12] = []ledgerChange{e.write(t, e.poolA), e.write(t, e.found)}
		s[13] = []ledgerChange{{entry: instanceEntry(t, hashOf(t, e.poolA), buildUnknown)}}
		return s
	}
	e := newExclusionRun(t, script, 10, 13)
	e.fold(t, 10, 10)
	e.discover(t, 11, e.found)
	e.fold(t, 11, 12)
	requireFolding(t, e.enforcementRun, "blend")
	e.requireExcluded(t, e.found)
	e.fold(t, 13, 13)
	requireHeld(t, e.enforcementRun, "blend", versions.ReasonUnknown, 13)
}

// sacSeeder reads the given contracts as Stellar Asset Contracts.
type sacSeeder struct{ sac string }

func (s sacSeeder) SeedBuilds(_ context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	out := versions.Builds{}
	for _, id := range contracts {
		if id == s.sac {
			out[id] = bindings.ContractBuild{Executable: versions.StellarAsset, Ledger: 1}
		}
	}
	return out, nil
}

// allowlistApproving is the checked-in list plus a per-token Stellar Asset
// Contract approval of sac in Blend's asset role: the reviewed release that
// approves an excluded pool's reserve.
func allowlistApproving(t *testing.T, sac string) *contractversions.Allowlist {
	t.Helper()
	raw, err := os.ReadFile("../contractversions/allowlist.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	protocols := doc["protocols"].(map[string]any)
	protocols["blend"] = append(protocols["blend"].([]any), map[string]any{
		"role": "asset", "stellar_asset": true, "contract": sac,
		"name": "test SAC", "evidence": "test approval",
	})
	out, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	allow, err := contractversions.Parse(out)
	if err != nil {
		t.Fatal(err)
	}
	return allow
}

// resolveConfig resolves records written by successive runs to the gold
// table they reach: last write per (entity_key, ledger).
func resolveConfig(runs ...[]orion.LedgerPersist) []bindings.ConfigRecord {
	type k struct {
		key    string
		ledger uint32
	}
	byKey := map[k]bindings.ConfigRecord{}
	var order []k
	for _, run := range runs {
		for _, lp := range run {
			for _, c := range lp.ConfigRecords {
				kk := k{c.EntityKey, c.Ledger}
				if _, ok := byKey[kk]; !ok {
					order = append(order, kk)
				}
				byKey[kk] = c
			}
		}
	}
	out := make([]bindings.ConfigRecord, 0, len(order))
	for _, kk := range order {
		out = append(out, byKey[kk])
	}
	return out
}

// Backfill after approval: the ninth reserve excluded pool A at 12. A
// release approves the SAC; a pinned re-fold from 11 lifts the exclusion
// (a tombstone at its own ledger), folds pool A's writes at 12 and 13 under
// the new list, and a restart after it hydrates no exclusion. Without the
// lift the stale record at 12 would exclude pool A again at the restart.
func TestRealBlendExcludedPoolBackfilledByPinnedRefoldAfterApproval(t *testing.T) {
	t.Parallel()
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
		s[11] = []ledgerChange{e.relist(t, e.poolA, e.approvedSAC, e.sac), e.sacInstance(t, e.approvedSAC)}
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA), e.write(t, e.poolB)}
		s[13] = []ledgerChange{e.write(t, e.poolA)}
		return s
	}
	first := newExclusionRun(t, script, 10, 13)
	first.svc.BuildSeeder = sacSeeder{first.sac}
	first.fold(t, 10, 13)
	first.requireExcluded(t, first.poolA, first.sac)

	gold := resolveConfig(*first.persisted)
	refold := newExclusionRun(t, script, 10, 13)
	approved, err := NewRegistryWithVersions(config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
		ContractIDs: config.ContractRefs(refold.poolA, refold.poolB)}}, nil, network.TestNetworkPassphrase, allowlistApproving(t, refold.sac))
	if err != nil {
		t.Fatal(err)
	}
	refold.svc.Registry, refold.svc.Router = approved, NewRouter(approved)
	refold.svc.BuildSeeder = sacSeeder{refold.sac}
	refold.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return gold, nil }
	if err := refold.svc.adoptHoldsForPinnedRefold(context.Background(), 11); err != nil {
		t.Fatal(err)
	}
	if err := refold.svc.seedConfigState(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	refold.fold(t, 11, 13)
	requireFolding(t, refold.enforcementRun, "blend")
	if got := refold.excluded(t); len(got) != 0 {
		t.Fatalf("re-fold under the approving list excluded %v", got)
	}
	var tomb int
	for _, lp := range *refold.persisted {
		for _, c := range lp.ConfigRecords {
			if c.Kind == state.ExclusionKind && c.Removed && c.Ledger == 12 {
				tomb++
			}
		}
	}
	if tomb != 2 {
		t.Fatalf("tombstones at 12 = %d, want the pool and the SAC", tomb)
	}

	after := resolveConfig(*first.persisted, *refold.persisted)
	restart := newExclusionRun(t, script, 13, 13)
	restart.svc.Registry, restart.svc.Router = approved, NewRouter(approved)
	restart.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return after, nil }
	if ex, err := restart.svc.storedExclusionsAsOf(context.Background(), "blend", nil, 13); err != nil || len(ex) != 0 {
		t.Fatalf("exclusions in force after the backfill = %v (%v), want none", ex, err)
	}
}

// Shared contracts keep the protocol hold: a refusal in any role but a
// pool's (unratified), its share token's, or a reserve asset's holds,
// whatever the discovery state of the contract.
func TestExclusionNeverForSharedContracts(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{AMMShareTokens: map[string]string{}}
	reg.markUnratified("C1")
	prior := &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: "P", Reserves: []contracts.ReserveState{{AssetID: "C1"}}}}}
	for _, role := range []versions.Role{versions.RoleRoot, versions.RoleFactory, versions.RoleRouter, versions.RoleManager,
		versions.RoleStake, versions.RoleVault, versions.RoleOracle, versions.RoleOracleFeed, versions.RoleBackstop, versions.RoleComet} {
		for _, reason := range []versions.Reason{versions.ReasonUnknown, versions.ReasonWrongRole, versions.ReasonMissing} {
			if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "C1", Role: role, Reason: reason}); got != nil {
				t.Fatalf("role %s reason %s excluded %v; a shared contract holds", role, reason, got)
			}
		}
	}
	// A ratified (or configured) pool's own build holds.
	if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "P", Role: versions.RolePool, Reason: versions.ReasonUnknown}); got != nil {
		t.Fatalf("configured pool excluded: %v", got)
	}
	// A reserve's missing build holds while a configured pool lists it.
	if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "C1", Role: versions.RoleAsset, Reason: versions.ReasonMissing}); got != nil {
		t.Fatalf("missing build of a configured pool's reserve excluded: %v", got)
	}
}

// A contract bound to a role that the adapter does not own (a factory, a
// router, a backstop the config names) is still gated: an upgrade of it to
// an unknown build holds its protocol, though the adapter never decodes it.
func TestRealAdaptersBoundUnownedContractsAreGated(t *testing.T) {
	t.Parallel()
	cfg := realRegistryConfig()
	cfg.Blend.Discovery.FactoryContracts = config.ContractRefs(seededContract(t, 0xfa))
	cfg.Blend.BackstopContracts = config.ContractRefs(seededContract(t, 0xfb))
	cfg.Soroswap.Factories = config.ContractRefs(seededContract(t, 0xfc))
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatal(err)
	}
	tested := 0
	for _, reg := range registry.All() {
		if reg.Versions == nil {
			continue
		}
		for _, id := range reg.Versions.Bound() {
			if owner, ok := reg.Adapter.(interface{ OwnsContract(string) bool }); ok && owner.OwnsContract(id) {
				continue
			}
			reg, id := reg, id
			tested++
			t.Run(reg.AdapterID+"_"+id[:8], func(t *testing.T) {
				t.Parallel()
				fresh, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
				if err != nil {
					t.Fatal(err)
				}
				byLedger := ledgerScript{10: {"all": {{entry: instanceEntry(t, hashOf(t, id), buildUnknown)}}}}
				r := newEnforcementRun(t, nil, bundlesFor(t, 10, 10, byLedger))
				r.svc.Registry, r.svc.Router = fresh, NewRouter(fresh)
				r.fold(t, 10, 10)
				requireHeld(t, r, reg.AdapterID, versions.ReasonUnknown, 10)
			})
		}
	}
	// The adapters own their backstops, routers and pair factories; Blend's
	// pool factory is bound without being owned.
	if tested == 0 {
		t.Fatal("no bound, unowned contract found; the fixture binds Blend's pool factory")
	}
}

// A restored reserve build the list no longer approves: pool A folded with
// a SAC reserve under a release that approved it; the next release revokes
// the approval. At the restart the restored SAC build refuses (the restored
// state's reserve assets are bound before the check), and pool A and the SAC
// are excluded from the first ledger folded. Blend is not held and pool B
// folds on.
func TestRealBlendRevokedReserveAtRestartExcludesItsPool(t *testing.T) {
	t.Parallel()
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC, e.sac), e.pool(t, e.poolB, e.approvedSAC)...)
		// Pool A's reserve configs: what gold restores its reserves from.
		s[10] = append(s[10], resConfigEntry(t, e.poolA, e.approvedSAC, 0), resConfigEntry(t, e.poolA, e.sac, 1), resConfigEntry(t, e.poolB, e.approvedSAC, 0))
		s[11] = []ledgerChange{e.sacInstance(t, e.approvedSAC), e.sacInstance(t, e.sac)}
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA)}
		// Nothing touches pool A or the SAC after the restart: the code in
		// place is judged at start, not at its next write.
		s[13] = []ledgerChange{e.write(t, e.poolB)}
		return s
	}
	first := newExclusionRun(t, script, 10, 12)
	approving, err := NewRegistryWithVersions(config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
		ContractIDs: config.ContractRefs(first.poolA, first.poolB)}}, nil, network.TestNetworkPassphrase, allowlistApproving(t, first.sac))
	if err != nil {
		t.Fatal(err)
	}
	first.svc.Registry, first.svc.Router = approving, NewRouter(approving)
	first.fold(t, 10, 12)
	requireFolding(t, first.enforcementRun, "blend")
	if len(first.excluded(t)) != 0 {
		t.Fatalf("excluded under the approving release: %v", first.excluded(t))
	}

	gold := resolveConfig(*first.persisted)
	restart := newExclusionRun(t, script, 13, 13)
	restart.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return gold, nil }
	if err := restart.svc.seedConfigState(context.Background(), 12); err != nil {
		t.Fatal(err)
	}
	restart.fold(t, 13, 13)
	requireFolding(t, restart.enforcementRun, "blend")
	restart.requireExcluded(t, restart.poolA, restart.sac)
	if got := restart.exclusionRows()[13]; len(got) != 2 {
		t.Fatalf("exclusion records at 13 = %v, want the pool and the SAC", restart.exclusionRows())
	}
}

// resConfigEntry is a Blend pool's ResConfig(asset) entry.
func resConfigEntry(t *testing.T, pool, asset string, index uint32) ledgerChange {
	t.Helper()
	poolAddr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(hashOf(t, pool)))
	if err != nil {
		t.Fatal(err)
	}
	assetAddr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(hashOf(t, asset)))
	if err != nil {
		t.Fatal(err)
	}
	sym := xdr.ScSymbol("ResConfig")
	keyVec := xdr.ScVec{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}, {Type: xdr.ScValTypeScvAddress, Address: &assetAddr}}
	kv := &keyVec
	u32 := func(v uint32) xdr.ScVal { x := xdr.Uint32(v); return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &x} }
	sym2 := func(n string) xdr.ScVal {
		x := xdr.ScSymbol(n)
		return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &x}
	}
	enabled := true
	m := xdr.ScMap{
		{Key: sym2("decimals"), Val: u32(7)},
		{Key: sym2("enabled"), Val: xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &enabled}},
		{Key: sym2("index"), Val: u32(index)},
	}
	mp := &m
	return ledgerChange{created: true, entry: xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   poolAddr,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &kv},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &mp},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}}
}

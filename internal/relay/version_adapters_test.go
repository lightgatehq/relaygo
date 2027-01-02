package relay

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// The gate tests below run the real adapters (blend, aquarius, soroswap,
// fxdao) as the registry builds them from config, against the checked-in
// allow-list. Each protocol watches one real contract running a build the
// list approves for that contract's role.

type realCase struct {
	protocol string
	contract string
	build    string // an approved build for the contract's role
}

var realCases = []realCase{
	{"blend", "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS", "a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e"},
	{"aquarius", "CBBMQBNHB2FYVZYV7VNHOJHUMTFJLR4PUMRVQYNW6RHIKZO2NQMIBUCV", "12fca5a7a96577273b6d4184cf9c984036cda0e8f0594747e7b2933dced37ee6"},
	{"soroswap", "CDLMAKG5TSJA6FGP7LLC2FKJRQW6DQYMEPP6FURFVULDEQMP3PRZ4ISI", "18051456816b66f12e773a56f77c5794fac1b1fb7ab6e22d4fad5a412770f73e"},
	{"fxdao", "CCUN4RXU5VNDHSF4S4RKV4ZJYMX2YWKOH6L4AKEKVNVDQ7HY5QIAO4UB", "0245bac3d0ada657e247346273316c22b106c113f2085dbbc2c46faa0c28d498"},
}

func (c realCase) hash(t *testing.T) xdr.Hash {
	t.Helper()
	raw, err := strkey.Decode(strkey.VersionByteContract, c.contract)
	if err != nil {
		t.Fatal(err)
	}
	var h xdr.Hash
	copy(h[:], raw)
	return h
}

func (c realCase) instance(t *testing.T, build string) ledgerChange {
	return ledgerChange{entry: instanceEntry(t, c.hash(t), build)}
}

func (c realCase) write(t *testing.T) ledgerChange {
	return ledgerChange{entry: storageEntry(t, c.hash(t), "Pos")}
}

func realRegistryConfig() config.RelayRegistryConfig {
	return config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
			ContractIDs: config.ContractRefs(realCases[0].contract)},
		Aquarius: config.RelayAquariusConfig{Enabled: true, AdapterID: "aquarius", ProtocolID: "aquarius",
			Routers:     config.ContractRefs("CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"),
			ContractIDs: config.ContractRefs(realCases[1].contract)},
		Soroswap: config.RelaySoroswapConfig{Enabled: true, AdapterID: "soroswap", ProtocolID: "soroswap",
			ContractIDs: config.ContractRefs(realCases[2].contract)},
		Fxdao: config.RelayFxdaoConfig{Enabled: true, AdapterID: "fxdao", ProtocolID: "fxdao",
			ContractIDs: config.ContractRefs(realCases[3].contract)},
	}
}

func newRealRun(t *testing.T, script map[int64][]ledgerChange, from, to int64) *enforcementRun {
	t.Helper()
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewRegistryWithVersions(realRegistryConfig(), nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	byLedger := ledgerScript{}
	for seq, writes := range script {
		byLedger[seq] = map[string][]ledgerChange{"all": writes}
	}
	r := newEnforcementRun(t, nil, bundlesFor(t, from, to, byLedger))
	r.svc.Registry = registry
	r.svc.Router = NewRouter(registry)
	return r
}

// buildRows lists, per ledger, the verified-build records persisted for
// protocol.
func (r *enforcementRun) buildRows(protocol string) map[int64][]string {
	out := map[int64][]string{}
	for _, lp := range *r.persisted {
		for _, c := range lp.ConfigRecords {
			if c.Kind == state.BuildKind && strings.HasPrefix(c.EntityKey, protocol+"|") {
				out[lp.LedgerSeq] = append(out[lp.LedgerSeq], c.EntityKey)
			}
		}
	}
	return out
}

// adapterWrites lists the ledgers at which protocol buffered any gold write.
func (r *enforcementRun) adapterWrites(protocol string) []int64 {
	var out []int64
	for _, lp := range *r.persisted {
		for _, w := range lp.Writes {
			if w.AdapterID == protocol {
				out = append(out, lp.LedgerSeq)
				break
			}
		}
	}
	return out
}

func requireHeld(t *testing.T, r *enforcementRun, protocol string, reason versions.Reason, ledger int64) {
	t.Helper()
	reg, ok := r.svc.Registry.Get(protocol)
	if !ok {
		t.Fatalf("no registration %s", protocol)
	}
	if reg.hold == nil {
		t.Fatalf("%s: not held, want %s at %d", protocol, reason, ledger)
	}
	if reg.hold.Refusal.Reason != reason || reg.hold.Ledger != ledger {
		t.Fatalf("%s: held %s at %d, want %s at %d", protocol, reg.hold.Refusal.Reason, reg.hold.Ledger, reason, ledger)
	}
}

func requireFolding(t *testing.T, r *enforcementRun, protocol string) {
	t.Helper()
	reg, _ := r.svc.Registry.Get(protocol)
	if reg.hold != nil {
		t.Fatalf("%s: held: %v", protocol, reg.hold.Refusal)
	}
}

// Item 1: a write to a watched contract whose instance the relay has never
// seen is refused, for every role: there is no verified build to check it
// against. The other protocols, whose instances arrive in the same ledger,
// fold.
func TestRealAdaptersWriteWithoutVerifiedBuildRefuses(t *testing.T) {
	t.Parallel()
	for i, held := range realCases {
		held := held
		i := i
		t.Run(held.protocol, func(t *testing.T) {
			t.Parallel()
			var writes []ledgerChange
			for j, c := range realCases {
				if j != i {
					writes = append(writes, c.instance(t, c.build))
				}
				writes = append(writes, c.write(t))
			}
			r := newRealRun(t, map[int64][]ledgerChange{10: writes, 11: {held.write(t)}}, 10, 11)
			r.fold(t, 10, 11)
			requireHeld(t, r, held.protocol, versions.ReasonMissing, 10)
			if got := r.adapterWrites(held.protocol); len(got) != 0 {
				t.Fatalf("held protocol buffered gold at %v", got)
			}
			if got := r.holdWrites(held.protocol); !equalLedgers(got, []int64{9}) {
				t.Fatalf("hold frontier writes = %v, want [9]", got)
			}
			for j, c := range realCases {
				if j == i {
					continue
				}
				requireFolding(t, r, c.protocol)
				if got := r.buildRows(c.protocol)[10]; len(got) != 1 {
					t.Fatalf("%s: verified build not persisted at its instance ledger: %v", c.protocol, r.buildRows(c.protocol))
				}
			}
		})
	}
}

// An instance write running an approved build verifies the data writes of
// the same ledger and of every later ledger; one running a build the list
// does not approve for the role refuses as unknown.
func TestRealAdaptersInstanceBuildDecides(t *testing.T) {
	t.Parallel()
	for _, c := range realCases {
		c := c
		t.Run(c.protocol, func(t *testing.T) {
			t.Parallel()
			r := newRealRun(t, map[int64][]ledgerChange{
				10: {c.instance(t, c.build), c.write(t)},
				11: {c.write(t)},
				12: {c.instance(t, buildUnknown), c.write(t)},
			}, 10, 12)
			r.fold(t, 10, 12)
			requireHeld(t, r, c.protocol, versions.ReasonUnknown, 12)
			if got := r.buildRows(c.protocol); len(got[10]) != 1 || len(got) != 1 {
				t.Fatalf("build rows = %v, want one at 10", got)
			}
		})
	}
}

// Restart: verified builds are read back from relay_contract_builds and
// verify the next ledger's writes; a persisted build the list no longer
// approves refuses on hydrate.
func TestRealAdaptersHydratedBuilds(t *testing.T) {
	t.Parallel()
	for _, c := range realCases {
		c := c
		for _, approved := range []bool{true, false} {
			approved := approved
			name := c.protocol + "/approved"
			if !approved {
				name = c.protocol + "/revoked"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := newRealRun(t, map[int64][]ledgerChange{21: {c.write(t)}}, 20, 21)
				build := c.build
				if !approved {
					build = buildUnknown
				}
				recs := state.BuildRecords(c.protocol, nil, versions.Builds{c.contract: {Executable: build, Ledger: 5}}, 5)
				r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return recs, nil }
				if err := r.svc.seedConfigState(context.Background(), 20); err != nil {
					t.Fatalf("seed: %v", err)
				}
				r.fold(t, 21, 21)
				if approved {
					requireFolding(t, r, c.protocol)
					return
				}
				// Held from the first ledger after the resume cursor.
				requireHeld(t, r, c.protocol, versions.ReasonUnknown, 21)
				if got := r.holdWrites(c.protocol); !equalLedgers(got, []int64{20}) {
					t.Fatalf("hold frontier writes = %v, want [20]", got)
				}
				if got := r.adapterWrites(c.protocol); len(got) != 0 {
					t.Fatalf("revoked protocol buffered gold at %v", got)
				}
			})
		}
	}
}

// Chunked replay: a child starts from the fold checkpoint of the previous
// chunk. The verified builds ride the checkpoint, so the child verifies the
// first writes of its range without seeing the instances again.
func TestRealAdaptersCheckpointCarriesBuilds(t *testing.T) {
	t.Parallel()
	var first []ledgerChange
	for _, c := range realCases {
		first = append(first, c.instance(t, c.build), c.write(t))
	}
	parent := newRealRun(t, map[int64][]ledgerChange{10: first}, 10, 10)
	parent.fold(t, 10, 10)
	cps, err := parent.svc.buildFoldCheckpoints(10)
	if err != nil {
		t.Fatal(err)
	}
	var second []ledgerChange
	for _, c := range realCases {
		second = append(second, c.write(t))
	}
	child := newRealRun(t, map[int64][]ledgerChange{11: second}, 11, 11)
	child.svc.loadFoldCheckpointsFn = func(context.Context, string, int64) ([]orion.LoadedFoldCheckpoint, error) {
		var out []orion.LoadedFoldCheckpoint
		for _, cp := range cps {
			out = append(out, orion.LoadedFoldCheckpoint{CursorName: "main", AdapterID: cp.AdapterID, LedgerSeq: cp.LedgerSeq,
				StateVersion: cp.StateVersion, ConfigFingerprint: cp.ConfigFingerprint, StateJSON: cp.StateJSON, StateChecksum: cp.StateChecksum})
		}
		return out, nil
	}
	if ledger, ok, err := child.svc.restoreFoldCheckpoint(context.Background(), 10); err != nil || !ok || ledger != 10 {
		t.Fatalf("restore = %d %v %v", ledger, ok, err)
	}
	child.fold(t, 11, 11)
	for _, c := range realCases {
		requireFolding(t, child, c.protocol)
	}
}

// FxDAO gate: the vault contract is bound to the vault role. A vault build
// is accepted only as a vault; a pool build on the vault refuses, and the
// SAC executable refuses (no per-token allowance names the vault).
func TestRealAdaptersFxDAOGate(t *testing.T) {
	t.Parallel()
	fx := realCases[3]
	r := newRealRun(t, nil, 1, 1)
	reg, ok := r.svc.Registry.Get("fxdao")
	if !ok || reg.Versions == nil {
		t.Fatal("fxdao registration has no version gate")
	}
	if role, _ := reg.Versions.RoleOf(fx.contract); role != versions.RoleVault {
		t.Fatalf("fxdao contract bound as %q, want vault", role)
	}
	check := func(build string) versions.Reason {
		err := reg.Versions.Check(fx.contract, versions.Executable(build), 66_000_000)
		if err == nil {
			return ""
		}
		var refused *versions.RefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("check %s: %v", build, err)
		}
		return refused.Reason
	}
	if got := check(fx.build); got != "" {
		t.Fatalf("approved vault build refused: %s", got)
	}
	if got := check(realCases[2].build); got == "" {
		t.Fatal("a soroswap pair build on the fxdao vault was accepted")
	}
	if got := check(versions.StellarAsset); got == "" {
		t.Fatal("the SAC executable on the fxdao vault was accepted")
	}
	if got := check(buildUnknown); got != versions.ReasonUnknown {
		t.Fatalf("unknown build: %s, want unknown_version", got)
	}
}

// Every configured, registered or discovered contract of the real registry
// is bound to its role, and nothing else is bound: the gate checks each
// contract's build against the approvals for that role only.
func TestRealAdaptersRoleBindings(t *testing.T) {
	t.Parallel()
	const (
		blendOracle   = "CD74A3C54EKUVEGUC6WNTUPOTHB624WFKXN3IYTFJGX3EHXDXHCYMXXR"
		blendFeed     = "CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN"
		blendBackstop = "CAYHGTDRE5KVG6XOEMPWFSTTK2IUF3QXTVCNC4D4YZ6SKBMGORC2UHRA"
		blendComet    = "CAS3FL6TLZKDGGSISDBWGGPXT3NRR4DYTZD7YOD3HMYO6LTJUVGRVEAM"
		blendFactory  = "CCZD6ESMOGMPWH2KRO4O7RGTAPGTUPFWFQBELQSS7ZUK63V3TZWETGAG"
		reserveSAC    = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"
		aquaRouter    = "CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"
		aquaShare     = "CBOHAVUYKQD4C7FIVXEDJCVLUZYUO6RN3VIKEDOTIJGDDV3QN33Y4T4D"
		ssFactory     = "CA4HEQTL2WPEUYKYKCDOHCDNIV4QHNJ7EL4J4NQ6VADP7SYHVRYZ7AW2"
		ssRouter      = "CAG5LRYQ5JVEUI5TEID72EYOVX44TTUJT5BQR2J6J77FH65PCCFAJDDH"
		ssDiscovered  = "CAM7DY53G63XA4AJRS24Z6VFYAFSSF76C3RZ45BE5YU3FQS5255OOABP"
		blendFound    = "CD27OKO3KMPQRSV4QCUQYGI5MF2LXZYJMGPR4YD7OY5OM5YZHEEEJIB3"
		stranger      = "CBHE2Q3PZTX6RUVAEZSS6QJWDGVSDCMUOUL6QRTKVB3AXSTMH6EDKSZC"
	)
	cfg := realRegistryConfig()
	cfg.Blend.OracleContracts = config.ContractRefs(blendOracle)
	cfg.Blend.PriceFeeds = config.ContractRefs(blendFeed)
	cfg.Blend.BackstopContracts = config.ContractRefs(blendBackstop)
	cfg.Blend.CometContracts = config.ContractRefs(blendComet)
	cfg.Blend.Discovery.FactoryContracts = config.ContractRefs(blendFactory)
	cfg.Aquarius.ShareTokens = map[string]string{aquaShare: realCases[1].contract}
	cfg.Soroswap.Factories = config.ContractRefs(ssFactory)
	cfg.Soroswap.Routers = config.ContractRefs(ssRouter)
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	get := func(id string) *AdapterRegistration {
		r, ok := registry.Get(id)
		if !ok {
			t.Fatalf("no %s registration", id)
		}
		return r
	}
	blendReg, aqua, ss, fx := get("blend"), get("aquarius"), get("soroswap"), get("fxdao")

	// Registered and discovered at run time.
	blendReg.RegisterOwnedAssets(reserveSAC)
	if err := bindDiscovered(blendReg, []string{blendFound}); err != nil {
		t.Fatal(err)
	}
	// A share token learnt from a pool's instance (resolved, not bound).
	learnt := seededContract(t, 0xa7)
	aqua.AMMShareTokens[learnt] = realCases[1].contract
	ss.RegisterOwned(ssDiscovered)

	want := []struct {
		reg      *AdapterRegistration
		contract string
		role     versions.Role
	}{
		{blendReg, realCases[0].contract, versions.RolePool},
		{blendReg, blendOracle, versions.RoleOracle},
		{blendReg, blendFeed, versions.RoleOracleFeed},
		{blendReg, blendBackstop, versions.RoleBackstop},
		{blendReg, blendComet, versions.RoleComet},
		{blendReg, blendFactory, versions.RoleFactory},
		{blendReg, blendFound, versions.RolePool},
		{aqua, realCases[1].contract, versions.RolePool},
		{aqua, aquaRouter, versions.RoleRouter},
		{aqua, aquaShare, versions.RoleShareToken},
		{aqua, learnt, versions.RoleShareToken},
		{ss, realCases[2].contract, versions.RolePool},
		{ss, ssFactory, versions.RoleFactory},
		{ss, ssDiscovered, versions.RolePool},
		{fx, realCases[3].contract, versions.RoleVault},
	}
	for _, w := range want {
		if got, ok := w.reg.Versions.RoleOf(w.contract); !ok || got != w.role {
			t.Errorf("%s %s bound as %q (%v), want %q", w.reg.ProtocolID, w.contract, got, ok, w.role)
		}
	}
	for _, reg := range []*AdapterRegistration{blendReg, aqua, ss, fx} {
		if got, ok := reg.Versions.RoleOf(stranger); ok {
			t.Errorf("%s: an unconfigured contract is bound as %q", reg.ProtocolID, got)
		}
	}
	// RULE.md A1: WATCHED contracts are not bound; the relay does not check
	// them (the incident job does).
	for _, w := range []struct {
		reg *AdapterRegistration
		id  string
	}{{blendReg, reserveSAC}, {ss, ssRouter}} {
		if got, ok := w.reg.Versions.RoleOf(w.id); ok {
			t.Errorf("%s: watched %s is bound as %q", w.reg.ProtocolID, w.id, got)
		}
	}
	if err := blendReg.Versions.Check(blendFeed, versions.Executable(realCases[0].build), 66_000_000); err == nil {
		t.Error("a pool build on the price feed was accepted")
	}
}

func seededContract(t *testing.T, seed byte) string {
	t.Helper()
	id, err := strkey.Encode(strkey.VersionByteContract, []byte{seed, 31: seed})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

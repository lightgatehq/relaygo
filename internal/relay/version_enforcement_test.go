package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// Contract-version enforcement through the relay's real fold path: real
// close-meta with real contract-instance writes, the real projector and
// version gate, processBundlePre, the hold, and the catch-up on resume. The
// adapters are scripted (one position row per ledger that writes the watched
// contract), so the assertions are about WHAT the relay writes and when, not
// about protocol math.

const (
	buildApproved  = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	buildApproved2 = "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2"
	buildOtherRole = "b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0"
	buildUnknown   = "dead0000dead0000dead0000dead0000dead0000dead0000dead0000dead0000"
)

// protocolCase is one protocol's watched contract role and a role whose
// approved build must not pass for it.
type protocolCase struct {
	protocol  string
	role      versions.Role
	otherRole versions.Role
	seed      byte
}

var enforcementCases = []protocolCase{
	{protocol: "blend", role: versions.RolePool, otherRole: versions.RoleOracle, seed: 0x11},
	{protocol: "aquarius", role: versions.RolePool, otherRole: versions.RoleRouter, seed: 0x22},
	{protocol: "soroswap", role: versions.RolePool, otherRole: versions.RoleFactory, seed: 0x33},
	{protocol: "fxdao", role: versions.RoleVault, otherRole: versions.RoleOracle, seed: 0x44},
}

func (pc protocolCase) contract(t *testing.T) string {
	t.Helper()
	return strkeyContract(t, xdr.Hash{pc.seed})
}

// allowances approves buildApproved (and buildApproved2) for the watched role
// and buildOtherRole for the other role only.
func (pc protocolCase) allowances(extra ...string) []versions.Allowance {
	out := []versions.Allowance{
		{Role: pc.role, Hash: buildApproved, Class: "constant_product", Evidence: "test"},
		{Role: pc.role, Hash: buildApproved2, Class: "constant_product", Evidence: "test"},
		{Role: pc.otherRole, Hash: buildOtherRole, Evidence: "test"},
	}
	for _, h := range extra {
		out = append(out, versions.Allowance{Role: pc.role, Hash: h, Class: "constant_product", Evidence: "test"})
	}
	return out
}

func strkeyContract(t *testing.T, h xdr.Hash) string {
	t.Helper()
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(h))
	if err != nil {
		t.Fatal(err)
	}
	id, err := addr.String()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// versionedAdapter is a scripted protocol adapter: every ledger that writes
// its contract's storage yields one position row (the gold write the tests
// look for). Its state carries the contract's build as decoded from the
// instance write, the way the real adapters carry PoolState/AMMPoolState
// WasmHash, and it round-trips that build through a config record so a
// restart hydrates it.
type versionedAdapter struct {
	id       string
	contract string
	dirty    []bindings.DirtyPosition
	// stateless adapters do not carry the build in their state (oracles,
	// backstops, vaults): only the instance-write check can see it.
	stateless bool
}

func (a *versionedAdapter) ID() string                                   { return a.id }
func (a *versionedAdapter) Protocol() string                             { return a.id }
func (a *versionedAdapter) OwnsContract(c string) bool                   { return c == a.contract }
func (a *versionedAdapter) LastDirtyPositions() []bindings.DirtyPosition { return a.dirty }

func (a *versionedAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	next := &bindings.LedgerState{}
	if prior != nil {
		next.Pools = append(next.Pools, prior.Pools...)
		next.Users = append(next.Users, prior.Users...)
	}
	a.dirty = nil
	for _, c := range changes {
		if c.ContractID != a.contract {
			continue
		}
		if c.ValueXDR != nil && c.KeyXDR == "AAAAFA==" && !a.stateless {
			exec := versions.ExecutableOf(*c.ValueXDR)
			found := false
			for i := range next.Pools {
				if next.Pools[i].ContractID == a.contract {
					next.Pools[i].WasmHash = string(exec)
					found = true
				}
			}
			if !found {
				next.Pools = append(next.Pools, contracts.PoolState{ContractID: a.contract, WasmHash: string(exec)})
			}
		}
		addr := fmt.Sprintf("G%d", ledgerSeq)
		next.Users = append(next.Users, contracts.UserReservePosition{Address: addr, PoolContractID: a.contract, AssetID: "CASSET", PositionType: contracts.PositionTypeSupply, BTokensRaw: "1"})
		a.dirty = append(a.dirty, bindings.DirtyPosition{Address: addr, PoolContractID: a.contract, Kind: bindings.DirtyUpsert})
	}
	return next, nil
}

func (a *versionedAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	return &bindings.TransformOutput{LedgerSeq: input.LedgerSeq}, nil
}

func (a *versionedAdapter) ProjectPositions(st *bindings.LedgerState, dirty []bindings.DirtyPosition, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error) {
	out := &bindings.TransformOutput{LedgerSeq: ledgerSeq}
	for _, d := range dirty {
		out.Positions = append(out.Positions, bindings.Position{Address: d.Address, Protocol: a.id, ContractID: d.PoolContractID, AssetID: "CASSET", PositionType: contracts.PositionTypeSupply, ShareAmount: "1", AssetAmount: "1", LedgerSeq: ledgerSeq, Timestamp: closeTime})
	}
	return out, nil
}

func (a *versionedAdapter) ConfigSchema() []bindings.ConfigTableSchema {
	return []bindings.ConfigTableSchema{{Kind: a.id + "_build", Table: a.id + "_build"}}
}

func (a *versionedAdapter) ConfigRecords(next *bindings.LedgerState, owned []bindings.ContractDataChange, ledgerSeq int64) []bindings.ConfigRecord {
	if len(owned) == 0 || next == nil {
		return nil
	}
	for _, p := range next.Pools {
		if p.ContractID == a.contract {
			return []bindings.ConfigRecord{{Kind: a.id + "_build", EntityKey: a.contract, Ledger: uint32(ledgerSeq), Payload: []byte(p.WasmHash)}}
		}
	}
	return nil
}

func (a *versionedAdapter) HydrateConfig(records []bindings.ConfigRecord) (*bindings.LedgerState, error) {
	st := &bindings.LedgerState{}
	for _, r := range records {
		st.Pools = append(st.Pools, contracts.PoolState{ContractID: r.EntityKey, WasmHash: string(r.Payload)})
	}
	return st, nil
}

// registration builds one protocol's registration exactly as the registry
// does: allow-list policy -> gate -> role binding -> projector.
func (pc protocolCase) registration(t *testing.T, allow *contractversions.Allowlist) *AdapterRegistration {
	t.Helper()
	return pc.registrationWith(t, allow, &versionedAdapter{id: pc.protocol, contract: pc.contract(t)})
}

func (pc protocolCase) registrationWith(t *testing.T, allow *contractversions.Allowlist, adapter *versionedAdapter) *AdapterRegistration {
	t.Helper()
	policy, err := allow.Policy(pc.protocol)
	if err != nil {
		t.Fatalf("policy %s: %v", pc.protocol, err)
	}
	gate, err := versions.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := gate.Bind(pc.role, pc.contract(t)); err != nil {
		t.Fatal(err)
	}
	projector, err := state.NewProjector(adapter, gate, network.TestNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	return &AdapterRegistration{ProtocolID: pc.protocol, AdapterID: pc.protocol, Adapter: adapter, Projector: projector, Versions: gate}
}

// buildRecord is the persisted verified-build row a restart hydrates.
func (pc protocolCase) buildRecord(t *testing.T, build string) bindings.ConfigRecord {
	t.Helper()
	recs := state.BuildRecords(pc.protocol, nil, versions.Builds{pc.contract(t): {Executable: build, Ledger: 5}}, 5)
	if len(recs) != 1 {
		t.Fatalf("build records = %v", recs)
	}
	return recs[0]
}

func allowFor(cases []protocolCase, extra map[string][]string) *contractversions.Allowlist {
	m := map[string][]versions.Allowance{}
	for _, pc := range cases {
		m[pc.protocol] = pc.allowances(extra[pc.protocol]...)
	}
	return contractversions.FromAllowances(m)
}

// --- close-meta construction ---------------------------------------------

func instanceEntry(t *testing.T, contract xdr.Hash, build string) xdr.LedgerEntry {
	t.Helper()
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(contract))
	if err != nil {
		t.Fatal(err)
	}
	var exec xdr.ContractExecutable
	if build == versions.StellarAsset {
		exec = xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableStellarAsset}
	} else {
		var h xdr.Hash
		if err := h.UnmarshalBinary(mustHex(t, build)); err != nil {
			t.Fatal(err)
		}
		exec = xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &h}
	}
	inst := xdr.ScContractInstance{Executable: exec}
	return xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   addr,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &inst},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}
}

func storageEntry(t *testing.T, contract xdr.Hash, sym string) xdr.LedgerEntry {
	t.Helper()
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(contract))
	if err != nil {
		t.Fatal(err)
	}
	s := xdr.ScSymbol(sym)
	return xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   addr,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &s},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &s},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	if len(s) != 64 {
		t.Fatalf("bad hash %q", s)
	}
	out := make([]byte, 32)
	for i := 0; i < 32; i++ {
		var b byte
		if _, err := fmt.Sscanf(s[2*i:2*i+2], "%02x", &b); err != nil {
			t.Fatal(err)
		}
		out[i] = b
	}
	return out
}

// ledgerChange describes one entry write: created (first write) or updated.
type ledgerChange struct {
	entry   xdr.LedgerEntry
	created bool
}

func closeMeta(t *testing.T, seq int64, writes ...ledgerChange) []byte {
	t.Helper()
	var changes xdr.LedgerEntryChanges
	for _, w := range writes {
		typ := xdr.LedgerEntryChangeTypeLedgerEntryUpdated
		if w.created {
			typ = xdr.LedgerEntryChangeTypeLedgerEntryCreated
		} else {
			// An update is preceded by the entry's prior state.
			prev, err := xdr.NewLedgerEntryChange(xdr.LedgerEntryChangeTypeLedgerEntryState, w.entry)
			if err != nil {
				t.Fatal(err)
			}
			changes = append(changes, prev)
		}
		c, err := xdr.NewLedgerEntryChange(typ, w.entry)
		if err != nil {
			t.Fatal(err)
		}
		changes = append(changes, c)
	}
	txEnv := xdr.TransactionEnvelope{Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{
		SourceAccount: xdr.MustMuxedAddress("GACMZD5VJXTRLKVET72CETCYKELPNCOTTBDC6DHFEUPLG5DHEK534JQX"), Fee: 100, SeqNum: 1, Operations: []xdr.Operation{},
	}, Signatures: []xdr.DecoratedSignature{}}}
	txHash, err := network.HashTransactionInEnvelope(txEnv, network.TestNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	lcm := xdr.LedgerCloseMeta{V: 0, V0: &xdr.LedgerCloseMetaV0{
		LedgerHeader: xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{LedgerVersion: 20, LedgerSeq: xdr.Uint32(seq), ScpValue: xdr.StellarValue{CloseTime: xdr.TimePoint(closeUnix(seq))}}},
		TxSet:        xdr.TransactionSet{Txs: []xdr.TransactionEnvelope{txEnv}},
		TxProcessing: []xdr.TransactionResultMeta{{
			Result:            xdr.TransactionResultPair{TransactionHash: xdr.Hash(txHash), Result: xdr.TransactionResult{FeeCharged: 100, Result: xdr.TransactionResultResult{Code: xdr.TransactionResultCodeTxSuccess, Results: &[]xdr.OperationResult{}}}},
			TxApplyProcessing: xdr.TransactionMeta{V: 2, V2: &xdr.TransactionMetaV2{TxChangesAfter: changes}},
		}},
	}}
	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func closeUnix(seq int64) int64 { return 1_700_000_000 + seq*5 }

// ledgerScript is, per ledger, the writes each protocol's contract makes.
type ledgerScript map[int64]map[string][]ledgerChange

func (pc protocolCase) hash() xdr.Hash { return xdr.Hash{pc.seed} }

func (pc protocolCase) create(t *testing.T, build string) []ledgerChange {
	return []ledgerChange{{entry: instanceEntry(t, pc.hash(), build), created: true}, {entry: storageEntry(t, pc.hash(), "Cfg"), created: true}}
}
func (pc protocolCase) upgrade(t *testing.T, build string) []ledgerChange {
	return []ledgerChange{{entry: instanceEntry(t, pc.hash(), build)}}
}
func (pc protocolCase) write(t *testing.T) []ledgerChange {
	return []ledgerChange{{entry: storageEntry(t, pc.hash(), "Pos")}}
}

func bundlesFor(t *testing.T, from, to int64, script ledgerScript) []*db.RawLedgerBundle {
	t.Helper()
	var out []*db.RawLedgerBundle
	for seq := from; seq <= to; seq++ {
		var writes []ledgerChange
		for _, w := range script[seq] {
			writes = append(writes, w...)
		}
		out = append(out, &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(closeUnix(seq), 0).UTC(), RawMeta: closeMeta(t, seq, writes...)})
	}
	return out
}

// --- service harness -----------------------------------------------------

type cursorWrite struct {
	name   string
	ledger int64
}

type enforcementRun struct {
	svc       *Service
	persisted *[]orion.LedgerPersist
	cursors   *[]cursorWrite
	metrics   *observability.RelayMetrics
}

func newEnforcementRun(t *testing.T, regs []*AdapterRegistration, bundles []*db.RawLedgerBundle) *enforcementRun {
	t.Helper()
	registry := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	for _, r := range regs {
		registry.add(r)
	}
	persisted := &[]orion.LedgerPersist{}
	cursors := &[]cursorWrite{}
	metrics := observability.NewRelayMetrics(prometheus.NewRegistry())
	svc := &Service{
		Config: &config.RelayConfig{
			Mode:              "replay",
			NetworkPassphrase: network.TestNetworkPassphrase,
			Replay:            config.RelayReplayConfig{BatchSize: 50},
			Cursor:            config.RelayCursorConfig{Name: "main", Kind: "event_backfill"},
		},
		Repo:                 &fakeBronzeRepo{bundles: bundles},
		Registry:             registry,
		Router:               NewRouter(registry),
		Metrics:              metrics,
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		CoverageRefreshEvery: time.Hour,
		persistBatchFn: func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
			*persisted = append(*persisted, batch...)
			*cursors = append(*cursors, cursorWrite{name: "batch", ledger: cursorLedger})
			return nil
		},
		advanceCursor: func(ctx context.Context, name, kind string, ledger int64, closeTime time.Time) error {
			*cursors = append(*cursors, cursorWrite{name: name, ledger: ledger})
			return nil
		}, // Gold folded by an enforcing relay throughout: stored builds are
		// trusted at any resume point (tests of the other case override it).
		buildsMarkerReader: func(context.Context, string) (int64, bool, error) { return 1 << 40, true, nil },
	}
	return &enforcementRun{svc: svc, persisted: persisted, cursors: cursors, metrics: metrics}
}

func (r *enforcementRun) fold(t *testing.T, from, to int64) {
	t.Helper()
	repo := r.svc.Repo.(*fakeBronzeRepo)
	for _, b := range repo.bundles {
		if b.LedgerSeq < from || b.LedgerSeq > to {
			continue
		}
		if err := r.svc.processBundle(context.Background(), b); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", b.LedgerSeq, err)
		}
	}
	if err := r.svc.flushPersist(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// goldLedgers lists the ledgers at which protocol has a gold write carrying
// rows (positions or config records).
func (r *enforcementRun) goldLedgers(protocol string) []int64 {
	var out []int64
	for _, lp := range *r.persisted {
		rows := 0
		for _, w := range lp.Writes {
			if w.AdapterID == protocol && w.Output != nil {
				rows += len(w.Output.Positions)
			}
		}
		for _, c := range lp.ConfigRecords {
			if strings.HasPrefix(c.Kind, protocol+"_") {
				rows++
			}
		}
		if rows > 0 {
			out = append(out, lp.LedgerSeq)
		}
	}
	return out
}

func (r *enforcementRun) holdWrites(protocol string) []int64 {
	var out []int64
	for _, c := range *r.cursors {
		if c.name == holdCursorName("main", protocol) {
			out = append(out, c.ledger)
		}
	}
	return out
}

func requireRefusal(t *testing.T, r *enforcementRun, pc protocolCase, reason versions.Reason, hash string, ledger int64) {
	t.Helper()
	reg, ok := r.svc.Registry.Get(pc.protocol)
	if !ok || reg.hold == nil {
		t.Fatalf("%s: expected a contract-version hold", pc.protocol)
	}
	ref := reg.hold.Refusal
	if ref.Protocol != pc.protocol || ref.Contract != pc.contract(t) || ref.Role != pc.role || string(ref.Executable) != hash || ref.Ledger != ledger || ref.Reason != reason {
		t.Fatalf("%s: refusal = %+v, want protocol=%s contract=%s role=%s hash=%s ledger=%d reason=%s", pc.protocol, ref, pc.protocol, pc.contract(t), pc.role, hash, ledger, reason)
	}
	msg := ref.Error()
	for _, want := range []string{"protocol=" + pc.protocol, "contract=" + pc.contract(t), "role=" + string(pc.role), "ledger=" + fmt.Sprint(ledger)} {
		if !strings.Contains(msg, want) {
			t.Fatalf("%s: refusal %q does not name %q", pc.protocol, msg, want)
		}
	}
	snap := r.svc.Health.Snapshot()
	if snap.VersionRefusals[pc.protocol] != msg {
		t.Fatalf("%s: health version_refusals = %v, want the refusal", pc.protocol, snap.VersionRefusals)
	}
	if got := testutil.ToFloat64(r.metrics.VersionRefused.WithLabelValues(pc.protocol)); got != 1 {
		t.Fatalf("%s: version-refused gauge = %v, want 1", pc.protocol, got)
	}
}

func equalLedgers(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- tests ---------------------------------------------------------------

// A known build at creation, with later writes and an upgrade to another
// approved build, folds and writes gold on every ledger it touches.
func TestVersionKnownBuildFolds(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				10: {pc.protocol: pc.create(t, buildApproved)},
				11: {pc.protocol: pc.write(t)},
				12: {pc.protocol: append(pc.upgrade(t, buildApproved2), pc.write(t)...)},
			}
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 10, 12, script))
			r.fold(t, 10, 12)
			if reg, _ := r.svc.Registry.Get(pc.protocol); reg.hold != nil {
				t.Fatalf("approved builds must not hold: %v", reg.hold.Refusal)
			}
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{10, 11, 12}) {
				t.Fatalf("gold ledgers = %v, want [10 11 12]", got)
			}
			if len(r.holdWrites(pc.protocol)) != 0 {
				t.Fatal("no hold frontier may be written for a healthy protocol")
			}
		})
	}
}

// An unknown build at creation refuses: nothing of the protocol is written
// from that ledger on, and its frontier is committed at the ledger before.
func TestVersionUnknownAtCreationRefuses(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				10: {pc.protocol: pc.create(t, buildUnknown)},
				11: {pc.protocol: pc.write(t)},
			}
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 9, 11, script))
			r.fold(t, 9, 11)
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 10)
			if got := r.goldLedgers(pc.protocol); len(got) != 0 {
				t.Fatalf("a refused protocol wrote gold at %v", got)
			}
			if got := r.holdWrites(pc.protocol); !equalLedgers(got, []int64{9}) {
				t.Fatalf("hold frontier writes = %v, want [9] (the last healthy ledger)", got)
			}
		})
	}
}

// An upgrade to an unknown build refuses at the upgrade ledger; everything
// folded before it stays written, nothing at or after it is.
func TestVersionUpgradeToUnknownRefuses(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				10: {pc.protocol: pc.create(t, buildApproved)},
				11: {pc.protocol: pc.write(t)},
				12: {pc.protocol: append(pc.upgrade(t, buildUnknown), pc.write(t)...)},
				13: {pc.protocol: pc.write(t)},
			}
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 10, 13, script))
			r.fold(t, 10, 13)
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 12)
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{10, 11}) {
				t.Fatalf("gold ledgers = %v, want [10 11]", got)
			}
			if got := r.holdWrites(pc.protocol); !equalLedgers(got, []int64{11}) {
				t.Fatalf("hold frontier writes = %v, want [11]", got)
			}
		})
	}
}

// A build approved only for another role refuses as wrong_role, and so does
// a Stellar Asset Contract where the protocol's contract is expected.
func TestVersionWrongRoleRefuses(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		for _, build := range []string{buildOtherRole, versions.StellarAsset} {
			build := build
			t.Run(pc.protocol+"/"+build[:8], func(t *testing.T) {
				t.Parallel()
				m := map[string][]versions.Allowance{pc.protocol: append(pc.allowances(),
					versions.Allowance{Role: versions.RoleAsset, StellarAsset: true, Contract: pc.contract(t), Name: "reserve asset", Evidence: "test"})}
				script := ledgerScript{10: {pc.protocol: pc.create(t, build)}}
				r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, contractversions.FromAllowances(m))}, bundlesFor(t, 9, 10, script))
				r.fold(t, 9, 10)
				requireRefusal(t, r, pc, versions.ReasonWrongRole, build, 10)
				if got := r.goldLedgers(pc.protocol); len(got) != 0 {
					t.Fatalf("a refused protocol wrote gold at %v", got)
				}
			})
		}
	}
}

// After a restart the builds come from gold: a hydrated build that is not
// approved refuses before anything folds, and a hydrated approved build that
// is later upgraded to an unknown one refuses at the upgrade.
func TestVersionHydrateThenUnknownRefuses(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		// Verified builds persist for every role (relay_contract_builds),
		// not only for contracts an adapter keeps a pool record of.
		hydrateUnknownAndMissing(t, pc)
		t.Run(pc.protocol+"/hydrated_known_then_unknown", func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				21: {pc.protocol: pc.write(t)},
				22: {pc.protocol: append(pc.upgrade(t, buildUnknown), pc.write(t)...)},
			}
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 20, 22, script))
			r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) {
				return []bindings.ConfigRecord{pc.buildRecord(t, buildApproved)}, nil
			}
			if err := r.svc.seedConfigState(context.Background(), 20); err != nil {
				t.Fatal(err)
			}
			r.fold(t, 21, 22)
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 22)
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{21}) {
				t.Fatalf("gold ledgers = %v, want [21]", got)
			}
		})
	}
}

// hydrateUnknownAndMissing: a hydrated pool build that is not approved, or
// is missing, refuses at the resume cursor before anything folds.
func hydrateUnknownAndMissing(t *testing.T, pc protocolCase) {
	t.Run(pc.protocol+"/hydrated_unknown", func(t *testing.T) {
		t.Parallel()
		script := ledgerScript{21: {pc.protocol: pc.write(t)}}
		r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 20, 21, script))
		r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) {
			return []bindings.ConfigRecord{pc.buildRecord(t, buildUnknown)}, nil
		}
		if err := r.svc.seedConfigState(context.Background(), 20); err != nil {
			t.Fatal(err)
		}
		r.fold(t, 21, 21)
		requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 20)
		if got := r.goldLedgers(pc.protocol); len(got) != 0 {
			t.Fatalf("a refused protocol wrote gold at %v", got)
		}
		if got := r.holdWrites(pc.protocol); !equalLedgers(got, []int64{20}) {
			t.Fatalf("hold frontier writes = %v, want [20] (the resume cursor)", got)
		}
	})
	t.Run(pc.protocol+"/hydrated_missing", func(t *testing.T) {
		t.Parallel()
		r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 20, 21, nil))
		r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) {
			return []bindings.ConfigRecord{pc.buildRecord(t, "")}, nil
		}
		if err := r.svc.seedConfigState(context.Background(), 20); err != nil {
			t.Fatal(err)
		}
		requireRefusal(t, r, pc, versions.ReasonMissing, "", 20)
	})
}

// One refused protocol does not stop the others: every other protocol keeps
// folding and writing on every ledger, the main cursor keeps advancing, and
// only the refused one is unhealthy.
func TestVersionRefusedProtocolDoesNotStopOthers(t *testing.T) {
	t.Parallel()
	for _, bad := range enforcementCases {
		bad := bad
		t.Run(bad.protocol+"_refused", func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{}
			for seq := int64(10); seq <= 13; seq++ {
				script[seq] = map[string][]ledgerChange{}
			}
			var regs []*AdapterRegistration
			allow := allowFor(enforcementCases, nil)
			for _, pc := range enforcementCases {
				regs = append(regs, pc.registration(t, allow))
				script[10][pc.protocol] = pc.create(t, buildApproved)
				script[11][pc.protocol] = pc.write(t)
				script[12][pc.protocol] = pc.write(t)
				script[13][pc.protocol] = pc.write(t)
			}
			script[11][bad.protocol] = append(bad.upgrade(t, buildUnknown), bad.write(t)...)
			r := newEnforcementRun(t, regs, bundlesFor(t, 10, 13, script))
			r.fold(t, 10, 13)
			requireRefusal(t, r, bad, versions.ReasonUnknown, buildUnknown, 11)
			for _, pc := range enforcementCases {
				got := r.goldLedgers(pc.protocol)
				if pc.protocol == bad.protocol {
					if !equalLedgers(got, []int64{10}) {
						t.Fatalf("refused %s gold ledgers = %v, want [10]", pc.protocol, got)
					}
					continue
				}
				if !equalLedgers(got, []int64{10, 11, 12, 13}) {
					t.Fatalf("healthy %s gold ledgers = %v, want [10 11 12 13]", pc.protocol, got)
				}
				if reg, _ := r.svc.Registry.Get(pc.protocol); reg.hold != nil {
					t.Fatalf("healthy %s was held: %v", pc.protocol, reg.hold.Refusal)
				}
			}
			if snap := r.svc.Health.Snapshot(); len(snap.VersionRefusals) != 1 {
				t.Fatalf("version_refusals = %v, want exactly the refused protocol", snap.VersionRefusals)
			}
			last := (*r.cursors)[len(*r.cursors)-1]
			if last.name != "batch" || last.ledger != 13 {
				t.Fatalf("main cursor = %+v, want the healthy protocols' batch at 13", last)
			}
			if got := r.holdWrites(bad.protocol); !equalLedgers(got, []int64{10}) {
				t.Fatalf("hold frontier writes = %v, want [10]", got)
			}
		})
	}
}

// Recovery: once the build is approved (a new allow-list, i.e. a new relay
// build) a resume catches the held protocol up alone over (frontier, cursor]
// and it rejoins healthy; with the build still unapproved it stays held at
// the same ledger and writes nothing.
func TestVersionHeldProtocolRecoversOnceApproved(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		for _, approved := range []bool{true, false} {
			approved := approved
			t.Run(fmt.Sprintf("%s/approved=%v", pc.protocol, approved), func(t *testing.T) {
				t.Parallel()
				script := ledgerScript{
					10: {pc.protocol: pc.create(t, buildApproved)},
					11: {pc.protocol: append(pc.upgrade(t, buildUnknown), pc.write(t)...)},
					12: {pc.protocol: pc.write(t)},
					13: {pc.protocol: pc.write(t)},
				}
				bundles := bundlesFor(t, 10, 13, script)
				extra := map[string][]string{}
				if approved {
					extra[pc.protocol] = []string{buildUnknown}
				}
				allow := allowFor(enforcementCases, extra)
				r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allow)}, bundles)
				r.svc.holdFrontierReader = func(ctx context.Context, name string) (int64, bool, error) {
					if name == holdCursorName("main", pc.protocol) {
						return 10, true, nil
					}
					return 0, false, nil
				}
				r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) {
					return []bindings.ConfigRecord{pc.buildRecord(t, buildApproved)}, nil
				}
				r.svc.RegistryFactory = func() (*Registry, error) {
					reg := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
					reg.add(pc.registration(t, allow))
					return reg, nil
				}
				var cleared []string
				r.svc.clearCursorFn = func(_ context.Context, name string) error {
					cleared = append(cleared, name)
					return nil
				}
				// The main cursor resumed at 13; the protocol's frontier is 10.
				if err := r.svc.resumeHeldProtocols(context.Background(), 13); err != nil {
					t.Fatalf("resume: %v", err)
				}
				reg, _ := r.svc.Registry.Get(pc.protocol)
				if approved {
					if reg.hold != nil {
						t.Fatalf("approved build must recover, still held: %v", reg.hold.Refusal)
					}
					if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{11, 12, 13}) {
						t.Fatalf("catch-up gold ledgers = %v, want [11 12 13]", got)
					}
					// Caught up to the cursor: the hold row is deleted, so the
					// next start has nothing to catch up.
					if reg.holdFrontier != nil || !equalStrings(cleared, []string{holdCursorName("main", pc.protocol)}) {
						t.Fatalf("recovered hold not cleared: frontier=%v cleared=%v", reg.holdFrontier, cleared)
					}
					return
				}
				if len(cleared) != 0 {
					t.Fatalf("still-held protocol's hold row was deleted: %v", cleared)
				}
				if reg.hold == nil || reg.hold.Refusal.Ledger != 11 || reg.hold.Refusal.Reason != versions.ReasonUnknown {
					t.Fatalf("unapproved build must stay held at 11, got %+v", reg.hold)
				}
				if got := r.goldLedgers(pc.protocol); len(got) != 0 {
					t.Fatalf("still-held protocol wrote gold at %v", got)
				}
				if snap := r.svc.Health.Snapshot(); snap.VersionRefusals[pc.protocol] == "" {
					t.Fatal("still-held protocol must stay unhealthy")
				}
			})
		}
	}
}

// A contract that upgrades away from an approved build and back to it (the
// Aquarius stable pools at ledger 65,889,203) is accepted on every approved
// leg; the per-ledger check is stateless, so reverting is never special.
func TestVersionRevertToApprovedBuildFolds(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				10: {pc.protocol: pc.create(t, buildApproved)},
				11: {pc.protocol: append(pc.upgrade(t, buildApproved2), pc.write(t)...)},
				12: {pc.protocol: append(pc.upgrade(t, buildApproved), pc.write(t)...)},
			}
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 10, 12, script))
			r.fold(t, 10, 12)
			if reg, _ := r.svc.Registry.Get(pc.protocol); reg.hold != nil {
				t.Fatalf("revert to an approved build must fold: %v", reg.hold.Refusal)
			}
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{10, 11, 12}) {
				t.Fatalf("gold ledgers = %v, want [10 11 12]", got)
			}
		})
	}
}

// No fold checkpoint is written while any protocol is held: a checkpoint is
// one atomic set across protocols and the held one's state is stale.
func TestVersionHoldSuppressesFoldCheckpoints(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	script := ledgerScript{10: {pc.protocol: pc.create(t, buildUnknown)}}
	r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 9, 10, script))
	r.fold(t, 9, 10)
	for _, lp := range *r.persisted {
		if len(lp.FoldCheckpoints) > 0 && lp.LedgerSeq >= 10 {
			t.Fatalf("fold checkpoint written at %d while %s is held", lp.LedgerSeq, pc.protocol)
		}
	}
}

// The registry refuses to start on an empty allow-list and on any retired
// per-config build override.
func TestVersionStartupErrors(t *testing.T) {
	t.Parallel()
	base := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend", ContractIDs: config.ContractRefs("CCSXSQDUZLCRIGRWLCYK3F547PLBGSFTUVJRQCIXRO2ZDI3VIZKN3NH2")}}
	if _, err := NewRegistryWithVersions(base, nil, network.TestNetworkPassphrase, contractversions.FromAllowances(nil)); err == nil || !strings.Contains(err.Error(), "allow-list is empty") {
		t.Fatalf("empty allow-list: err = %v, want a startup error", err)
	}
	overrides := map[string]func(*config.RelayRegistryConfig){
		"allow_unknown_v2": func(c *config.RelayRegistryConfig) { c.Blend.AllowUnknownV2 = true },
		"v2_wasm_hashes":   func(c *config.RelayRegistryConfig) { c.Blend.V2WasmHashes = []string{buildApproved} },
		"pool_wasm_hashes": func(c *config.RelayRegistryConfig) {
			c.Aquarius.PoolWasmHashes = map[string]string{buildApproved: "stable"}
		},
		"allow_unknown_wasm": func(c *config.RelayRegistryConfig) { c.Aquarius.AllowUnknownWasm = true },
		"pair_wasm_hashes":   func(c *config.RelayRegistryConfig) { c.Soroswap.PairWasmHashes = []string{buildApproved} },
	}
	for key, set := range overrides {
		cfg := base
		set(&cfg)
		_, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allowFor(enforcementCases, nil))
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("%s: err = %v, want a startup error naming the key", key, err)
		}
	}
	// The checked-in allow-list parses; every protocol it does not list is a
	// startup error for that protocol, never a default-allow.
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatalf("embedded allow-list: %v", err)
	}
	for _, p := range []string{"blend", "aquarius", "soroswap", "fxdao"} {
		if _, err := allow.Policy(p); err != nil && !strings.Contains(err.Error(), "allow-list is empty") {
			t.Fatalf("%s: unexpected policy error %v", p, err)
		}
	}
}

// The instance-write check alone refuses, for contracts whose adapter never
// carries the build in its state (oracles, backstops, vaults).
func TestVersionInstanceWriteCheckedWithoutStateBuild(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{
				10: {pc.protocol: pc.create(t, buildApproved)},
				11: {pc.protocol: append(pc.upgrade(t, buildUnknown), pc.write(t)...)},
			}
			reg := pc.registrationWith(t, allowFor(enforcementCases, nil), &versionedAdapter{id: pc.protocol, contract: pc.contract(t), stateless: true})
			r := newEnforcementRun(t, []*AdapterRegistration{reg}, bundlesFor(t, 10, 11, script))
			r.fold(t, 10, 11)
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 11)
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{10}) {
				t.Fatalf("gold ledgers = %v, want [10]", got)
			}
		})
	}
}

// A build carried in the fold accumulator (not re-written this ledger) is
// checked when the contract's storage is written: a state that holds an
// unapproved build never folds further.
func TestVersionCarriedStateBuildIsChecked(t *testing.T) {
	t.Parallel()
	for _, pc := range enforcementCases {
		pc := pc
		t.Run(pc.protocol, func(t *testing.T) {
			t.Parallel()
			reg := pc.registration(t, allowFor(enforcementCases, nil))
			reg.priorState = &bindings.LedgerState{Builds: versions.Builds{pc.contract(t): {Executable: buildUnknown}}}
			r := newEnforcementRun(t, []*AdapterRegistration{reg}, bundlesFor(t, 30, 31, ledgerScript{31: {pc.protocol: pc.write(t)}}))
			r.fold(t, 30, 31)
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 31)
			if got := r.goldLedgers(pc.protocol); len(got) != 0 {
				t.Fatalf("gold ledgers = %v, want none", got)
			}
		})
	}
}

// A fold checkpoint restore is a hydrate too: its accumulator's builds pass
// the gate, and an unapproved one holds the protocol from the ledger after
// the checkpoint while the others restore and fold.
func TestVersionCheckpointRestoreIsChecked(t *testing.T) {
	t.Parallel()
	bad, good := enforcementCases[1], enforcementCases[0]
	allow := allowFor(enforcementCases, nil)
	r := newEnforcementRun(t, []*AdapterRegistration{good.registration(t, allow), bad.registration(t, allow)}, bundlesFor(t, 40, 41, nil))
	fp, err := RelayStateConfigFingerprint(r.svc.Config)
	if err != nil {
		t.Fatal(err)
	}
	enc := func(pc protocolCase, build string) orion.LoadedFoldCheckpoint {
		cp, err := encodeLedgerState(pc.protocol, 40, fp, &bindings.LedgerState{Builds: versions.Builds{pc.contract(t): {Executable: build}}})
		if err != nil {
			t.Fatal(err)
		}
		return orion.LoadedFoldCheckpoint{CursorName: "main", AdapterID: cp.AdapterID, LedgerSeq: cp.LedgerSeq, StateVersion: cp.StateVersion, ConfigFingerprint: cp.ConfigFingerprint, StateJSON: cp.StateJSON, StateChecksum: cp.StateChecksum}
	}
	r.svc.loadFoldCheckpointsFn = func(context.Context, string, int64) ([]orion.LoadedFoldCheckpoint, error) {
		return []orion.LoadedFoldCheckpoint{enc(good, buildApproved), enc(bad, buildUnknown)}, nil
	}
	ledger, ok, err := r.svc.restoreFoldCheckpoint(context.Background(), 40)
	if err != nil || !ok || ledger != 40 {
		t.Fatalf("restore = %d %v %v", ledger, ok, err)
	}
	requireRefusal(t, r, bad, versions.ReasonUnknown, buildUnknown, 40)
	if got := r.holdWrites(bad.protocol); !equalLedgers(got, []int64{40}) {
		t.Fatalf("hold frontier writes = %v, want [40]", got)
	}
	if reg, _ := r.svc.Registry.Get(good.protocol); reg.hold != nil || reg.priorState == nil {
		t.Fatalf("approved protocol must restore, hold=%v", reg.hold)
	}
}

// The registry binds each configured Blend contract to its role, and the
// checked-in allow-list decides per role: a Reflector feed running the
// current feed build passes, an aggregator build on a feed refuses as the
// wrong role, and the V1 pool hash the old config listed refuses on a pool.
func TestVersionRegistryBindsBlendRolesAgainstCheckedInList(t *testing.T) {
	t.Parallel()
	const (
		pool   = "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS"
		oracle = "CD74A3C54EKUVEGUC6WNTUPOTHB624WFKXN3IYTFJGX3EHXDXHCYMXXR"
		feed   = "CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN"
	)
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
		Enabled: true, AdapterID: "blend", ProtocolID: "blend",
		ContractIDs:     config.ContractRefs(pool),
		OracleContracts: config.ContractRefs(oracle),
		PriceFeeds:      config.ContractRefs(feed),
	}}
	reg, err := NewRegistryWithVersions(cfg, nil, network.PublicNetworkPassphrase, allow)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	r, _ := reg.Get("blend")
	for id, want := range map[string]versions.Role{pool: versions.RolePool, oracle: versions.RoleOracle, feed: versions.RoleOracleFeed} {
		if got, _ := r.Versions.RoleOf(id); got != want {
			t.Fatalf("%s bound as %q, want %q", id, got, want)
		}
	}
	check := func(id, build string) error {
		return r.Versions.Check(id, versions.Executable(build), 66_000_000)
	}
	if err := check(feed, "25fc306065cbb9b05461db78ec259802cb916053ba5b3ab911b0a72dd1a81439"); err != nil {
		t.Fatalf("current feed build refused: %v", err)
	}
	if err := check(oracle, "41df04894bf2d8291492326f7a6ab9c90a90cc9828e31990ce8aeeab42680bfd"); err != nil {
		t.Fatalf("aggregator build refused: %v", err)
	}
	var refused *versions.RefusedError
	if err := check(feed, "41df04894bf2d8291492326f7a6ab9c90a90cc9828e31990ce8aeeab42680bfd"); !errors.As(err, &refused) || refused.Reason != versions.ReasonWrongRole {
		t.Fatalf("aggregator build on a feed: err = %v, want wrong_role", err)
	}
	if err := check(pool, "a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e"); err != nil {
		t.Fatalf("V2 pool build refused: %v", err)
	}
	if err := check(pool, "baf978f10efdbcd85747868bef8832845ea6809f7643b67a4ac0cd669327fc2c"); !errors.As(err, &refused) || refused.Reason != versions.ReasonUnknown {
		t.Fatalf("V1 pool hash on a V2 pool: err = %v, want unknown_version", err)
	}
}

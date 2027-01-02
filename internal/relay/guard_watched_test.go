package relay

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
)

// watchedRows returns the Go rows RULE.md lists as WATCHED, as
// "protocol|role" (the role's first word).
// ruleLine is this branch's name in RULE.md rows that name their lines.
const ruleLine = "Go #183"

func watchedRows(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile("../../RULE.md")
	if err != nil {
		t.Fatalf("RULE.md: %v", err)
	}
	var out []string
	for _, line := range strings.Split(string(raw), "\n") {
		cells := strings.Split(line, "|")
		if len(cells) < 7 || !strings.HasPrefix(strings.TrimSpace(cells[5]), "WATCHED") {
			continue
		}
		protocol := strings.TrimSpace(cells[1])
		if strings.Contains(protocol, "(Rust)") {
			continue
		}
		// "blend [Rust]": a row that names its lines holds only
		// for those lines.
		if i := strings.Index(protocol, "["); i >= 0 {
			lines := strings.TrimSuffix(strings.TrimSpace(protocol[i+1:]), "]")
			protocol = strings.TrimSpace(protocol[:i])
			mine := false
			for _, l := range strings.Split(lines, ",") {
				mine = mine || strings.TrimSpace(l) == ruleLine
			}
			if !mine {
				continue
			}
		}
		out = append(out, protocol+"|"+strings.Fields(cells[2])[0])
	}
	if len(out) == 0 {
		t.Fatal("RULE.md lists no WATCHED row")
	}
	return out
}

func guardChange(t *testing.T, e xdr.LedgerEntry) bindings.ContractDataChange {
	t.Helper()
	cd := e.Data.ContractData
	id, err := cd.Contract.String()
	if err != nil {
		t.Fatal(err)
	}
	k, err := xdr.MarshalBase64(cd.Key)
	if err != nil {
		t.Fatal(err)
	}
	v, err := xdr.MarshalBase64(cd.Val)
	if err != nil {
		t.Fatal(err)
	}
	return bindings.ContractDataChange{ContractID: id, KeyXDR: k, ValueXDR: &v, Durability: "persistent", ChangeType: "Updated", Live: true}
}

// balanceEntry is a SEP-41 Balance(holder) write of 10^9 on token.
func balanceEntry(t *testing.T, token, holder string) xdr.LedgerEntry {
	t.Helper()
	raw := func(id string) xdr.ContractId {
		b, err := strkey.Decode(strkey.VersionByteContract, id)
		if err != nil {
			t.Fatal(err)
		}
		var h xdr.ContractId
		copy(h[:], b)
		return h
	}
	tok, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, raw(token))
	if err != nil {
		t.Fatal(err)
	}
	who, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, raw(holder))
	if err != nil {
		t.Fatal(err)
	}
	sym := xdr.ScSymbol("Balance")
	vec := xdr.ScVec{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}, {Type: xdr.ScValTypeScvAddress, Address: &who}}
	pvec := &vec
	amt := xdr.Int128Parts{Lo: 1_000_000_000}
	return xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   tok,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &pvec},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &amt},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}
}

// foldMoves folds changes twice from prior, once without watched's changes,
// and reports whether the two states differ.
func foldMoves(t *testing.T, row string, reg *AdapterRegistration, prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledger int64, watched map[string]bool) bool {
	t.Helper()
	var without []bindings.ContractDataChange
	n := 0
	for _, c := range changes {
		if watched[c.ContractID] {
			n++
			continue
		}
		without = append(without, c)
	}
	if n == 0 {
		t.Fatalf("%s: the case writes nothing to the watched contract", row)
	}
	fold := func(cs []bindings.ContractDataChange) string {
		next, _, err := reg.Projector.ProjectExtractedWithConfig(prior, cs, time.Unix(0, 0), ledger)
		if err != nil {
			t.Fatalf("%s ledger %d: %v", row, ledger, err)
		}
		cp := *next
		// Builds are the gate's bookkeeping. Assets and AMMAssets are the
		// label lists (symbol, name) the table names as "labels, no
		// number": the blend output reads only Symbol and Name from them
		// (lidapters blend/math.go). Every other field must not move.
		cp.Builds, cp.Assets, cp.AMMAssets = nil, nil, nil
		b, err := json.Marshal(cp)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	return fold(changes) != fold(without)
}

// sameFold fails when watched's writes move the fold: a fold that reads a
// WATCHED role must move it to "reads from" (RULE.md A1).
func sameFold(t *testing.T, row string, reg *AdapterRegistration, prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledger int64, watched map[string]bool) {
	t.Helper()
	if foldMoves(t, row, reg, prior, changes, ledger, watched) {
		t.Errorf("%s is listed as WATCHED, but its writes at %d change the fold: the role is READ and must move to \"reads from\" (RULE.md A1)", row, ledger)
	}
}

// RULE.md A1 guard: no fold reads a role the table lists as WATCHED. Every
// Go WATCHED row needs a case here; a row without one fails.
func TestGuardWatchedRolesAreNotRead(t *testing.T) {
	t.Parallel()
	const (
		reward   = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA"
		ssRouter = "CAG5LRYQ5JVEUI5TEID72EYOVX44TTUJT5BQR2J6J77FH65PCCFAJDDH"
	)
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	newReg := func(id string) *AdapterRegistration {
		cfg := realRegistryConfig()
		cfg.Aquarius.RewardAsset = reward
		cfg.Soroswap.Routers = []config.ContractRef{{ID: ssRouter}}
		registry, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
		if err != nil {
			t.Fatal(err)
		}
		r, ok := registry.Get(id)
		if !ok {
			t.Fatalf("no %s registration", id)
		}
		return r
	}
	ammCase := func(row string, c realCase, reg *AdapterRegistration, token string) {
		changes := []bindings.ContractDataChange{
			guardChange(t, instanceEntry(t, c.hash(t), c.build)),
			guardChange(t, instanceEntry(t, hashOf(t, token), versions.StellarAsset)),
			guardChange(t, balanceEntry(t, token, c.contract)),
		}
		sameFold(t, row, reg, nil, changes, 66_000_000, map[string]bool{token: true})
	}
	cases := map[string]func(row string){
		// Six real ledgers: reserve SAC instance and balance writes.
		"blend|asset": func(row string) {
			watched := map[string]bool{}
			for _, id := range blendReserveSACs {
				watched[id] = true
			}
			carried := versions.Builds{}
			for _, id := range blendReserveSACs {
				carried[id] = bindings.ContractBuild{Executable: versions.StellarAsset, Ledger: 62_000_000}
			}
			for _, l := range loadReserveLedgers(t) {
				sameFold(t, row, blendReserveRegistration(t, allow), &bindings.LedgerState{Builds: carried}, l.Changes, l.Ledger, watched)
			}
		},
		// Go configures no comet contract and no adapter owns one: nothing
		// of it reaches a fold.
		"blend|comet": func(row string) {
			reg := newReg("blend")
			for _, id := range reg.Versions.Bound() {
				if role, _ := reg.Versions.RoleOf(id); role == versions.RoleComet {
					t.Errorf("%s: comet %s is bound", row, id)
				}
			}
		},
		"aquarius|asset": func(row string) {
			reg := newReg("aquarius")
			ammCase(row, realCases[1], reg, reward)
			pool := seededContract(t, 0x61)
			reg.RegisterOwnedAssets(pool)
			ammCase(row, realCases[1], reg, pool)
		},
		"soroswap|router": func(row string) {
			ammCase(row, realCases[2], newReg("soroswap"), ssRouter)
		},
	}
	// The guard's teeth: the same check on a role the table says is READ
	// (aquarius share_token, Balance -> LP positions) must see it move.
	share := seededContract(t, 0x62)
	cfgShare := realRegistryConfig()
	cfgShare.Aquarius.ShareTokens = map[string]string{share: realCases[1].contract}
	shareReg, err := NewRegistryWithVersions(cfgShare, nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatal(err)
	}
	aq, _ := shareReg.Get("aquarius")
	holder := seededContract(t, 0x63)
	read := []bindings.ContractDataChange{
		guardChange(t, instanceEntry(t, realCases[1].hash(t), realCases[1].build)),
		guardChange(t, balanceEntry(t, share, holder)),
	}
	if !foldMoves(t, "aquarius|share_token", aq, &bindings.LedgerState{Builds: versions.Builds{share: {Executable: approvedFor(t, allow, "aquarius", versions.RoleShareToken), Ledger: 1}}}, read, 66_000_000, map[string]bool{share: true}) {
		t.Error("the guard has no teeth: a share-token Balance write (a READ role) does not move the aquarius fold")
	}
	for _, row := range watchedRows(t) {
		run, ok := cases[row]
		if !ok {
			t.Errorf("RULE.md lists %s as WATCHED but the guard has no case for it", row)
			continue
		}
		run(row)
	}
}

// approvedFor is an executable the list approves for role in protocol.
func approvedFor(t *testing.T, allow *contractversions.Allowlist, protocol string, role versions.Role) string {
	t.Helper()
	policy, err := allow.Policy(protocol)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range policy.ForRole(role) {
		if a.StellarAsset {
			return versions.StellarAsset
		}
		if a.Hash != "" {
			return a.Hash
		}
	}
	t.Fatalf("no %s approval for %s", role, protocol)
	return ""
}

// RULE.md A1, blend comet on this line (Go #183): the comet is READ. RULE.md
// must not list it as WATCHED here, and with a comet configured (the
// production config pins the backstop's BToken) its TotalShares and
// AllRecordData writes move the blend fold: they are the backstop LP value.
func TestGuardCometIsReadOnThe183Line(t *testing.T) {
	t.Parallel()
	for _, row := range watchedRows(t) {
		if row == "blend|comet" {
			t.Errorf("RULE.md lists blend comet as WATCHED for the %s line, which reads it", ruleLine)
		}
	}
	allow, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	comet := seededContract(t, 0x64)
	cfg := realRegistryConfig()
	cfg.Blend.CometContracts = []config.ContractRef{{ID: comet}}
	registry, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
	if err != nil {
		t.Fatal(err)
	}
	reg, _ := registry.Get("blend")
	if role, ok := reg.Versions.RoleOf(comet); !ok || role != versions.RoleComet {
		t.Fatalf("configured comet bound as %q (%v), want comet", role, ok)
	}
	sym := xdr.ScSymbol("TotalShares")
	vec := xdr.ScVec{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}}
	pvec := &vec
	amt := xdr.Int128Parts{Lo: 7_000_000}
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(hashOf(t, comet)))
	if err != nil {
		t.Fatal(err)
	}
	shares := xdr.LedgerEntry{Data: xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &xdr.ContractDataEntry{
		Contract:   addr,
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &pvec},
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &amt},
		Durability: xdr.ContractDataDurabilityPersistent,
	}}}
	changes := []bindings.ContractDataChange{
		guardChange(t, instanceEntry(t, realCases[0].hash(t), realCases[0].build)),
		guardChange(t, instanceEntry(t, hashOf(t, comet), approvedFor(t, allow, "blend", versions.RoleComet))),
		guardChange(t, shares),
	}
	if !foldMoves(t, "blend|comet", reg, nil, changes, 66_000_000, map[string]bool{comet: true}) {
		t.Error("a comet TotalShares write does not move the blend fold on the #183 line: is the comet still read?")
	}
}

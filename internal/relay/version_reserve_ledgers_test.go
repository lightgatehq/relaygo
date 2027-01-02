package relay

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"
	"gopkg.in/yaml.v3"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
)

// The eight Blend reserve tokens are Stellar Asset Contracts. The adapter
// registers each reserve token it learns from a pool, and the registry binds
// it to the asset role; before the per-token asset allowances, the asset role
// approved nothing, so the first ledger that wrote one of their instances
// refused the whole Blend fold. testdata/blend_reserve_sac_ledgers.json holds,
// for the six pubnet ledgers where that happened, every contract-data change
// of the eight tokens, extracted from the ledgers' close meta by this
// package's extraction (state.ExtractContractDataChanges).
var blendReserveSACs = []string{
	"CAL6ER2TI6CTRAY6BFXWNWA7WTYXUXTQCHUBCIBU5O6KM3HJFG6Z6VXV",
	"CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA",
	"CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK",
	"CB226ZOEYXTBPD3QEGABTJYSKZVBP2PASEISLG3SBMTN5CE4QZUVZ3CE",
	"CBLV4ATSIWU67CFSQU2NVRKINQIKUZ2ODSZBUJTJ43VJVRSBTZYOPNUR",
	"CCCRWH6Q3FNP3I2I57BDLM5AFAT7O6OF6GKQOC6SSJNDAVRZ57SPHGU2",
	"CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75",
	"CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV",
}

type reserveLedger struct {
	Ledger  int64                         `json:"ledger"`
	Changes []bindings.ContractDataChange `json:"changes"`
}

func loadReserveLedgers(t *testing.T) []reserveLedger {
	t.Helper()
	raw, err := os.ReadFile("testdata/blend_reserve_sac_ledgers.json")
	if err != nil {
		t.Fatal(err)
	}
	var out []reserveLedger
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 6 {
		t.Fatalf("fixture has %d ledgers, want 6", len(out))
	}
	return out
}

// allowlistWithoutBlendAssets is the checked-in list with Blend's asset-role
// approvals removed: the list as it was when the six ledgers held.
func allowlistWithoutBlendAssets(t *testing.T) *contractversions.Allowlist {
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
	var kept []any
	for _, e := range protocols["blend"].([]any) {
		if e.(map[string]any)["role"] != "asset" {
			kept = append(kept, e)
		}
	}
	protocols["blend"] = kept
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

func blendReserveRegistration(t *testing.T, allow *contractversions.Allowlist) *AdapterRegistration {
	t.Helper()
	cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
		ContractIDs: config.ContractRefs(realCases[0].contract)}}
	registry, err := NewRegistryWithVersions(cfg, nil, network.PublicNetworkPassphrase, allow)
	if err != nil {
		t.Fatal(err)
	}
	reg, _ := registry.Get("blend")
	reg.RegisterOwnedAssets(blendReserveSACs...)
	return reg
}

// Every one of the six ledgers refuses Blend under the old list (a reserve
// token's instance write, asset role, built-in Stellar Asset Contract) and
// folds under the checked-in list. The tokens' builds carried into each
// ledger are the Stellar Asset Contract, as the relay verifies them on first
// sight.
func TestBlendReserveSACLedgersFoldWithPerTokenAllowances(t *testing.T) {
	t.Parallel()
	ledgers := loadReserveLedgers(t)
	carried := versions.Builds{}
	for _, id := range blendReserveSACs {
		carried[id] = bindings.ContractBuild{Executable: versions.StellarAsset, Ledger: 62_000_000}
	}
	current, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	old := allowlistWithoutBlendAssets(t)
	for _, l := range ledgers {
		instance := false
		for _, c := range l.Changes {
			if versions.IsInstanceWrite(c) {
				instance = true
			}
		}
		if !instance {
			t.Fatalf("ledger %d: fixture has no reserve-token instance write", l.Ledger)
		}

		reg := blendReserveRegistration(t, old)
		_, _, err := reg.Projector.ProjectExtractedWithConfig(&bindings.LedgerState{Builds: carried}, l.Changes, time.Unix(0, 0), l.Ledger)
		var refused *versions.RefusedError
		if !errors.As(err, &refused) || refused.Role != versions.RoleAsset || refused.Executable != versions.StellarAsset {
			t.Fatalf("ledger %d under the old list: err = %v, want an asset-role refusal of the Stellar Asset Contract", l.Ledger, err)
		}

		reg = blendReserveRegistration(t, current)
		next, _, err := reg.Projector.ProjectExtractedWithConfig(&bindings.LedgerState{Builds: carried}, l.Changes, time.Unix(0, 0), l.Ledger)
		if err != nil {
			t.Fatalf("ledger %d under the checked-in list: %v", l.Ledger, err)
		}
		for _, id := range blendReserveSACs {
			if next.Builds[id].Executable != versions.StellarAsset {
				t.Fatalf("ledger %d: %s build = %+v after the fold", l.Ledger, id, next.Builds[id])
			}
		}
	}
}

// A Stellar Asset Contract that is not one of the eight named tokens is still
// refused in the asset role: the approval is per token, not for the built-in
// executable as such.
func TestBlendUnnamedSACRefused(t *testing.T) {
	t.Parallel()
	current, err := contractversions.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	reg := blendReserveRegistration(t, current)
	other := seededContract(t, 0x5a)
	reg.RegisterOwnedAssets(other)
	var refused *versions.RefusedError
	if err := reg.Versions.Check(other, versions.StellarAsset, 66_000_000); !errors.As(err, &refused) || refused.Reason != versions.ReasonUnknown {
		t.Fatalf("unnamed SAC: err = %v, want unknown_version", err)
	}
}

package contractversions

import (
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

// The checked-in list is the reviewed set from the 2026-12-23 contract-version
// review. Changing it is a reviewed change: update this test with it.
func TestEmbeddedAllowlistIsTheApprovedSet(t *testing.T) {
	allow, err := Embedded()
	if err != nil {
		t.Fatalf("embedded allow-list: %v", err)
	}
	want := map[string]map[versions.Role]int{
		"blend":    {versions.RolePool: 1, versions.RoleOracle: 2, versions.RoleOracleFeed: 4, versions.RoleBackstop: 1, versions.RoleComet: 1, versions.RoleFactory: 1, versions.RoleAsset: 8},
		"aquarius": {versions.RolePool: 24, versions.RoleRouter: 12, versions.RoleShareToken: 9, versions.RoleAsset: 1},
		"soroswap": {versions.RolePool: 1, versions.RoleFactory: 1, versions.RoleRouter: 1},
		"fxdao":    {versions.RoleVault: 11},
	}
	if got := allow.Protocols(); strings.Join(got, ",") != "aquarius,blend,fxdao,soroswap" {
		t.Fatalf("protocols with approvals = %v", got)
	}
	for protocol, roles := range want {
		policy, err := allow.Policy(protocol)
		if err != nil {
			t.Fatalf("%s: %v", protocol, err)
		}
		for _, role := range versions.KnownRoles() {
			if got := len(policy.ForRole(role)); got != roles[role] {
				t.Errorf("%s/%s: %d approvals, want %d", protocol, role, got, roles[role])
			}
		}
	}
	blend, _ := allow.Policy("blend")
	approved := func(p *versions.Policy, role versions.Role, hash string) bool {
		_, ok := p.Allowed(role, versions.Executable(hash), "")
		return ok
	}
	if !approved(blend, versions.RolePool, "a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e") {
		t.Error("blend V2 pool build a41fc53d is not approved")
	}
	if approved(blend, versions.RolePool, "baf978f10efdbcd85747868bef8832845ea6809f7643b67a4ac0cd669327fc2c") {
		t.Error("baf978f1 (the Blend V1 pool hash, which no V2 pool runs) is approved")
	}
	for _, feed := range []string{
		"7944a96d512f6e51532687811cc0c932505b0c051be9d351f5332739d70f753c",
		"8ecd1857496df2c15aaab4d18d2d7689542a62814245e9b2c613c609b86bd11c",
		"25fc306065cbb9b05461db78ec259802cb916053ba5b3ab911b0a72dd1a81439",
	} {
		if !approved(blend, versions.RoleOracleFeed, feed) {
			t.Errorf("Reflector feed build %s is not approved", feed[:8])
		}
		if approved(blend, versions.RoleOracle, feed) {
			t.Errorf("feed build %s passes for an oracle aggregator", feed[:8])
		}
	}
	// The eight Blend reserve assets are Stellar Asset Contracts, each
	// approved by name; any other token running the same built-in code is not.
	for _, token := range blendReserveSACs {
		if _, ok := blend.Allowed(versions.RoleAsset, versions.StellarAsset, token); !ok {
			t.Errorf("Blend reserve %s is not approved as a Stellar Asset Contract", token)
		}
	}
	if _, ok := blend.Allowed(versions.RoleAsset, versions.StellarAsset, "CUNLISTEDTOKEN"); ok {
		t.Error("a token nobody named passes as an approved Stellar Asset Contract")
	}
	aquarius, _ := allow.Policy("aquarius")
	for _, h := range []string{
		"616d95d8dd8ffde2d9697c930fac25dee9a06aff52dfad1c9411c682c41693ea",
		"73b1a140e5e1c6aa6a4e570b53a3d873d1902fbcc37c744fc4e8f2f3a614371e",
	} {
		a, ok := aquarius.Allowed(versions.RolePool, versions.Executable(h), "")
		if !ok || a.Class != "stable" {
			t.Errorf("aquarius stable build %s: approved=%v class=%q, want approved stable (the 65,889,203 revert)", h[:8], ok, a.Class)
		}
	}
	for _, p := range []string{"phoenix", "unknown"} {
		if _, err := allow.Policy(p); err == nil || !strings.Contains(err.Error(), "allow-list is empty") {
			t.Fatalf("%s: err = %v, want an empty allow-list startup error", p, err)
		}
	}
}

// blendReserveSACs are the reserve assets of the two mainnet Blend pools.
var blendReserveSACs = []string{
	"CAL6ER2TI6CTRAY6BFXWNWA7WTYXUXTQCHUBCIBU5O6KM3HJFG6Z6VXV", // CETES
	"CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA", // XLM
	"CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK", // AQUA
	"CB226ZOEYXTBPD3QEGABTJYSKZVBP2PASEISLG3SBMTN5CE4QZUVZ3CE", // USDGLO
	"CBLV4ATSIWU67CFSQU2NVRKINQIKUZ2ODSZBUJTJ43VJVRSBTZYOPNUR", // USTRY
	"CCCRWH6Q3FNP3I2I57BDLM5AFAT7O6OF6GKQOC6SSJNDAVRZ57SPHGU2", // PYUSD
	"CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75", // USDC
	"CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV", // EURC
}

func TestParseRejectsMalformedApprovals(t *testing.T) {
	for name, doc := range map[string]string{
		"unknown key":  "version: 1\nprotocols:\n  blend:\n    - role: pool\n      hash: " + strings.Repeat("a", 64) + "\n      evidence: x\n      allow_unknown: true\n",
		"bad version":  "version: 2\nprotocols: {}\n",
		"short hash":   "version: 1\nprotocols:\n  blend:\n    - {role: pool, hash: abc, evidence: x}\n",
		"no evidence":  "version: 1\nprotocols:\n  blend:\n    - {role: pool, hash: " + strings.Repeat("a", 64) + "}\n",
		"unnamed sac":  "version: 1\nprotocols:\n  blend:\n    - {role: asset, stellar_asset: true, contract: C, evidence: x}\n",
		"sac no token": "version: 1\nprotocols:\n  blend:\n    - {role: asset, stellar_asset: true, name: n, evidence: x}\n",
		"unknown role": "version: 1\nprotocols:\n  blend:\n    - {role: anything, hash: " + strings.Repeat("a", 64) + ", evidence: x}\n",
		"hash and sac": "version: 1\nprotocols:\n  blend:\n    - {role: asset, stellar_asset: true, name: n, hash: " + strings.Repeat("a", 64) + ", evidence: x}\n",
	} {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s: parsed without error", name)
		}
	}
}

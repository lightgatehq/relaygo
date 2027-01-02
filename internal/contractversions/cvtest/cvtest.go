// Package cvtest builds contract-version allow-lists and gates for TESTS that
// fold fixtures and are not themselves about versions. It is imported only by
// _test.go files; the relay never links it.
//
// The gates are still enforcing: only the builds a test names are approved,
// so a fixture that runs any other build is refused exactly as in production.
// What they relax is the role check (each named build is approved for every
// role) and role binding (an unbound contract resolves to the pool role), so
// a fixture test need not restate its contract roles.
package cvtest

import (
	"context"

	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

// Protocols the relay registers.
var Protocols = []string{"blend", "aquarius", "soroswap", "fxdao"}

// FixtureBuild is a stand-in build for synthetic fixtures whose state carries
// it (e.g. a seeded pool) rather than an instance write.
const FixtureBuild = "f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1"

// RecordedFixtureBuilds are the builds the repository's recorded fixtures
// (testnet ground truth and its oracle layout) carry in their instance
// writes. Fixture gates approve them so those fixtures fold as recorded.
var RecordedFixtureBuilds = []string{
	"66c0b87b5eb481be594175d59e66ec9a9ac8945be0fec4e09f6c28bf7a1708be", // testnet Blend oracle fixture
}

func allowances(builds []string) []versions.Allowance {
	var out []versions.Allowance
	seen := map[string]bool{}
	all := append(append([]string{FixtureBuild, MainnetBlendPoolBuild}, RecordedFixtureBuilds...), builds...)
	for _, b := range all {
		if seen[b] {
			continue
		}
		seen[b] = true
		for _, role := range versions.KnownRoles() {
			out = append(out, versions.Allowance{Role: role, Hash: b, Name: "fixture build", Class: "constant_product", Evidence: "test fixture"})
		}
	}
	for _, token := range FixtureTokens {
		for _, role := range versions.KnownRoles() {
			out = append(out, versions.Allowance{Role: role, StellarAsset: true, Contract: token, Name: "stellar asset contract (fixture)", Evidence: "test fixture"})
		}
	}
	return out
}

// FixtureTokens are the Stellar Asset Contracts whose instance writes the
// repository's fixtures carry. A Stellar Asset allowance names its token, so
// fixture gates approve exactly these.
var FixtureTokens = []string{
	"CAL6ER2TI6CTRAY6BFXWNWA7WTYXUXTQCHUBCIBU5O6KM3HJFG6Z6VXV",
	"CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA",
	"CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK",
	"CB226ZOEYXTBPD3QEGABTJYSKZVBP2PASEISLG3SBMTN5CE4QZUVZ3CE",
	"CBLV4ATSIWU67CFSQU2NVRKINQIKUZ2ODSZBUJTJ43VJVRSBTZYOPNUR",
	"CCCRWH6Q3FNP3I2I57BDLM5AFAT7O6OF6GKQOC6SSJNDAVRZ57SPHGU2",
	"CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75",
	"CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV",
}

// Seeder establishes FixtureBuild for every contract a fixture writes to
// before its instance, as a ledger-entry read would establish the real
// build. Fixture ranges start mid-history, after most instances were last
// written; this stands in for that read. Tests about the version gate itself
// do not use it.
type Seeder struct{}

// SeedBuilds returns FixtureBuild for every contract.
func (Seeder) SeedBuilds(_ context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	out := versions.Builds{}
	for _, id := range contracts {
		out[id] = bindings.ContractBuild{Executable: FixtureBuild, Ledger: ledger}
	}
	return out, nil
}

// Allowlist approves builds (plus FixtureBuild and the fixture tokens'
// Stellar Asset Contract) for every role of every relay protocol.
func Allowlist(builds ...string) *contractversions.Allowlist {
	m := map[string][]versions.Allowance{}
	for _, p := range Protocols {
		m[p] = allowances(builds)
	}
	return contractversions.FromAllowances(m)
}

// Gate is a fixture gate for one protocol: builds approved for every role,
// and any unbound contract resolved to the pool role.
func Gate(protocol string, builds ...string) *versions.Gate {
	policy, err := versions.NewPolicy(protocol, allowances(builds))
	if err != nil {
		panic(err)
	}
	g, err := versions.NewGate(policy)
	if err != nil {
		panic(err)
	}
	g.SetResolver(func(string) (versions.Role, bool) { return versions.RolePool, true })
	return g
}

// MainnetBlendPoolBuild is the build the real mainnet Blend pool fixtures run.
const MainnetBlendPoolBuild = "a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e"

// BlendV2Builds is the Blend adapter's V2 build table for fixture tests.
func BlendV2Builds() map[string]struct{} {
	return map[string]struct{}{FixtureBuild: {}, MainnetBlendPoolBuild: {}}
}

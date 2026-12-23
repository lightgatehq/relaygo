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
	"github.com/lightgatehq/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/contractversions"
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
	for _, role := range versions.KnownRoles() {
		out = append(out, versions.Allowance{Role: role, StellarAsset: true, Name: "stellar asset contract (fixture)", Evidence: "test fixture"})
	}
	return out
}

// Allowlist approves builds (plus FixtureBuild and the Stellar Asset
// Contract) for every role of every relay protocol.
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

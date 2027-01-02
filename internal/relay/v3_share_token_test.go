package relay

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"gopkg.in/yaml.v3"

	"github.com/orion/lightgate-relay/internal/config"
)

// RULE.md: the share token of a discovered pool used by no other pool
// refuses: it and its pool are excluded, together. A share token excluded
// without its pool would leave the pool folding with its LP balances gone.
func TestShareTokenRefusalExcludesItsPoolToo(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{AMMShareTokens: map[string]string{"S": "P"}}
	reg.markUnratified("P")
	prior := &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: "P", Reserves: []contracts.ReserveState{{AssetID: "X"}, {AssetID: "Y"}}}}}
	got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "S", Role: versions.RoleShareToken, Reason: versions.ReasonUnknown})
	if _, ok := got["S"]; !ok || len(got) != 2 {
		t.Fatalf("excluded %v, want the share token S and its pool P", got)
	}
	if _, ok := got["P"]; !ok {
		t.Fatalf("share token excluded without its pool: %v", got)
	}
}

// RULE.md: a share token any other pool also uses holds. Here the share
// token S of the discovered pool P is a reserve of a second pool Q.
func TestShareTokenUsedByAnotherPoolHolds(t *testing.T) {
	t.Parallel()
	for _, q := range []string{"configured", "discovered"} {
		reg := &AdapterRegistration{AMMShareTokens: map[string]string{"S": "P"}}
		reg.markUnratified("P")
		if q == "discovered" {
			reg.markUnratified("Q")
		}
		prior := &bindings.LedgerState{Pools: []contracts.PoolState{
			{ContractID: "P", Reserves: []contracts.ReserveState{{AssetID: "X"}, {AssetID: "Y"}}},
			{ContractID: "Q", Reserves: []contracts.ReserveState{{AssetID: "S"}, {AssetID: "Y"}}},
		}}
		if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "S", Role: versions.RoleShareToken, Reason: versions.ReasonUnknown}); got != nil {
			t.Errorf("Q %s: share token S that pool Q also lists excluded %v; it holds", q, got)
		}
	}
}

// A share token cannot be mapped to two pools: share_tokens is a map keyed
// by the token, and the config loader rejects a repeated key.
func TestShareTokenListedForTwoPoolsIsRejected(t *testing.T) {
	t.Parallel()
	var c config.RelayConfig
	err := yaml.Unmarshal([]byte("registry:\n  aquarius:\n    share_tokens:\n      S: P\n      S: Q\n"), &c)
	if err == nil {
		t.Fatal("a share token listed for two pools was accepted")
	}
	t.Logf("rejected: %v", err)
}

// The same for a discovered pool: a pool another pool lists as a reserve
// holds; it is not excluded.
func TestDiscoveredPoolListedByAnotherPoolHolds(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{AMMShareTokens: map[string]string{}}
	reg.markUnratified("P")
	prior := &bindings.LedgerState{Pools: []contracts.PoolState{
		{ContractID: "P", Reserves: []contracts.ReserveState{{AssetID: "X"}}},
		{ContractID: "Q", Reserves: []contracts.ReserveState{{AssetID: "P"}}},
	}}
	if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "P", Role: versions.RolePool, Reason: versions.ReasonUnknown}); got != nil {
		t.Errorf("pool P that pool Q lists excluded %v; it holds", got)
	}
	// Q already excluded: nothing else uses P, so P is excluded.
	prior.Excluded = map[string]string{"Q": "earlier"}
	if got := exclusionFor(reg, prior, &versions.RefusedError{Contract: "P", Role: versions.RolePool, Reason: versions.ReasonUnknown}); len(got) != 1 {
		t.Errorf("pool P listed only by an excluded pool: excluded %v, want P", got)
	}
}

package relay

import (
	"net/url"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/observability"
)

// RULE.md amendment (b): a configured pool excluded over a reserve asset
// reads unhealthy, and its record names the pool, the asset and the ledger.
// A discovered pool's exclusion over the same asset stays degraded.
func TestConfiguredPoolExcludedOverAnAssetReadsUnhealthy(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{AdapterID: "blend", ProtocolID: "blend", AMMShareTokens: map[string]string{},
		configured: map[string]struct{}{"PCONF": {}}}
	reg.markUnratified("PDISC")
	prior := &bindings.LedgerState{Pools: []contracts.PoolState{
		{ContractID: "PCONF", Reserves: []contracts.ReserveState{{AssetID: "ASSET"}}},
		{ContractID: "PDISC", Reserves: []contracts.ReserveState{{AssetID: "ASSET"}}},
	}}
	got := exclusionFor(reg, prior, &versions.RefusedError{Protocol: "blend", Contract: "ASSET", Role: versions.RoleAsset, Reason: versions.ReasonUnknown, Ledger: 4242})
	if r := got["PCONF"]; !strings.HasPrefix(r, "configured pool PCONF excluded over reserve asset ASSET at ledger 4242") {
		t.Fatalf("configured pool reason %q", r)
	}
	if r := got["PDISC"]; !strings.HasPrefix(r, "pool PDISC excluded over reserve asset ASSET at ledger 4242") {
		t.Fatalf("discovered pool reason %q", r)
	}

	svc := &Service{Health: &observability.HealthState{}}
	svc.announceExclusions(reg, map[string]string{"PDISC": got["PDISC"], "ASSET": got["ASSET"]})
	if snap := svc.Health.Snapshot(); snap.Status != "degraded" || len(snap.ConfiguredExcluded) != 0 {
		t.Fatalf("discovered pool only: status %q configured %v, want degraded and none", snap.Status, snap.ConfiguredExcluded)
	}
	svc.announceExclusions(reg, got)
	snap := svc.Health.Snapshot()
	if snap.Status != "unhealthy" || !strings.Contains(snap.ConfiguredExcluded["blend"]["PCONF"], "ASSET") {
		t.Fatalf("configured pool: status %q configured %v, want unhealthy naming the asset", snap.Status, snap.ConfiguredExcluded)
	}
	if code := observability.HealthCode(snap, url.Values{}); code != 200 {
		t.Fatalf("plain /healthz = %d, want 200 (a liveness probe must not restart the relay)", code)
	}
	if code := observability.HealthCode(snap, url.Values{"configured": {"fail"}}); code != 503 {
		t.Fatalf("/healthz?configured=fail = %d, want 503", code)
	}
}

// RULE.md T12: a configured contract excluded by a record from before it
// was configured holds its protocol; one excluded while configured (over an
// asset) does not hold (it reads unhealthy instead).
func TestConfiguredBeforeExclusion(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{configured: map[string]struct{}{"P1": {}, "P2": {}}}
	if id, ok := configuredBeforeExclusion(reg, map[string]string{"P1": "contract version refused: protocol=aquarius", "X": "y"}); !ok || id != "P1" {
		t.Fatalf("got %q %v, want P1", id, ok)
	}
	if _, ok := configuredBeforeExclusion(reg, map[string]string{"P2": "configured pool P2 excluded over reserve asset A at ledger 9: x", "X": "y"}); ok {
		t.Fatal("an exclusion recorded while configured must not hold")
	}
}

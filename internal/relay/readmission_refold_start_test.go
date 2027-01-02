package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// RULE.md E5, A5: only a load ends an exclusion. A pinned re-fold, whether it
// starts after the exclusion ledger, at it or before it, lifts nothing. The
// exclusion stays in force at the re-fold's start and after it.
func TestPinnedRefoldNeverLiftsAnExclusion(t *testing.T) {
	t.Parallel()
	for _, start := range []int64{15, 12, 11} {
		e := newExclusionRun(t, func(*exclusionRun) map[int64][]ledgerChange { return map[int64][]ledgerChange{} }, 10, 10)
		reg, ok := e.svc.Registry.Get("blend")
		if !ok || reg.Versions == nil {
			t.Fatal("no gated blend registration")
		}
		var stored []bindings.ConfigRecord
		stored = append(stored, state.ExclusionRecords(reg.Versions.Protocol(), nil, map[string]string{e.found: "unknown_version"}, 12)...)
		e.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return stored, nil }
		if err := e.svc.adoptHoldsForPinnedRefold(context.Background(), start); err != nil {
			t.Fatal(err)
		}
		for _, at := range []int64{12, 15, 20} {
			ex, err := e.svc.storedExclusionsAsOf(context.Background(), reg.Versions.Protocol(), nil, at)
			if err != nil {
				t.Fatal(err)
			}
			if _, still := ex[e.found]; !still {
				t.Fatalf("a pinned re-fold from %d: the exclusion recorded at 12 is not in force at %d (%v)", start, at, ex)
			}
		}
	}
}

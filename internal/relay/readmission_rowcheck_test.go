package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// RULE.md E5 (replaces TestReadmissionNeedsTheRowCheck): no fold decides a
// readmission. An exclusion recorded at 12 and recorded again at 15 by an
// earlier re-fold is in force from 12 on, through and after a pinned re-fold
// from 12. It ends only by a load.
func TestRecordedTwiceExclusionStaysThroughARefold(t *testing.T) {
	t.Parallel()
	e := newExclusionRun(t, func(*exclusionRun) map[int64][]ledgerChange { return map[int64][]ledgerChange{} }, 10, 10)
	reg, ok := e.svc.Registry.Get("blend")
	if !ok || reg.Versions == nil {
		t.Fatal("no gated blend registration")
	}
	var stored []bindings.ConfigRecord
	stored = append(stored, state.ExclusionRecords(reg.Versions.Protocol(), nil, map[string]string{e.found: "unknown_version"}, 12)...)
	stored = append(stored, state.ExclusionRecords(reg.Versions.Protocol(), nil, map[string]string{e.found: "unknown_version"}, 15)...)
	e.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return stored, nil }
	if err := e.svc.adoptHoldsForPinnedRefold(context.Background(), 12); err != nil {
		t.Fatal(err)
	}
	for _, at := range []int64{11, 12, 13, 15, 30} {
		ex, err := e.svc.storedExclusionsAsOf(context.Background(), reg.Versions.Protocol(), nil, at)
		if err != nil {
			t.Fatal(err)
		}
		if _, in := ex[e.found]; in != (at >= 12) {
			t.Fatalf("at %d: excluded=%v, want %v (%v)", at, in, at >= 12, ex)
		}
	}
}

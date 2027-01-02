package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// RULE.md T11: only a pinned re-fold from AT OR BEFORE the exclusion ledger
// may decide a readmission. The pool's rows stop at that ledger, so a re-fold
// that starts later would leave the gap unfilled. A re-fold from 15 over an
// exclusion recorded at 12 lifts nothing, even when the same exclusion was
// recorded again at 15 by an earlier re-fold. A re-fold from 12 lifts it.
func TestPinnedRefoldAfterTheExclusionLedgerLiftsNothing(t *testing.T) {
	t.Parallel()
	e := newExclusionRun(t, func(*exclusionRun) map[int64][]ledgerChange { return map[int64][]ledgerChange{} }, 10, 10)
	reg, ok := e.svc.Registry.Get("blend")
	if !ok || reg.Versions == nil {
		t.Fatal("no gated blend registration")
	}
	key := reg.Versions.Protocol() + "|" + e.found
	stored := []bindings.ConfigRecord{
		{Kind: state.ExclusionKind, EntityKey: key, Ledger: 12, Payload: []byte(`{"reason":"unknown_version"}`)},
		{Kind: state.ExclusionKind, EntityKey: key, Ledger: 15, Payload: []byte(`{"reason":"unknown_version"}`)},
	}
	e.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return stored, nil }

	if err := e.svc.liftExclusionsForRefold(context.Background(), 15); err != nil {
		t.Fatal(err)
	}
	if len(reg.liftedExclusions) != 0 {
		t.Fatalf("a re-fold from 15 lifted %v, though the exclusion has stood since 12", reg.liftedExclusions)
	}

	if err := e.svc.liftExclusionsForRefold(context.Background(), 12); err != nil {
		t.Fatal(err)
	}
	if len(reg.liftedExclusions) == 0 {
		t.Fatalf("a re-fold from 12 lifted nothing: it starts at the exclusion ledger")
	}
}

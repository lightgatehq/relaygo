package relay

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// RULE.md (c), T11: a pinned re-fold readmits an excluded contract only if
// it is shown to hold that contract's rows. That means records of it in the
// re-folded ledgers, a gold record of it at or before the readmission point,
// or the folded state carrying it. A re-fold that reaches the exclusion
// ledger with none of these keeps the contract excluded. It must not
// tombstone the exclusion. The same decision with a row present readmits it.
func TestReadmissionNeedsTheRowCheck(t *testing.T) {
	t.Parallel()
	e := newExclusionRun(t, func(*exclusionRun) map[int64][]ledgerChange { return map[int64][]ledgerChange{} }, 10, 10)
	reg, ok := e.svc.Registry.Get("blend")
	if !ok || reg.Versions == nil {
		t.Fatal("no gated blend registration")
	}
	key := reg.Versions.Protocol() + "|" + e.found
	lifted := bindings.ConfigRecord{Kind: state.ExclusionKind, EntityKey: key, Ledger: 12, Removed: true}

	// No row of it anywhere: it stays excluded, with no tombstone.
	reg.liftedExclusions, reg.readmitAt, reg.readmitSeen, reg.readmitKnown = []bindings.ConfigRecord{lifted}, 12, nil, nil
	next, tombs, err := e.svc.decideReadmissions(reg, &bindings.LedgerState{}, nil, 12)
	if err != nil {
		t.Fatalf("decide: %v", err)
	}
	if len(tombs) != 0 {
		t.Fatalf("readmitted %s with no row of it: tombstones %v", e.found, tombs)
	}
	if _, still := next.Excluded[e.found]; !still {
		t.Fatalf("%s not kept excluded after a re-fold that wrote no row of it", e.found)
	}

	// A gold record of it at or before the readmission point: readmitted.
	reg.liftedExclusions, reg.readmitAt, reg.readmitSeen, reg.readmitKnown = []bindings.ConfigRecord{lifted}, 12, nil, map[string]bool{e.found: true}
	_, tombs, err = e.svc.decideReadmissions(reg, &bindings.LedgerState{}, nil, 12)
	if err != nil {
		t.Fatalf("decide with a row: %v", err)
	}
	if len(tombs) != 1 || tombs[0].EntityKey != key {
		t.Fatalf("row present: tombstones %v, want the one for %s", tombs, key)
	}
}

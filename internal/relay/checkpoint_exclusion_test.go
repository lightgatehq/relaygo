package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// RULE.md T5/T10: exclusions are durable. A resume from a fold checkpoint
// BEHIND the resume point folds (checkpoint, resume] again. It is not a
// pinned re-fold, so it readmits nothing: an exclusion recorded inside that
// range stays in force in the restored state.
func TestCheckpointBehindTheResumePointKeepsLaterExclusions(t *testing.T) {
	t.Parallel()
	e := newExclusionRun(t, func(*exclusionRun) map[int64][]ledgerChange { return map[int64][]ledgerChange{} }, 10, 10)
	reg, ok := e.svc.Registry.Get("blend")
	if !ok || reg.Versions == nil {
		t.Fatal("no gated blend registration")
	}
	fp, err := RelayStateConfigFingerprint(e.svc.Config)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := encodeLedgerState(reg.AdapterID, 10, fp, &bindings.LedgerState{})
	if err != nil {
		t.Fatal(err)
	}
	e.svc.loadFoldCheckpointsFn = func(context.Context, string, int64) ([]orion.LoadedFoldCheckpoint, error) {
		return []orion.LoadedFoldCheckpoint{{CursorName: "main", AdapterID: cp.AdapterID, LedgerSeq: cp.LedgerSeq, StateVersion: cp.StateVersion,
			ConfigFingerprint: cp.ConfigFingerprint, StateJSON: cp.StateJSON, StateChecksum: cp.StateChecksum}}, nil
	}
	recs := state.ExclusionRecords(reg.Versions.Protocol(), nil, map[string]string{e.found: "unknown_version"}, 12)
	e.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return recs, nil }
	ledger, restored, err := e.svc.restoreFoldCheckpoint(context.Background(), 13)
	if err != nil || !restored || ledger != 10 {
		t.Fatalf("restore = %d %v %v", ledger, restored, err)
	}
	if reg.priorState == nil {
		t.Fatal("no restored state")
	}
	if _, in := reg.priorState.Excluded[e.found]; !in {
		t.Fatalf("exclusion of %s recorded at 12 dropped by a resume from the checkpoint at 10 (excluded = %v)", e.found, reg.priorState.Excluded)
	}
}

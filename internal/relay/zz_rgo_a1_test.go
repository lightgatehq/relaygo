package relay

import "testing"

// SUPERSEDED BY A1. These are the v3 copies of two earlier reviewer tests
// whose originals predate A1. Under
// RULE.md A1 a reserve asset is WATCHED: the relay does not check its build,
// so a refused asset excludes no pool and holds nothing. The incident job
// reports it. The scripts are the originals'; only the expectation flips.
// The reviewer decides whether that is right.

// v3 of TestRgoConfiguredPoolListsAlreadyExcludedAsset (superseded by A1).
func TestRgoV3ConfiguredPoolListsAlreadyExcludedAsset(t *testing.T) {
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
		s[11] = append(e.pool(t, e.found, e.sac), e.sacInstance(t, e.approvedSAC))
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA)}
		s[13] = []ledgerChange{e.relist(t, e.poolA, e.approvedSAC, e.sac)}
		s[14] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA)}
		s[15] = []ledgerChange{e.sacInstance(t, e.sac), e.write(t, e.poolA)}
		return s
	}
	e := newExclusionRun(t, script, 10, 15)
	e.svc.BuildSeeder = sacSeeder{e.sac}
	e.fold(t, 10, 10)
	e.discover(t, 11, e.found)
	e.fold(t, 11, 15)
	requireFolding(t, e.enforcementRun, "blend")
	if got := e.excluded(t); len(got) != 0 {
		t.Errorf("A1: an unapproved reserve asset excluded %v; a watched asset excludes nothing", got)
	}
	if h := e.svc.Health.Snapshot(); len(h.ConfiguredExcluded) != 0 {
		t.Errorf("A1: configured exclusions %v over a watched asset", h.ConfiguredExcluded)
	}
}

// v3 of TestRgoSecondConfiguredPoolListsExcludedAsset (superseded by A1).
func TestRgoV3SecondConfiguredPoolListsExcludedAsset(t *testing.T) {
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
		s[11] = []ledgerChange{e.relist(t, e.poolA, e.approvedSAC, e.sac), e.sacInstance(t, e.approvedSAC)}
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolB)}
		s[13] = []ledgerChange{e.relist(t, e.poolB, e.approvedSAC, e.sac)}
		s[14] = []ledgerChange{e.write(t, e.sac), e.sacInstance(t, e.sac), e.write(t, e.poolB)}
		return s
	}
	e := newExclusionRun(t, script, 10, 14)
	e.svc.BuildSeeder = sacSeeder{e.sac}
	e.fold(t, 10, 14)
	requireFolding(t, e.enforcementRun, "blend")
	if got := e.excluded(t); len(got) != 0 {
		t.Errorf("A1: an unapproved reserve asset excluded %v; a watched asset excludes nothing", got)
	}
}

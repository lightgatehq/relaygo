package i4

import "testing"

// TestDefaultGoldEntitiesCoverPostCollapseSurface pins the comparator surface to the
// post-collapse schema: current state is the three DISTINCT-ON views and history is
// the three per-ledger snapshot tables (now including the per-account summary). It
// also guards that no entity still names a dropped plain current-state table, which
// would 500 the comparator against a migrated DB.
func TestDefaultGoldEntitiesCoverPostCollapseSurface(t *testing.T) {
	present := map[string]bool{}
	for _, e := range defaultGoldEntities() {
		present[e.table] = true
	}

	for _, want := range []string{
		"blend_position_snapshots_current",
		"blend_reserve_snapshots_current",
		"position_summary_snapshots_current",
		"blend_position_snapshots",
		"blend_reserve_snapshots",
		"position_summary_snapshots",
	} {
		if !present[want] {
			t.Errorf("defaultGoldEntities is missing %q", want)
		}
	}

	for _, dropped := range []string{"positions", "reserves", "position_summaries"} {
		if present[dropped] {
			t.Errorf("defaultGoldEntities still references the dropped plain table %q", dropped)
		}
	}

	// The per-account summary is ledger-scoped exactly once (the history table) and
	// served once as a current view; the view must not be range-filtered.
	for _, e := range defaultGoldEntities() {
		if e.table == "position_summary_snapshots_current" && e.ledgerScoped {
			t.Error("the current summary view must not be ledger-scoped")
		}
		if e.table == "position_summary_snapshots" && !e.ledgerScoped {
			t.Error("the summary snapshot history must be ledger-scoped to the replay range")
		}
	}
}

// These tests exercise the I4 comparison engine — the assertions that decide whether the
// folded pipeline is deterministic and N-way consistent — entirely in memory, with no
// Postgres or docker. The full TestI4_DeterminismAndConformance harness is operator/docker
// gated and skips by default, so without these the byte-identical and union-equality criteria
// have no automatic verification in `go test ./...`. Here we build goldSnapshot fingerprints
// directly and prove the comparator passes on agreement and fails on every kind of drift.

type entityFixture struct {
	count int64
	sum   string
	hash  string
}

func makeSnapshot(entities map[string]entityFixture) *goldSnapshot {
	s := &goldSnapshot{
		counts: map[string]int64{},
		sums:   map[string]string{},
		hashes: map[string]string{},
	}
	for id, e := range entities {
		s.counts[id] = e.count
		s.sums[id] = e.sum
		s.hashes[id] = e.hash
	}
	s.digest = s.computeDigest()
	return s
}

func cloneFixtures(base map[string]entityFixture) map[string]entityFixture {
	out := make(map[string]entityFixture, len(base))
	for k, v := range base {
		out[k] = v
	}
	return out
}

func baseFixtures() map[string]entityFixture {
	return map[string]entityFixture{
		"positions\x1fblend\x1fpoolA":                {count: 8, sum: "1000\x1f2000", hash: "aaa"},
		"blend_reserve_snapshots\x1fblend\x1fpoolA":  {count: 4, sum: "500\x1f600\x1f1000000000000\x1f1000000000000", hash: "bbb"},
		"blend_position_snapshots\x1fblend\x1fpoolA": {count: 8, sum: "1000\x1f2000", hash: "ccc"},
	}
}

// TestByteIdenticalPassesOnIdenticalGold is the reference-run-twice leg: two runs of the
// same range into the same gold DB must produce a byte-identical fingerprint.
func TestByteIdenticalPassesOnIdenticalGold(t *testing.T) {
	a := makeSnapshot(baseFixtures())
	b := makeSnapshot(baseFixtures())
	if err := assertByteIdentical(a, b); err != nil {
		t.Fatalf("assertByteIdentical on identical gold returned error: %v", err)
	}
}

// TestByteIdenticalFailsOnEachKindOfDrift proves the leg catches a count drift, a summed-aggregate
// drift (equal counts but different sums — the exact case a count-only check would miss), and a
// content-hash drift (equal counts and sums but different rows).
func TestByteIdenticalFailsOnEachKindOfDrift(t *testing.T) {
	ref := makeSnapshot(baseFixtures())

	countDrift := cloneFixtures(baseFixtures())
	countDrift["positions\x1fblend\x1fpoolA"] = entityFixture{count: 9, sum: "1000\x1f2000", hash: "aaa"}
	if err := assertByteIdentical(ref, makeSnapshot(countDrift)); err == nil {
		t.Error("assertByteIdentical did not catch a row-count drift")
	}

	sumDrift := cloneFixtures(baseFixtures())
	sumDrift["positions\x1fblend\x1fpoolA"] = entityFixture{count: 8, sum: "1000\x1f2001", hash: "aaa"}
	if err := assertByteIdentical(ref, makeSnapshot(sumDrift)); err == nil {
		t.Error("assertByteIdentical did not catch a summed-aggregate drift at equal counts")
	}

	hashDrift := cloneFixtures(baseFixtures())
	hashDrift["positions\x1fblend\x1fpoolA"] = entityFixture{count: 8, sum: "1000\x1f2000", hash: "zzz"}
	if err := assertByteIdentical(ref, makeSnapshot(hashDrift)); err == nil {
		t.Error("assertByteIdentical did not catch a content-hash drift at equal counts and sums")
	}
}

// TestUnionEqualsReferencePassesWhenAllReplicasAgree is the N-way leg: N shared-nothing
// replicas replaying the same range must each collapse to exactly the reference fingerprint.
func TestUnionEqualsReferencePassesWhenAllReplicasAgree(t *testing.T) {
	ref := makeSnapshot(baseFixtures())
	replicas := []*goldSnapshot{makeSnapshot(baseFixtures()), makeSnapshot(baseFixtures())}
	if err := assertUnionEqualsReference(replicas, ref); err != nil {
		t.Fatalf("assertUnionEqualsReference on agreeing replicas returned error: %v", err)
	}
}

// TestUnionEqualsReferenceFailsWhenReplicasDisagree proves a single divergent replica (a
// non-deterministic fold on one node) breaks the union — the replicas carry conflicting
// signatures for an entity.
func TestUnionEqualsReferenceFailsWhenReplicasDisagree(t *testing.T) {
	ref := makeSnapshot(baseFixtures())
	diverged := cloneFixtures(baseFixtures())
	diverged["blend_reserve_snapshots\x1fblend\x1fpoolA"] = entityFixture{count: 4, sum: "500\x1f600\x1f1000000000000\x1f1000000000001", hash: "bbb"}
	replicas := []*goldSnapshot{makeSnapshot(baseFixtures()), makeSnapshot(diverged)}
	if err := assertUnionEqualsReference(replicas, ref); err == nil {
		t.Error("assertUnionEqualsReference did not catch replicas disagreeing on an entity")
	}
}

// TestUnionEqualsReferenceFailsWhenReplicasAgreeButDifferFromReference proves the leg is a real
// cross-check against the reference, not just a replica self-consistency check: replicas that
// agree with each other but differ from the reference still fail.
func TestUnionEqualsReferenceFailsWhenReplicasAgreeButDifferFromReference(t *testing.T) {
	ref := makeSnapshot(baseFixtures())
	shifted := cloneFixtures(baseFixtures())
	shifted["positions\x1fblend\x1fpoolA"] = entityFixture{count: 7, sum: "1000\x1f2000", hash: "aaa"}
	replicas := []*goldSnapshot{makeSnapshot(shifted), makeSnapshot(shifted)}
	if err := assertUnionEqualsReference(replicas, ref); err == nil {
		t.Error("assertUnionEqualsReference passed when replicas agreed with each other but differed from the reference")
	}
}

// TestUnionEqualsReferenceFailsWithNoReplicas guards the degenerate empty-replica input.
func TestUnionEqualsReferenceFailsWithNoReplicas(t *testing.T) {
	ref := makeSnapshot(baseFixtures())
	if err := assertUnionEqualsReference(nil, ref); err == nil {
		t.Error("assertUnionEqualsReference accepted an empty replica set")
	}
}

package relay

import (
	"context"
	"math/rand"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

func rgoModel(t *testing.T, maxL int64, pools []*modelPool, writes map[string][]bindings.ContractBuild) *modelRun {
	chain := &modelChain{tip: maxL, writes: map[string][]bindings.ContractBuild{}, pools: pools}
	for _, c := range realCases {
		chain.writes[c.contract] = []bindings.ContractBuild{{Executable: c.build, Ledger: 10}}
	}
	for id, w := range writes {
		chain.writes[id] = w
	}
	m := &modelRun{t: t, rng: rand.New(rand.NewSource(1)), chain: chain, approved: map[string]bool{}, pinned: map[string]bool{},
		verified: map[string]bool{}, excludedAt: map[string]int64{}, readmitOK: map[string]bool{}}
	m.e = &e2e{t: t, pool: newE2EPool(t), bundles: bundlesFor(t, 10, maxL, m.script(maxL))}
	return m
}

func (m *modelRun) rgoRun(start, end int64) *Service {
	m.t.Helper()
	m.chain.tip = end
	s := m.service(start, end, &modelEndpoint{chain: m.chain, mode: "good"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Run(ctx); err != nil {
		m.t.Fatalf("run %d..%d: %v", start, end, err)
	}
	return s
}

// A pinned re-fold starting inside a standing exclusion, after approval.
func TestRgoPinnedStartInsideStandingExclusion(t *testing.T) {
	p := &modelPool{c: modelPoolCase(0), deployed: 12}
	m := rgoModel(t, 24, []*modelPool{p}, map[string][]bindings.ContractBuild{p.c.contract: {{Executable: buildUnknown, Ledger: 12}, {Executable: buildUnknown, Ledger: 22}}})
	m.rgoRun(10, 16)
	t.Logf("exclusion after first run: %d rows=%v", m.exclusion("aquarius", p.c.contract), m.poolRows(p.c.contract, 0, 99))
	m.approved[buildUnknown] = true
	m.rgoRun(15, 20)
	reg := m.exclusion("aquarius", p.c.contract)
	rows := m.poolRows(p.c.contract, 0, 99)
	live := m.service(0, 20, &modelEndpoint{chain: m.chain, mode: "good"})
	if err := live.seedConfigState(context.Background(), 20); err != nil {
		t.Fatal(err)
	}
	lr, _ := live.Registry.Get("aquarius")
	_, liveEx := lr.priorState.Excluded[p.c.contract]
	t.Logf("a live start at 20 excludes the pool: %v", liveEx)
	s := m.rgoRun(0, 24)
	var nb int
	_ = m.e.pool.QueryRow(context.Background(), `SELECT count(*) FROM relay_contract_builds WHERE contract_id=$1 AND NOT removed`, p.c.contract).Scan(&nb)
	t.Logf("trusted build rows of the excluded pool: %d", nb)
	a, _ := s.Registry.Get("aquarius")
	if a.priorState != nil {
		if _, out := a.priorState.Excluded[p.c.contract]; !out && m.exclusion("aquarius", p.c.contract) > 0 {
			_, carried := a.priorState.Builds[p.c.contract]
			t.Errorf("exclusion on record at %d, but the running fold no longer excludes the pool (build carried=%v)", m.exclusion("aquarius", p.c.contract), carried)
		}
	}
	var ex any
	if a.priorState != nil {
		ex = a.priorState.Excluded
	}
	t.Logf("exclusion stands at %d; rows after pinned-from-15 = %v; after restart rows=%v excluded=%v", reg, rows, m.poolRows(p.c.contract, 0, 99), ex)
	if reg > 0 && len(rows) > 0 {
		t.Errorf("EXCLUDED pool (since %d, still on record) got gold rows %v from a pinned start inside the exclusion", reg, rows)
	}
}

func rgoQuiet(t *testing.T, chunks int, sprint bool) {
	// blend: approved at 10, upgraded to unknown at 14 (skipped ledger), silent 14..20, writes at 21
	script := ledgerScript{}
	for seq := int64(10); seq <= 23; seq++ {
		var w []ledgerChange
		for i, c := range realCases {
			if seq == 10 || (i > 0 && seq == 15) {
				w = append(w, ledgerChange{entry: instanceEntry(t, c.hash(t), c.build), created: seq == 10})
			}
			if i > 0 || seq <= 13 || seq >= 21 {
				w = append(w, c.write(t))
			}
		}
		if seq == 14 {
			w = append(w, realCases[0].instance(t, buildUnknown))
		}
		script[seq] = map[string][]ledgerChange{"all": w}
	}
	e := &e2e{t: t, pool: newE2EPool(t), bundles: bundlesFor(t, 10, 23, script)}
	e.mustRun(e2eOpt{start: 10, end: 13})
	s := e.service(e2eOpt{start: 15, end: 20, chunks: chunks})
	if sprint {
		no := false
		s.Config.Replay.GoldWrites = &no
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Run(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	m, bound, _ := s.Store.BuildsVerifiedThrough(context.Background(), "main")
	t.Logf("after pinned 15..20: marker=%d bound=%v stored blend build removed=%v", m, bound, e.latestBuildRemoved("blend", realCases[0].contract))
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	s2 := e.mustRun(e2eOpt{end: 23})
	b, _ := s2.Registry.Get("blend")
	if b.hold == nil {
		t.Errorf("blend folded 21..23 on build %s installed at the skipped ledger 14: stale build trusted", short(buildUnknown))
	}
}

func TestRgoSkippedUpgradePinnedSerial(t *testing.T)  { rgoQuiet(t, 0, false) }
func TestRgoSkippedUpgradePinnedChunked(t *testing.T) { rgoQuiet(t, 2, false) }
func TestRgoSkippedUpgradePinnedSprint(t *testing.T)  { rgoQuiet(t, 0, true) }

// The seed step and a pending discovered pool nobody could read.
func TestRgoSeedStepNamesDiscoveredPool(t *testing.T) {
	p := &modelPool{c: modelPoolCase(0), deployed: 15}
	m := rgoModel(t, 24, []*modelPool{p}, map[string][]bindings.ContractBuild{p.c.contract: {{Executable: buildUnknown, Ledger: 15}}})
	m.rgoRun(10, 13)
	m.gap("gap", 17)
	m.chain.tip = 18
	for _, mode := range []string{"good", "partial"} {
		ep := &modelEndpoint{chain: m.chain, mode: mode, drop: map[string]bool{p.c.contract: true}}
		reports, err := m.service(0, 18, ep).SeedContractBuilds(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		_, out := SeedStepOutcome(reports)
		t.Logf("outcome: %v", out)
		named := false
		for _, r := range reports {
			for _, en := range r.Entries {
				named = named || en.Contract == p.c.contract
			}
		}
		t.Logf("mode=%s exit=%d pool named=%v", mode, SeedExitCode(out), named)
		if SeedExitCode(out) == 0 {
			t.Errorf("mode=%s: exit 0 with discovered pool on %s build unlisted", mode, map[string]string{"good": "a REFUSED", "partial": "an UNVERIFIED"}[mode])
		}
		// The exit alone is not enough: another contract can give it. The
		// pool itself must be named in the report.
		if !named {
			t.Errorf("mode=%s: discovered pool %s not named in the seed report", mode, p.c.contract[:8])
		}
	}
}

// A good, approved token excluded with a bad pool; a configured pool then lists it.
func TestRgoApprovedAssetLostAfterOutsiderExclusion(t *testing.T) {
	good := blendReserveSACs[1]
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		s := map[int64][]ledgerChange{}
		s[10] = append(e.pool(t, e.poolA, e.approvedSAC), e.pool(t, e.poolB, e.approvedSAC)...)
		s[11] = append(e.pool(t, e.found, e.sac, good), e.sacInstance(t, e.approvedSAC))
		s[12] = []ledgerChange{e.write(t, e.sac), e.write(t, e.poolA)}
		s[13] = []ledgerChange{e.relist(t, e.poolA, e.approvedSAC, good)}
		s[14] = []ledgerChange{e.sacInstance(t, good), e.write(t, e.poolA)}
		return s
	}
	e := newExclusionRun(t, script, 10, 14)
	e.svc.BuildSeeder = sacSeeder{e.sac}
	e.fold(t, 10, 10)
	e.discover(t, 11, e.found)
	e.fold(t, 11, 14)
	r, _ := e.svc.Registry.Get("blend")
	_, build := r.priorState.Builds[good]
	_, ex := r.priorState.Excluded[good]
	t.Logf("good token excluded=%v build recorded after its instance write=%v status=%q", ex, build, e.svc.Health.Snapshot().Status)
	if ex {
		t.Errorf("approved token %s listed by configured pool A stays excluded: its writes are dropped", good[:8])
	}
}

// Held protocol, unapproved upgrade inside the held range, then a short gap: does the lake check see it?
func TestRgoSeedStepHeldProtocolLakeGap(t *testing.T) {
	e := newE2E(t, 20, map[int64]string{12: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 14})
	e.requireHeldAt("blend", 11)
	e.exec(`UPDATE cursors SET ledger = 16 WHERE name = 'main'`)
	s := e.service(e2eOpt{end: 20, seeder: entriesSeeder{}, gap: e.lake(100)})
	reports, err := s.SeedContractBuilds(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, out := SeedStepOutcome(reports)
	for _, r := range reports {
		for _, en := range r.Entries {
			if en.Contract == realCases[0].contract {
				t.Logf("blend verdict=%s exec=%s; chain runs %s since 12; exit=%d", en.Verdict, short(en.Executable), short(buildUnknown), SeedExitCode(out))
				if en.Verdict == verdictStored && versions.Executable(en.Executable) != buildUnknown {
					t.Errorf("seed step reports blend's pre-upgrade build as verified at 16")
				}
			}
		}
	}
}

// everything the relay asks for has an approved, old entry except the pool.
type rgoAll struct {
	reg  *Registry
	skip string
	m    *modelChain
}

func (a rgoAll) SeedBuilds(_ context.Context, ids []string, l int64) (versions.Builds, error) {
	out := versions.Builds{}
	for _, id := range ids {
		if id == a.skip {
			continue
		}
		if b, ok := a.m.at(id, l); ok {
			out[id] = b
			continue
		}
		for _, reg := range a.reg.All() {
			if reg.Versions == nil {
				continue
			}
			if role, ok := reg.Versions.RoleOf(id); ok {
				for _, al := range reg.Versions.Policy().ForRole(role) {
					if al.Contract == "" || al.Contract == id {
						ex := al.Hash
						if al.StellarAsset {
							ex = versions.StellarAsset
						}
						out[id] = bindings.ContractBuild{Executable: ex, Ledger: 1}
						break
					}
				}
			}
		}
	}
	return out, nil
}

func TestRgoSeedExitZeroWithUnreadDiscoveredPool(t *testing.T) {
	p := &modelPool{c: modelPoolCase(0), deployed: 15}
	m := rgoModel(t, 24, []*modelPool{p}, map[string][]bindings.ContractBuild{p.c.contract: {{Executable: buildUnknown, Ledger: 15}}})
	m.rgoRun(10, 13)
	m.gap("gap", 17)
	m.chain.tip = 18
	svc := m.service(0, 18, nil)
	svc.BuildSeeder = rgoAll{svc.Registry, p.c.contract, m.chain}
	reports, err := svc.SeedContractBuilds(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, out := SeedStepOutcome(reports)
	t.Logf("exit=%d %v", SeedExitCode(out), out)
	if SeedExitCode(out) == 0 {
		t.Errorf("seed step exits 0 although discovered pool %s (in discovered_contracts, build unknown and unread) is not verified or listed", p.c.contract[:8])
	}
}

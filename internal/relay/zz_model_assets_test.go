package relay

// Model test for RULE.md (c-asset): assets shared by pools.
//
// A random Blend history over two CONFIGURED pools (A, B) and one
// DISCOVERED pool, sharing three reserve assets: two approved SACs and one
// SAC no allowance names (refused when its build is read). Pools relist
// their reserves at random even ledgers; assets and pools write at odd
// ledgers.
//
// Reference model (RULE.md A1, superseding the step-1 AS1-AS5): reserve
// assets are WATCHED.
//
//	W1 no asset, approved or refused, is ever excluded;
//	W2 no pool is excluded for listing an asset, configured or not;
//	W3 an asset never holds Blend.
//
// The step-1 observers (AS1-AS5) predate A1 and are not part of this test.
//
// MODEL_SEQS sequences from MODEL_SEED (as the main model). No database.

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

type assetModel struct {
	t            *testing.T
	rng          *rand.Rand
	e            *exclusionRun
	good         string
	maxL         int64
	found        int64                         // ledger the discovered pool is created (and discovered)
	lists        map[string]map[int64][]string // pool -> ledger -> reserves set at that ledger
	sacWrites    map[int64]bool
	goodInstance int64
	trace        []string
}

func (a *assetModel) listAt(pool string, l int64) []string {
	var cur []string
	var at int64 = -1
	for ll, list := range a.lists[pool] {
		if ll <= l && ll > at {
			at, cur = ll, list
		}
	}
	return cur
}

func has(list []string, id string) bool {
	for _, x := range list {
		if x == id {
			return true
		}
	}
	return false
}

func (a *assetModel) pools() []string {
	e := a.e
	return []string{e.poolA, e.poolB, e.found}
}

func runAssetSequence(t *testing.T, seed int64) []modelFailure {
	rng := rand.New(rand.NewSource(seed))
	a := &assetModel{t: t, rng: rng, good: blendReserveSACs[1], lists: map[string]map[int64][]string{}, sacWrites: map[int64]bool{}}
	a.maxL = 21 + int64(rng.Intn(8))*2 // odd
	a.found = 11 + int64(rng.Intn(int((a.maxL-15)/2)))*2
	a.goodInstance = 10 + int64(rng.Intn(int(a.maxL-10)))
	_ = rng.Intn(4)    // keeps the draw sequence aligned with the main model
	autoRatify := true // the #183 line binds every discovery
	var fails []modelFailure
	fail := func(rule, format string, args ...any) {
		fails = append(fails, modelFailure{rule, fmt.Sprintf(format, args...)})
	}
	script := func(e *exclusionRun) map[int64][]ledgerChange {
		a.e = e
		assets := []string{e.approvedSAC, a.good, e.sac}
		pick := func() []string {
			out := []string{e.approvedSAC}
			for _, x := range assets[1:] {
				if rng.Intn(2) == 0 {
					out = append(out, x)
				}
			}
			return out
		}
		s := map[int64][]ledgerChange{}
		for _, p := range []string{e.poolA, e.poolB} {
			a.lists[p] = map[int64][]string{10: {e.approvedSAC}}
			s[10] = append(s[10], e.pool(t, p, e.approvedSAC)...)
		}
		s[11] = append(s[11], e.sacInstance(t, e.approvedSAC))
		fl := pick()
		a.lists[e.found] = map[int64][]string{a.found: fl}
		s[a.found] = append(s[a.found], e.pool(t, e.found, fl...)...)
		a.trace = append(a.trace, fmt.Sprintf("discovered pool %s created at %d listing %v (auto_ratify=%v)", short(e.found), a.found, shorts(fl), autoRatify))
		for l := int64(11); l <= a.maxL; l++ {
			if l == a.goodInstance {
				s[l] = append(s[l], e.sacInstance(t, a.good))
			}
			if l == a.found || l == 11 {
				continue
			}
			if l%2 == 0 {
				for _, p := range a.pools() {
					if p == e.found && l < a.found {
						continue
					}
					if rng.Intn(10) < 3 {
						list := pick()
						a.lists[p][l] = list
						s[l] = append(s[l], e.relist(t, p, list...))
						a.trace = append(a.trace, fmt.Sprintf("%d: %s relists %v", l, short(p), shorts(list)))
					}
				}
				continue
			}
			if rng.Intn(10) < 7 {
				s[l] = append(s[l], e.write(t, e.sac))
				a.sacWrites[l] = true
			}
			if rng.Intn(2) == 0 {
				s[l] = append(s[l], e.write(t, a.good))
			}
			s[l] = append(s[l], e.write(t, e.approvedSAC))
			for _, p := range a.pools() {
				if p == e.found && l < a.found {
					continue
				}
				s[l] = append(s[l], e.write(t, p))
			}
		}
		return s
	}
	e := newExclusionRun(t, script, 10, a.maxL)
	e.svc.BuildSeeder = sacsSeeder{e.sac, e.approvedSAC, a.good}
	e.fold(t, 10, a.found-1)
	e.discover(t, a.found, e.found)
	e.fold(t, a.found, a.maxL)

	// the refusal: the refused asset's first write while a watched pool lists it
	var refusedAt int64
	for l := int64(11); l <= a.maxL && refusedAt == 0; l++ {
		if !a.sacWrites[l] {
			continue
		}
		for _, p := range a.pools() {
			if p == e.found && (l < a.found || !autoRatify) {
				continue
			}
			if has(a.listAt(p, l), e.sac) {
				refusedAt = l
			}
		}
	}
	a.trace = append(a.trace, fmt.Sprintf("model: refused asset %s refused at %d (0: never)", short(e.sac), refusedAt))
	excluded := e.excluded(t)
	snap := e.svc.Health.Snapshot()
	configured := map[string]bool{e.poolA: true, e.poolB: true}
	// A1: reserve assets are WATCHED. The relay does not check their builds:
	// no asset, approved or refused, is excluded, no pool is excluded for
	// listing one, and nothing holds. The incident job reports the build.
	_ = configured
	_ = snap
	for _, id := range []string{e.approvedSAC, a.good, e.sac} {
		if _, ex := excluded[id]; ex {
			fail("W1", "watched asset %s is excluded: %s", short(id), firstLine(excluded[id]))
		}
	}
	for _, p := range a.pools() {
		if _, ex := excluded[p]; ex {
			fail("W2", "pool %s (configured=%v) is excluded over a watched asset: %s", short(p), configured[p], firstLine(excluded[p]))
		}
	}
	if reg, _ := e.svc.Registry.Get("blend"); reg.hold != nil {
		fail("W3", "a watched asset holds blend: %v", reg.hold.Refusal)
	}
	if len(fails) > 0 {
		var ex []string
		for id := range excluded {
			ex = append(ex, short(id))
		}
		sort.Strings(ex)
		t.Logf("seed %d: pools A=%s B=%s found=%s; assets ok=%s good=%s refused=%s; good instance at %d; excluded at the end %v\n  %s",
			seed, short(e.poolA), short(e.poolB), short(e.found), short(e.approvedSAC), short(a.good), short(e.sac), a.goodInstance, ex, strings.Join(a.trace, "\n  "))
	}
	return fails
}

// sacsSeeder is an endpoint that reads each given contract as a Stellar
// Asset Contract (installed long before the range).
type sacsSeeder []string

func (s sacsSeeder) SeedBuilds(_ context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	out := versions.Builds{}
	for _, id := range contracts {
		if has(s, id) {
			out[id] = bindings.ContractBuild{Executable: versions.StellarAsset, Ledger: 1}
		}
	}
	return out, nil
}

func shorts(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = short(id)
	}
	return out
}

func TestZZModelSharedAssets(t *testing.T) {
	seqs := envInt("MODEL_SEQS", 40)
	base := int64(envInt("MODEL_SEED", 1))
	byRule := map[string]int{}
	first := map[string]string{}
	failed := 0
	for i := 0; i < seqs; i++ {
		seed := base + int64(i)
		var fails []modelFailure
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			fails = runAssetSequence(t, seed)
			for _, f := range fails {
				t.Errorf("%s: %s", f.rule, f.msg)
			}
		})
		if len(fails) > 0 {
			failed++
		}
		for _, f := range fails {
			byRule[f.rule]++
			if _, ok := first[f.rule]; !ok {
				first[f.rule] = fmt.Sprintf("seed %d: %s", seed, f.msg)
			}
		}
	}
	var rules []string
	for r := range byRule {
		rules = append(rules, r)
	}
	sort.Strings(rules)
	t.Logf("MODEL-ASSETS SUMMARY: %d sequences from seed %d; %d sequences failed", seqs, base, failed)
	for _, r := range rules {
		t.Logf("MODEL-ASSETS %s: %d failure(s); first: %s", r, byRule[r], first[r])
	}
}

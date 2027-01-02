package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// Closes the hole in TestRgoSeedStepNamesDiscoveredPool: that test passes
// on exit != 0 alone, and the exit came from the unverified router, not the
// pool. Here every other watched contract is answered (rgoAll skips only
// the pool), so a non-zero exit can only come from the pool, and the pool
// must be NAMED in the report as unverified.
func TestRgoSeedStepNamesTheUnreadDiscoveredPool(t *testing.T) {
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
	verdict := ""
	others := 0
	for _, r := range reports {
		for _, en := range r.Entries {
			switch {
			case en.Contract == p.c.contract:
				verdict = en.Verdict
			case en.Verdict == verdictUnverified || en.Verdict == verdictRefused:
				others++
			}
		}
	}
	t.Logf("exit=%d pool verdict=%q other unverified/refused=%d", SeedExitCode(out), verdict, others)
	if others != 0 {
		t.Fatalf("setup: %d other contracts unverified or refused; the exit would not isolate the pool", others)
	}
	if verdict != verdictUnverified {
		t.Errorf("discovered pool %s not named unverified in the seed report (verdict %q)", p.c.contract[:8], verdict)
	}
	if SeedExitCode(out) != 3 {
		t.Errorf("seed exit %d, want 3 (UNVERIFIED) from the pool alone", SeedExitCode(out))
	}
}

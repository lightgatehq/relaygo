package relay

import (
	"errors"
	"strings"
	"testing"
)

// The migration step's exit (RULE.md): refused 4, unverified 3, a failed
// step 1, usage 2. A refused build exits 4. An
// unverified contract has no trusted build (its stored one is removed), so
// the step does not pass silently either: it names every unverified contract
// and exits 3, distinct from a refusal. Only a fully verified report exits 0.
func TestSeedStepOutcomeSeparatesRefusedFromUnverified(t *testing.T) {
	unverified := []BuildReport{{Protocol: "blend", Ledger: 66140000, Entries: []BuildVerdict{
		{Protocol: "blend", Contract: "CAFJ", Verdict: verdictUnverified},
		{Protocol: "blend", Contract: "CALI", Verdict: verdictUnverified},
		{Protocol: "blend", Contract: "CAJJ", Verdict: verdictSeeded},
	}}}
	warning, err := SeedStepOutcome(unverified)
	var uv *SeedUnverifiedError
	if !errors.As(err, &uv) || SeedExitCode(err) != SeedExitUnverified {
		t.Fatalf("unverified only: (%v, exit %d), want a SeedUnverifiedError and exit %d", err, SeedExitCode(err), SeedExitUnverified)
	}
	for _, want := range []string{"blend/CAFJ", "blend/CALI", "no trusted build"} {
		if !strings.Contains(err.Error(), want) || !strings.Contains(warning, want) {
			t.Errorf("unverified outcome %q / warning %q lacks %q", err, warning, want)
		}
	}
	if strings.Contains(err.Error(), "CAJJ") {
		t.Errorf("unverified outcome names the seeded CAJJ: %q", err)
	}

	refused := append(unverified, BuildReport{Protocol: "aquarius", Ledger: 66140000, Entries: []BuildVerdict{
		{Protocol: "aquarius", Contract: "CROUTER", Verdict: verdictRefused},
	}})
	warning, err = SeedStepOutcome(refused)
	var rf *SeedRefusedError
	if !errors.As(err, &rf) || SeedExitCode(err) != SeedExitRefused || !strings.Contains(err.Error(), "aquarius/CROUTER") {
		t.Fatalf("refused: (%v, exit %d), want a SeedRefusedError naming aquarius/CROUTER and exit %d", err, SeedExitCode(err), SeedExitRefused)
	}
	if !strings.Contains(warning, "blend/CAFJ") {
		t.Errorf("refused report still lists its unverified contracts in the warning: %q", warning)
	}

	if w, err := SeedStepOutcome([]BuildReport{{Protocol: "blend", Entries: []BuildVerdict{{Contract: "CAJJ", Verdict: verdictStored}}}}); w != "" || err != nil || SeedExitCode(err) != 0 {
		t.Fatalf("all verified: (%q, %v), want silence and exit 0", w, err)
	}
	if SeedExitRefused != 4 || SeedExitUnverified != 3 || SeedExitFailed != 1 {
		t.Fatalf("exit codes %d/%d/%d, want 4/3/1", SeedExitRefused, SeedExitUnverified, SeedExitFailed)
	}
	if SeedExitCode(errors.New("database down")) != SeedExitFailed {
		t.Fatal("a failed step must exit 1")
	}
}

package relay

import (
	"strings"
	"testing"
)

// The migration step's exit: a refused build stops the step (exit 1); an
// unverified one does not. An unverified contract does not hold its protocol
// at start: its next instance write establishes its build, and only a data
// write that comes first refuses as a missing build. Saying "hold at start"
// and exiting 1 for it sent operators after a problem the relay does not
// have (the feeds CAFJ/CALI, last written after the cursor, are unverified
// on every Blend seed and verify themselves on their next round).
func TestSeedStepOutcomeSeparatesRefusedFromUnverified(t *testing.T) {
	unverified := []BuildReport{{Protocol: "blend", Ledger: 66140000, Entries: []BuildVerdict{
		{Protocol: "blend", Contract: "CAFJ", Verdict: verdictUnverified},
		{Protocol: "blend", Contract: "CALI", Verdict: verdictUnverified},
		{Protocol: "blend", Contract: "CAJJ", Verdict: verdictSeeded},
	}}}
	warning, err := SeedStepOutcome(unverified)
	if err != nil {
		t.Fatalf("unverified only: step failed (%v), want success with a warning", err)
	}
	for _, want := range []string{"2 contract(s) unverified", "instance write", "missing build"} {
		if !strings.Contains(warning, want) {
			t.Errorf("unverified warning %q lacks %q", warning, want)
		}
	}
	if strings.Contains(warning, "hold at start") {
		t.Errorf("unverified warning %q says the protocol holds at start; it does not", warning)
	}

	refused := append(unverified, BuildReport{Protocol: "aquarius", Ledger: 66140000, Entries: []BuildVerdict{
		{Protocol: "aquarius", Contract: "CROUTER", Verdict: verdictRefused},
	}})
	_, err = SeedStepOutcome(refused)
	if err == nil || !strings.Contains(err.Error(), "1 contract(s) refused") {
		t.Fatalf("refused: err = %v, want the step to fail naming 1 refused contract", err)
	}

	if w, err := SeedStepOutcome([]BuildReport{{Protocol: "blend", Entries: []BuildVerdict{{Contract: "CAJJ", Verdict: verdictStored}}}}); w != "" || err != nil {
		t.Fatalf("all verified: (%q, %v), want silence", w, err)
	}
}

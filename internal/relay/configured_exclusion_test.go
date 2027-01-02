package relay

import (
	"testing"
)

// RULE.md E2: a configured contract that is excluded holds its protocol,
// whatever the record's reason (a reserve asset no longer excludes, A1).
func TestConfiguredBeforeExclusion(t *testing.T) {
	t.Parallel()
	reg := &AdapterRegistration{configured: map[string]struct{}{"P1": {}, "P2": {}}}
	if id, ok := configuredBeforeExclusion(reg, map[string]string{"P1": "contract version refused: protocol=aquarius", "X": "y"}); !ok || id != "P1" {
		t.Fatalf("got %q %v, want P1", id, ok)
	}
	if id, ok := configuredBeforeExclusion(reg, map[string]string{"P2": "configured pool P2 excluded over reserve asset A at ledger 9: x", "X": "y"}); !ok || id != "P2" {
		t.Fatalf("got %q %v: a configured pool excluded by an old asset record must hold", id, ok)
	}
}

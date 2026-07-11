package relay

import (
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/db"
)

func TestValidateContiguousBundles(t *testing.T) {
	bundles := []*db.RawLedgerBundle{{LedgerSeq: 100}, {LedgerSeq: 101}, {LedgerSeq: 102}}
	if err := validateContiguousBundles(bundles, 100); err != nil {
		t.Fatalf("contiguous bundles rejected: %v", err)
	}
	bundles[1].LedgerSeq = 102
	err := validateContiguousBundles(bundles, 100)
	if err == nil || !strings.Contains(err.Error(), "got 102, want 101") {
		t.Fatalf("gap was not rejected precisely: %v", err)
	}
}

func TestValidateContiguousBundlesRejectsNil(t *testing.T) {
	if err := validateContiguousBundles([]*db.RawLedgerBundle{nil}, 55); err == nil {
		t.Fatal("nil bundle should fail")
	}
}

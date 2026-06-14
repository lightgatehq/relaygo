package state

import (
	"errors"
	"testing"
)

func TestIsCoverageUnavailable(t *testing.T) {
	err := &CoverageUnavailableError{
		Table:     "relay_blend_state_snapshots",
		LedgerSeq: 123,
	}
	if !IsCoverageUnavailable(err) {
		t.Fatalf("expected coverage error to be detected")
	}
	if IsCoverageUnavailable(errors.New(err.Error())) {
		t.Fatalf("expected plain string match not to count as coverage error")
	}
}

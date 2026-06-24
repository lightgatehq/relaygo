package state

import (
	"errors"
	"testing"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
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

func TestScopedBlendEventsExtractsTouchedAddressesAndContracts(t *testing.T) {
	t.Parallel()

	wallet := "GACMZD5VJXTRLKVET72CETCYKELPNCOTTBDC6DHFEUPLG5DHEK534JQX"
	pool := "CDSYOAVXFY7SM5S64IZPPPYB4GVGGLMQVFREPSQQEZVIWXX5R23G4QSU"
	backstop := "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7"

	got := scopedBlendEvents([]contractsv1.RawEventEnvelope{{
		ContractID: pool,
		Topic:      "supply " + wallet + " " + backstop,
	}})
	if _, ok := got.addresses[wallet]; !ok {
		t.Fatalf("expected wallet to be scoped")
	}
	if _, ok := got.contracts[pool]; !ok {
		t.Fatalf("expected event contract to be scoped")
	}
	if _, ok := got.contracts[backstop]; !ok {
		t.Fatalf("expected topic contract to be scoped")
	}
}

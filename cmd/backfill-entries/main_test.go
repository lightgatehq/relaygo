package main

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// Key/value XDR lifted from the golden enrollment fixture
// (internal/relay/testdata/position_entry_enrollment_changes.json) — a real
// Positions key for CA4DRX…ZBIS and a real empty-map Positions value.
const (
	testWallet   = "CA4DRXJSNICCAFVEN2LP3TO5FX7QL4ZYQ3YUTSCLXCUVUXLTQ4VPZBIS"
	testKeyXDR   = "AAAAEAAAAAEAAAACAAAADwAAAAlQb3NpdGlvbnMAAAAAAAASAAAAATg43TJqBCAWpG6W/c3dLf8F8ziG8UnIS7ipWl1zhyr8"
	testValueXDR = "AAAAEQAAAAEAAAADAAAADwAAAApjb2xsYXRlcmFsAAAAAAARAAAAAQAAAAAAAAAPAAAAC2xpYWJpbGl0aWVzAAAAABEAAAABAAAAAAAAAA8AAAAGc3VwcGx5AAAAAAARAAAAAQAAAAA="

	poolA = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	poolB = "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS"
)

func liveWrite(pool string) bindings.ContractDataChange {
	value := testValueXDR
	return bindings.ContractDataChange{
		ContractID: pool,
		KeyXDR:     testKeyXDR,
		ValueXDR:   &value,
		ChangeType: "LedgerEntryChangeTypeLedgerEntryUpdated",
		Live:       true,
	}
}

func evicted(pool string) bindings.ContractDataChange {
	return bindings.ContractDataChange{
		ContractID: pool,
		KeyXDR:     testKeyXDR,
		ChangeType: "evicted",
		Live:       false,
	}
}

// A wallet holding Positions entries in TWO pools has one merged, wallet-keyed
// write list in the census artifact — its global last write names only one
// pool. Folding every indexed ledger must still yield per-(wallet, pool) rows
// with per-pool first/last attribution: the non-final pool gets its own rows
// (the defect was zero), and the 'live' seed lands on the pool that was
// actually written first for that pool, not on the final-matched one.
func TestCensusFoldMultiPoolWallet(t *testing.T) {
	pins := map[string]struct{}{poolA: {}, poolB: {}}
	spans := map[[2]string]*entrySpan{}

	// Merged wallet write list {100, 200, 300}: pool A written at 100,
	// pool B at 200, pool B evicted at 300 (the wallet's global last).
	foldPositionsChanges(spans, 100, []bindings.ContractDataChange{liveWrite(poolA)}, pins)
	foldPositionsChanges(spans, 200, []bindings.ContractDataChange{liveWrite(poolB)}, pins)
	foldPositionsChanges(spans, 300, []bindings.ContractDataChange{evicted(poolB)}, pins)

	want := []orion.PositionEntryWrite{
		{Address: testWallet, Protocol: protocol, Contract: poolA, LedgerSeq: 100, Status: "live"},
		{Address: testWallet, Protocol: protocol, Contract: poolB, LedgerSeq: 200, Status: "live"},
		{Address: testWallet, Protocol: protocol, Contract: poolB, LedgerSeq: 300, Status: "archived"},
	}
	got := emitEntries(spans)
	if len(got) != len(want) {
		t.Fatalf("emitEntries returned %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// Unpinned pools and non-Positions keys stay out of the spans; within one
// ledger the last change for a pair wins, matching the fold's disposition.
func TestCensusFoldFiltersAndLastWriteWins(t *testing.T) {
	pins := map[string]struct{}{poolA: {}}
	spans := map[[2]string]*entrySpan{}

	notPositions := liveWrite(poolA)
	notPositions.KeyXDR = "AAAADwAAAAlQb3NpdGlvbnMA" // bare Symbol, not the Vec form
	foldPositionsChanges(spans, 100, []bindings.ContractDataChange{
		liveWrite(poolB), // unpinned
		notPositions,
		liveWrite(poolA),
		evicted(poolA), // later in stream order: wins the ledger
	}, pins)

	got := emitEntries(spans)
	want := orion.PositionEntryWrite{Address: testWallet, Protocol: protocol, Contract: poolA, LedgerSeq: 100, Status: "archived"}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("emitEntries = %+v, want exactly [%+v]", got, want)
	}
}

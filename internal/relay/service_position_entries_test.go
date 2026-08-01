package relay

import (
	"context"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestEntryWritesBufferOnLegLessLedger is the service-level regression for the
// enrollment hole (Refs #81): a ledger whose ONLY effect is a Positions entry
// write that decodes to zero legs — no routed events, no projectable
// positions, no config records — previously buffered NOTHING, so the holder
// never reached gold at all. It must now buffer a LedgerPersist carrying the
// adjudicated PositionEntries, and the lifecycle must track the entry through
// eviction (archived — retained, never closed) and explicit removal.
func TestEntryWritesBufferOnLegLessLedger(t *testing.T) {
	t.Parallel()
	const (
		cpool  = "CPOOL"
		wallet = "CEMPTYMAPINTEGRATOR"
	)
	entryOnly := func(archived bool, archivedAt int64) *bindings.LedgerState {
		return &bindings.LedgerState{
			// Entry present, zero Users legs — the empty-map holder shape.
			PendingUserPositions: []contracts.PendingUserPosition{{
				Address:           wallet,
				PoolContractID:    cpool,
				Archived:          archived,
				ArchivedLedgerSeq: archivedAt,
			}},
		}
	}

	adapter := &foldScriptedAdapter{
		statesByLedger: map[int64]*bindings.LedgerState{
			10: entryOnly(false, 0), // empty-map Created/Updated
			11: entryOnly(true, 11), // TTL lapse / network eviction
			12: {},                  // explicit on-chain removal
		},
		dirtyByLedger: map[int64][]bindings.DirtyPosition{
			10: {{Address: wallet, PoolContractID: cpool, Kind: bindings.DirtyUpsert}},
			11: {{Address: wallet, PoolContractID: cpool, Kind: bindings.DirtyUpsert}},
			12: {{Address: wallet, PoolContractID: cpool, Kind: bindings.DirtyRemoval}},
		},
	}

	svc, persisted := dirtyEmissionTestService(t, adapter, "")
	for seq := int64(10); seq <= 12; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", seq, err)
		}
	}

	entriesAt := func(ledger int64) []orion.PositionEntryWrite {
		t.Helper()
		for _, lp := range *persisted {
			if lp.LedgerSeq == ledger {
				return lp.PositionEntries
			}
		}
		t.Fatalf("ledger %d buffered no LedgerPersist — the entry write was dropped", ledger)
		return nil
	}

	expected := []struct {
		ledger int64
		status string
	}{
		{10, "live"},
		{11, "archived"},
		{12, "removed"},
	}
	for _, want := range expected {
		got := entriesAt(want.ledger)
		if len(got) != 1 {
			t.Fatalf("ledger %d: expected exactly 1 entry write, got %+v", want.ledger, got)
		}
		e := got[0]
		if e.Address != wallet || e.Protocol != "blend" || e.Contract != cpool || e.LedgerSeq != want.ledger || e.Status != want.status {
			t.Fatalf("ledger %d: got %+v, want status %q", want.ledger, e, want.status)
		}
	}

	// The defect precondition, pinned: the enrollment ledgers carried no
	// adapter writes at all — PositionEntries alone forced the buffer.
	for _, lp := range *persisted {
		if len(lp.Writes) != 0 {
			t.Fatalf("ledger %d unexpectedly buffered adapter writes %+v — this test must stage the entry-only shape", lp.LedgerSeq, lp.Writes)
		}
	}
}

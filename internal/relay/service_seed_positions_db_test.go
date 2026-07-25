package relay

import (
	"context"
	"testing"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestSeedPriorPositionsTombstonesRestartFullExit is issue #63's literal
// acceptance test: fold some activity, restart (fresh process, empty in-memory
// prior state, gold still carrying the active row), then fold a full exit of
// that exact key — the tombstone must be emitted. Without seedPriorPositions
// the diff bases against an un-hydrated prior and the position ghosts active
// in gold forever; the control leg below pins that failure shape so the test
// demonstrably bites.
func TestSeedPriorPositionsTombstonesRestartFullExit(t *testing.T) {
	pool := newEmissionTestPool(t)
	ctx := context.Background()
	store := orion.New(pool)
	const cpool = "CPOOL"

	// "Previous process": the wallet's position folded to gold at ledger 100.
	open := userRow("GEXITER", cpool, "CUSDC", contracts.PositionTypeSupply, "500")
	persistWrite(t, store, 100, []bindings.Position{positionFromUser(open, 100, closeTimeFor(100))})

	// "This process": full exit of that exact key at ledger 200, scripted as a
	// genuine on-chain removal — the folded state carries no rows for the pair.
	newExitService := func() (*Service, *[]orion.LedgerPersist) {
		adapter := &foldScriptedAdapter{
			statesByLedger: map[int64]*bindings.LedgerState{200: {}},
			dirtyByLedger: map[int64][]bindings.DirtyPosition{200: {
				{Address: "GEXITER", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
			}},
		}
		svc, persisted := dirtyEmissionTestService(t, adapter, "")
		svc.Store = store
		return svc, persisted
	}
	foldExit := func(svc *Service) {
		t.Helper()
		bundle := &db.RawLedgerBundle{LedgerSeq: 200, CloseTime: time.Unix(1_700_001_000, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(ctx, bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger 200: %v", err)
		}
	}
	tombstonesOf := func(persisted *[]orion.LedgerPersist) []bindings.Position {
		var out []bindings.Position
		for _, lp := range *persisted {
			for _, w := range lp.Writes {
				if w.Output == nil {
					continue
				}
				for _, p := range w.Output.Positions {
					if p.Metadata["status"] == "closed" {
						out = append(out, p)
					}
				}
			}
		}
		return out
	}

	// Control leg — restart WITHOUT hydration: the exit produces no tombstone,
	// the ghost-position bug.
	svcGhost, persistedGhost := newExitService()
	foldExit(svcGhost)
	if got := tombstonesOf(persistedGhost); len(got) != 0 {
		t.Fatalf("control: un-hydrated prior must reproduce the ghost (no tombstone), got %+v", got)
	}

	// Fixed leg — restart WITH hydration: seedPriorPositions loads the active
	// gold key into priorState.Users, so the same exit fold tombstones it.
	svc, persisted := newExitService()
	if err := svc.seedPriorPositions(ctx, 100); err != nil {
		t.Fatalf("seedPriorPositions: %v", err)
	}
	reg := svc.Registry.All()[0]
	if reg.priorState == nil || len(reg.priorState.Users) != 1 {
		t.Fatalf("seedPriorPositions must hydrate exactly the 1 active gold key, got %+v", reg.priorState)
	}
	foldExit(svc)
	got := tombstonesOf(persisted)
	if len(got) != 1 {
		t.Fatalf("hydrated restart must emit exactly 1 tombstone for the full exit, got %d: %+v", len(got), got)
	}
	p := got[0]
	if p.Address != "GEXITER" || p.ContractID != cpool || p.AssetID != "CUSDC" || p.PositionType != contracts.PositionTypeSupply {
		t.Fatalf("tombstone must target the exited key, got %+v", p)
	}
	if p.ShareAmount != "0" || p.AssetAmount != "0" || p.USDValue != "0" {
		t.Fatalf("tombstone must be zero-amount, got %+v", p)
	}
	if p.Metadata["closed_at_ledger"] != "200" {
		t.Fatalf("tombstone must carry closed_at_ledger=200, got %+v", p.Metadata)
	}
}

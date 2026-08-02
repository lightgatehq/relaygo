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

// newExitWindowService builds a Service over the real gold store whose
// scripted adapter folds the given per-ledger states/dirty sets — the
// restart-simulation harness shared by the seed/fallback tests below.
func newExitWindowService(t *testing.T, store *orion.Store, states map[int64]*bindings.LedgerState, dirty map[int64][]bindings.DirtyPosition) (*Service, *[]orion.LedgerPersist) {
	t.Helper()
	adapter := &foldScriptedAdapter{statesByLedger: states, dirtyByLedger: dirty}
	svc, persisted := dirtyEmissionTestService(t, adapter, "")
	svc.Store = store
	return svc, persisted
}

func foldLedger(t *testing.T, svc *Service, seq int64) {
	t.Helper()
	bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
	if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
		t.Fatalf("processBundlePre ledger %d: %v", seq, err)
	}
}

func tombstonesOf(persisted *[]orion.LedgerPersist) []bindings.Position {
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

// TestSeedPriorPositionsTombstonesRestartFullExit is issue #63's literal
// acceptance test: fold some activity, restart (fresh process, empty in-memory
// prior state, gold still carrying the active row), then fold a full exit of
// that exact key — the tombstone must be emitted. The control leg pins the
// pre-fix ghost shape (no seeding, fallback disarmed → no tombstone), proving
// the test bites. Since #66 Tier 2 the seed lands in the prior-keys cache on
// the registration, not in priorState.Users.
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
	exitStates := map[int64]*bindings.LedgerState{200: {}}
	exitDirty := map[int64][]bindings.DirtyPosition{200: {
		{Address: "GEXITER", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
	}}

	// Control leg — restart WITHOUT hydration: the exit produces no tombstone,
	// the ghost-position bug. (Store is wired, gold row present — but the
	// fallback stays disarmed without seedPriorPositions, the from-floor
	// contract, so nothing may be read out of gold.)
	svcGhost, persistedGhost := newExitWindowService(t, store, exitStates, exitDirty)
	foldLedger(t, svcGhost, 200)
	if got := tombstonesOf(persistedGhost); len(got) != 0 {
		t.Fatalf("control: un-hydrated prior must reproduce the ghost (no tombstone), got %+v", got)
	}

	// Fixed leg — restart WITH hydration: seedPriorPositions loads the active
	// gold key into the prior-keys cache, so the same exit fold tombstones it.
	svc, persisted := newExitWindowService(t, store, exitStates, exitDirty)
	if err := svc.seedPriorPositions(ctx, 100); err != nil {
		t.Fatalf("seedPriorPositions: %v", err)
	}
	reg := svc.Registry.All()[0]
	if len(reg.priorKeysByPair) != 1 || len(reg.priorKeysByPair[[2]string{"GEXITER", cpool}]) != 1 {
		t.Fatalf("seedPriorPositions must hydrate exactly the 1 active gold key into the cache, got %+v", reg.priorKeysByPair)
	}
	if reg.priorState != nil && len(reg.priorState.Users) != 0 {
		t.Fatalf("the seed must not plant synthetic rows in priorState.Users (they evaporate on the first fold), got %+v", reg.priorState.Users)
	}
	foldLedger(t, svc, 200)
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

// TestSeedSurvivesFoldsBeforeExit is the residual #63 ghost path (reproduced
// with a real mainnet fixture in PR #96): the old seed planted synthetic keys
// in priorState.Users, but the blend adapter rebuilds Users from its pending
// positions on EVERY fold, so the hydrated keys evaporated after the first
// folded ledger — a full exit N>1 ledgers after restart still ghosted. The
// prior-keys cache lives on the registration, outside the fold accumulator,
// so it must survive any number of intervening folds until the pair itself
// is touched.
func TestSeedSurvivesFoldsBeforeExit(t *testing.T) {
	pool := newEmissionTestPool(t)
	ctx := context.Background()
	store := orion.New(pool)
	const cpool = "CPOOL"

	// "Previous process": the exiter's position is active in gold.
	open := userRow("GEXITER", cpool, "CUSDC", contracts.PositionTypeSupply, "500")
	persistWrite(t, store, 100, []bindings.Position{positionFromUser(open, 100, closeTimeFor(100))})

	// "This process": two event ledgers touch OTHER pairs first — each fold
	// rebuilds Users WITHOUT the hydrated key, the evaporation shape — then
	// the exiter fully exits on the third.
	other := userRow("GOTHER", cpool, "CXLM", contracts.PositionTypeCollateral, "70")
	states := map[int64]*bindings.LedgerState{
		200: {Users: []contracts.UserReservePosition{other}},
		201: {Users: []contracts.UserReservePosition{other}},
		202: {Users: []contracts.UserReservePosition{other}},
	}
	dirty := map[int64][]bindings.DirtyPosition{
		200: {{Address: "GOTHER", PoolContractID: cpool, Kind: bindings.DirtyUpsert}},
		201: {{Address: "GOTHER", PoolContractID: cpool, Kind: bindings.DirtyUpsert}},
		202: {{Address: "GEXITER", PoolContractID: cpool, Kind: bindings.DirtyRemoval}},
	}
	svc, persisted := newExitWindowService(t, store, states, dirty)
	if err := svc.seedPriorPositions(ctx, 100); err != nil {
		t.Fatalf("seedPriorPositions: %v", err)
	}
	for seq := int64(200); seq <= 202; seq++ {
		foldLedger(t, svc, seq)
	}
	got := tombstonesOf(persisted)
	if len(got) != 1 {
		t.Fatalf("full exit 3 ledgers after restart must still tombstone (seed must survive fold-driven Users rebuilds), got %d: %+v", len(got), got)
	}
	if got[0].Address != "GEXITER" || got[0].Metadata["closed_at_ledger"] != "202" {
		t.Fatalf("tombstone must close the exiter at ledger 202, got %+v", got[0])
	}
}

// TestGoldFallbackCoversPairMissedBySeed drives the lazy gold fallback
// through the real store: a pair the startup seed did not capture (its gold
// row lands after seeding — a seeding gap / handover race) fully exits. The
// armed fallback must query blend_positions_current for exactly that pair and
// emit the tombstone; afterwards the pair is cached as seen-and-empty so gold
// is never re-consulted for it.
func TestGoldFallbackCoversPairMissedBySeed(t *testing.T) {
	pool := newEmissionTestPool(t)
	ctx := context.Background()
	store := orion.New(pool)
	const cpool = "CPOOL"

	states := map[int64]*bindings.LedgerState{300: {}}
	dirty := map[int64][]bindings.DirtyPosition{300: {
		{Address: "GLATE", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
	}}
	svc, persisted := newExitWindowService(t, store, states, dirty)
	// Seed first (gold empty: cache stays empty, fallback armed) — THEN the
	// pair's active row appears in gold.
	if err := svc.seedPriorPositions(ctx, 299); err != nil {
		t.Fatalf("seedPriorPositions: %v", err)
	}
	late := userRow("GLATE", cpool, "CUSDC", contracts.PositionTypeLiability, "40")
	persistWrite(t, store, 299, []bindings.Position{positionFromUser(late, 299, closeTimeFor(299))})

	foldLedger(t, svc, 300)
	got := tombstonesOf(persisted)
	if len(got) != 1 {
		t.Fatalf("armed gold fallback must tombstone the seed-missed pair, got %d: %+v", len(got), got)
	}
	if got[0].Address != "GLATE" || got[0].AssetID != "CUSDC" || got[0].PositionType != contracts.PositionTypeLiability {
		t.Fatalf("fallback tombstone must target the gold key, got %+v", got[0])
	}
	reg := svc.Registry.All()[0]
	if set, present := reg.priorKeysByPair[[2]string{"GLATE", cpool}]; !present || len(set) != 0 {
		t.Fatalf("exited pair must be cached as explicitly empty, got present=%v set=%v", present, set)
	}
}

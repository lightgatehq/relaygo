package relay

import (
	"fmt"
	"testing"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
)

// scriptedEmissionAdapter is a minimal ProtocolAdapter +
// bindings.DirtyPositionsProvider + ProjectPositions implementation whose
// per-ledger dirty set is scripted by the test. Its "valuation" is a straight
// copy of the user rows' raw amounts, so full-mode Transform output and
// dirty-mode ProjectPositions output are trivially consistent by construction
// — the tests here pin the RELAY's emission plumbing (which pairs get
// projected, tombstone synthesis, archived annotation, and the
// positions_current application), not lidapters' valuation math, which has its
// own parity suite upstream.
type scriptedEmissionAdapter struct {
	dirty []bindings.DirtyPosition
	// projectedDirty records the dirty slices ProjectPositions was handed —
	// the emission cost assertion reads it.
	projectedDirty [][]bindings.DirtyPosition
}

func (a *scriptedEmissionAdapter) ID() string       { return "blend" }
func (a *scriptedEmissionAdapter) Protocol() string { return "blend" }

func (a *scriptedEmissionAdapter) LastDirtyPositions() []bindings.DirtyPosition { return a.dirty }

func positionFromUser(u contracts.UserReservePosition, ledgerSeq int64, closeTime time.Time) bindings.Position {
	return bindings.Position{
		Address:      u.Address,
		Protocol:     "blend",
		ContractID:   u.PoolContractID,
		AssetID:      u.AssetID,
		PositionType: u.PositionType,
		ShareAmount:  u.BTokensRaw,
		AssetAmount:  u.BTokensRaw,
		LedgerSeq:    ledgerSeq,
		Timestamp:    closeTime,
	}
}

// Transform is the FULL-mode leg: one Position per user row in state, every
// call — the O(all users) pass dirty-mode emission replaces.
func (a *scriptedEmissionAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	out := &bindings.TransformOutput{LedgerSeq: input.LedgerSeq}
	if input.State == nil {
		return out, nil
	}
	for _, u := range input.State.Users {
		out.Positions = append(out.Positions, positionFromUser(u, input.LedgerSeq, input.CloseTime))
	}
	return out, nil
}

// ProjectPositions is the DIRTY-mode leg: positions for exactly the given
// pairs, mirroring blend.Adapter.ProjectPositions' contract.
func (a *scriptedEmissionAdapter) ProjectPositions(state *bindings.LedgerState, dirty []bindings.DirtyPosition, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error) {
	a.projectedDirty = append(a.projectedDirty, dirty)
	out := &bindings.TransformOutput{LedgerSeq: ledgerSeq}
	if state == nil {
		return out, nil
	}
	want := map[[2]string]struct{}{}
	for _, d := range dirty {
		want[[2]string{d.Address, d.PoolContractID}] = struct{}{}
	}
	for _, u := range state.Users {
		if _, ok := want[[2]string{u.Address, u.PoolContractID}]; !ok {
			continue
		}
		out.Positions = append(out.Positions, positionFromUser(u, ledgerSeq, closeTime))
	}
	return out, nil
}

func userRow(address, pool, asset string, ptype contracts.PositionType, amount string) contracts.UserReservePosition {
	return contracts.UserReservePosition{
		Address:        address,
		PoolContractID: pool,
		AssetID:        asset,
		PositionType:   ptype,
		BTokensRaw:     amount,
	}
}

// TestEmissionCostProjectsOnlyDirtyUsers is the spec's emission cost
// regression: an event ledger with 3 dirty users among 10,000 total must hand
// ProjectPositions exactly those 3 pairs and emit exactly their rows — the
// O(dirty) contract that replaces the <0.1 l/s project-ALL-users pass.
func TestEmissionCostProjectsOnlyDirtyUsers(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	state := &bindings.LedgerState{}
	for i := 0; i < 10_000; i++ {
		state.Users = append(state.Users, userRow(fmt.Sprintf("G%05d", i), pool, "CASSET", contracts.PositionTypeSupply, "100"))
	}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "G00007", PoolContractID: pool, Kind: bindings.DirtyUpsert},
		{Address: "G04242", PoolContractID: pool, Kind: bindings.DirtyUpsert},
		{Address: "G09999", PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, ok, err := emitDirtyPositions(adapter, state, state, 100, time.Unix(1_700_000_000, 0).UTC())
	if err != nil {
		t.Fatalf("emitDirtyPositions: %v", err)
	}
	if !ok {
		t.Fatalf("adapter implements the dirty capabilities; ok must be true")
	}
	if len(adapter.projectedDirty) != 1 || len(adapter.projectedDirty[0]) != 3 {
		t.Fatalf("ProjectPositions must be handed exactly the 3 dirty pairs, got %v", adapter.projectedDirty)
	}
	if len(positions) != 3 {
		t.Fatalf("expected exactly 3 emitted positions for 3 dirty users among 10k, got %d", len(positions))
	}
}

// TestEmissionTombstonesRemovalsFromPreviousState: a genuine on-chain removal
// (DirtyRemoval) is no longer visible in the freshly folded state, so the
// tombstone rows must be synthesized from the PREVIOUS state's rows for that
// pair — zero amounts, status=closed, closed_at_ledger stamped.
func TestEmissionTombstonesRemovalsFromPreviousState(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	previous := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GCLOSER", pool, "CUSDC", contracts.PositionTypeSupply, "500"),
		userRow("GCLOSER", pool, "CXLM", contracts.PositionTypeLiability, "120"),
		userRow("GOTHER", pool, "CUSDC", contracts.PositionTypeSupply, "42"),
	}}
	// After the fold: GCLOSER's Positions entry was explicitly deleted on-chain.
	next := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GOTHER", pool, "CUSDC", contracts.PositionTypeSupply, "42"),
	}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GCLOSER", PoolContractID: pool, Kind: bindings.DirtyRemoval},
	}}

	positions, _, ok, err := emitDirtyPositions(adapter, next, previous, 200, time.Unix(1_700_000_100, 0).UTC())
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 2 {
		t.Fatalf("expected 2 tombstones (one per asset/type GCLOSER held), got %d: %+v", len(positions), positions)
	}
	for _, p := range positions {
		if p.Address != "GCLOSER" || p.ShareAmount != "0" || p.AssetAmount != "0" || p.USDValue != "0" {
			t.Fatalf("tombstone must be zero-amount for the removed pair, got %+v", p)
		}
		if p.Metadata["status"] != "closed" || p.Metadata["closed_at_ledger"] != "200" {
			t.Fatalf("tombstone must carry status=closed and closed_at_ledger, got %+v", p.Metadata)
		}
	}
	// The fold invariant: an on-chain liabilities map gone means no ACTIVE
	// liability row can be emitted for that user/pool — only its tombstone.
	for _, p := range positions {
		if p.PositionType == contracts.PositionTypeLiability && p.Metadata["status"] != "closed" {
			t.Fatalf("removed pair's liability must only surface as a closed tombstone, got %+v", p)
		}
	}
}

// TestEmissionAnnotatesArchivedNotTombstoned: a TTL-lapsed/evicted (archived)
// position reports as a dirty UPSERT — it must be emitted as an ACTIVE row
// carrying metadata archived=true, never as a tombstone (spec item 5).
func TestEmissionAnnotatesArchivedNotTombstoned(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	archivedRow := userRow("GDORMANT", pool, "CASSET2", contracts.PositionTypeCollateral, "10766")
	archivedRow.Archived = true
	archivedRow.ArchivedLedgerSeq = 59_972_079
	state := &bindings.LedgerState{Users: []contracts.UserReservePosition{archivedRow}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GDORMANT", PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, ok, err := emitDirtyPositions(adapter, state, state, 59_972_080, time.Unix(1_700_000_200, 0).UTC())
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 1 {
		t.Fatalf("expected the archived position to still emit exactly one row, got %d", len(positions))
	}
	p := positions[0]
	if p.Metadata["archived"] != "true" {
		t.Fatalf("archived position must carry metadata archived=true, got %+v", p.Metadata)
	}
	if p.Metadata["status"] == "closed" {
		t.Fatalf("archived position must NOT be tombstoned, got %+v", p.Metadata)
	}
	if p.ShareAmount != "10766" {
		t.Fatalf("archived position must keep its amounts, got %+v", p)
	}
}

// TestEmissionFallsBackWithoutDirtyCapability: an adapter without the dirty
// capabilities reports ok=false so the caller keeps Transform's own output.
func TestEmissionFallsBackWithoutDirtyCapability(t *testing.T) {
	t.Parallel()
	_, _, ok, err := emitDirtyPositions(plainAdapter{}, &bindings.LedgerState{}, nil, 1, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("emitDirtyPositions: %v", err)
	}
	if ok {
		t.Fatalf("adapter without dirty capabilities must report ok=false")
	}
}

type plainAdapter struct{}

func (plainAdapter) ID() string       { return "plain" }
func (plainAdapter) Protocol() string { return "plain" }
func (plainAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	return &bindings.TransformOutput{LedgerSeq: input.LedgerSeq}, nil
}

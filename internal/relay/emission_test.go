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

	positions, _, _, ok, err := emitDirtyPositions(adapter, state, state, nil, 100, time.Unix(1_700_000_000, 0).UTC())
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

	positions, _, _, ok, err := emitDirtyPositions(adapter, next, previous, nil, 200, time.Unix(1_700_000_100, 0).UTC())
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

// TestEmissionEmptyMapUpsertClosesAllKeys is the acceptance-sweep defect
// class (tombstone-defects.json, 298 in-window closers, ALL of this shape):
// closing a Blend position usually rewrites the Positions entry with emptied
// maps — the entry survives on-chain, so the dirty set correctly reports an
// UPSERT, and the projection returns zero rows for the pair. Every key the
// pair held in the previous state must be tombstoned. Fixture mirrors a real
// in-window defect: GA7UMBA2… on the Fixed pool (CAJJZSGM…), collateral
// CCW67TSZ… share 1757269709, entry emptied at ledger 63,452,614, left
// status='active' by the kind-filtered predecessor.
func TestEmissionEmptyMapUpsertClosesAllKeys(t *testing.T) {
	t.Parallel()
	const pool = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	const addr = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const asset = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"
	previous := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow(addr, pool, asset, contracts.PositionTypeCollateral, "1757269709"),
	}}
	// The empty-map rewrite: the pair's entry survives on-chain but carries no
	// position keys, so the folded state has NO Users rows for it.
	next := &bindings.LedgerState{}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: addr, PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, _, ok, err := emitDirtyPositions(adapter, next, previous, nil, 63_452_614, time.Unix(1_752_500_000, 0).UTC())
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 1 {
		t.Fatalf("empty-map upsert must tombstone every previously-held key, got %d: %+v", len(positions), positions)
	}
	p := positions[0]
	if p.AssetID != asset || p.PositionType != contracts.PositionTypeCollateral {
		t.Fatalf("tombstone must target the dropped key, got %+v", p)
	}
	if p.ShareAmount != "0" || p.Metadata["status"] != "closed" || p.Metadata["closed_at_ledger"] != "63452614" {
		t.Fatalf("tombstone shape wrong: %+v meta=%+v", p, p.Metadata)
	}
}

// TestEmissionPartialClosureClosesOnlyDroppedKey: a per-asset closure (one
// asset fully repaid/withdrawn, others kept) rewrites the Positions entry
// with that asset's map key dropped — the entry stays nonzero, the dirty set
// reports an UPSERT. Only the dropped key is tombstoned; the surviving keys
// stay active upserts.
func TestEmissionPartialClosureClosesOnlyDroppedKey(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	previous := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GPARTIAL", pool, "CUSDC", contracts.PositionTypeCollateral, "5000"),
		userRow("GPARTIAL", pool, "CXLM", contracts.PositionTypeLiability, "900"),
	}}
	// The liability is fully repaid: its map key drops; the collateral stays.
	next := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GPARTIAL", pool, "CUSDC", contracts.PositionTypeCollateral, "5000"),
	}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GPARTIAL", PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, _, ok, err := emitDirtyPositions(adapter, next, previous, nil, 300, time.Unix(1_700_000_300, 0).UTC())
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 2 {
		t.Fatalf("expected 1 surviving upsert + 1 tombstone, got %d: %+v", len(positions), positions)
	}
	var sawSurvivor, sawTombstone bool
	for _, p := range positions {
		switch p.AssetID {
		case "CUSDC":
			if p.ShareAmount == "5000" && p.Metadata["status"] != "closed" {
				sawSurvivor = true
			}
		case "CXLM":
			if p.ShareAmount == "0" && p.Metadata["status"] == "closed" && p.PositionType == contracts.PositionTypeLiability {
				sawTombstone = true
			}
		}
	}
	if !sawSurvivor || !sawTombstone {
		t.Fatalf("partial closure must close ONLY the dropped key: survivor=%v tombstone=%v %+v", sawSurvivor, sawTombstone, positions)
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

	positions, _, _, ok, err := emitDirtyPositions(adapter, state, state, nil, 59_972_080, time.Unix(1_700_000_200, 0).UTC())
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

// TestEmissionAnnotatesReserveIndex: a dirty-emitted position whose (pool,
// asset) matches a reserve in state carries Metadata["reserve_index"] equal to
// that reserve's index, and a position for an asset with no matching reserve is
// left without the key rather than given a fabricated default (#62).
func TestEmissionAnnotatesReserveIndex(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	state := &bindings.LedgerState{
		Pools: []contracts.PoolState{{
			ContractID: pool,
			Reserves: []contracts.ReserveState{
				{ReserveIndex: 0, AssetID: "CUSDC"},
				{ReserveIndex: 3, AssetID: "CXLM"},
			},
		}},
		Users: []contracts.UserReservePosition{
			userRow("G1", pool, "CXLM", contracts.PositionTypeSupply, "100"),
			userRow("G1", pool, "CNOTARESERVE", contracts.PositionTypeSupply, "50"),
		},
	}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "G1", PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, _, ok, err := emitDirtyPositions(adapter, state, state, nil, 400, time.Unix(1_700_000_000, 0).UTC())
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}

	byAsset := map[string]bindings.Position{}
	for _, p := range positions {
		byAsset[p.AssetID] = p
	}
	if got := byAsset["CXLM"].Metadata["reserve_index"]; got != "3" {
		t.Fatalf("CXLM position must carry reserve_index=3, got %q", got)
	}
	if _, present := byAsset["CNOTARESERVE"].Metadata["reserve_index"]; present {
		t.Fatalf("a position for an asset with no matching reserve must not fabricate reserve_index")
	}
}

// TestEmissionFallsBackWithoutDirtyCapability: an adapter without the dirty
// capabilities reports ok=false so the caller keeps Transform's own output.
func TestEmissionFallsBackWithoutDirtyCapability(t *testing.T) {
	t.Parallel()
	_, _, _, ok, err := emitDirtyPositions(plainAdapter{}, &bindings.LedgerState{}, nil, nil, 1, time.Unix(0, 0))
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

// BenchmarkEmitDirtyPositions makes the issue #66 scan-count reduction
// CI-visible: a handful of dirty pairs among a large accumulated state. After
// the merge the emission path runs one dirty-pair-filtered state.Users pass
// (for surviving keys + archived flags) plus one previousState.Users pass,
// instead of that plus a separate whole-state annotateArchived scan — so the
// per-call cost stops carrying an O(all accumulated users) term. Run
// `go test ./internal/relay/... -run=^$ -bench=BenchmarkEmitDirtyPositions
// -benchmem` to watch it not scale with stateSize.
func BenchmarkEmitDirtyPositions(b *testing.B) {
	const pool = "CPOOL"
	for _, stateSize := range []int{1_000, 10_000, 50_000} {
		state := &bindings.LedgerState{}
		for i := 0; i < stateSize; i++ {
			state.Users = append(state.Users, userRow(fmt.Sprintf("G%06d", i), pool, "CASSET", contracts.PositionTypeSupply, "100"))
		}
		adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
			{Address: "G000007", PoolContractID: pool, Kind: bindings.DirtyUpsert},
			{Address: "G004242", PoolContractID: pool, Kind: bindings.DirtyUpsert},
			{Address: fmt.Sprintf("G%06d", stateSize-1), PoolContractID: pool, Kind: bindings.DirtyUpsert},
		}}
		closeTime := time.Unix(1_700_000_000, 0).UTC()
		b.Run(fmt.Sprintf("users_%d", stateSize), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, _, _, ok, err := emitDirtyPositions(adapter, state, state, nil, 100, closeTime)
				if err != nil || !ok {
					b.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

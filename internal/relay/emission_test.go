package relay

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

// priorKeysOf builds a fresh prior-keys cache equivalent to "the diff basis
// is this prior state's Users" — the pre-Tier-2 call shape, letting the
// existing fixtures keep pinning the same diff semantics through the cache.
func priorKeysOf(prev *bindings.LedgerState) map[[2]string]pairKeySet {
	if prev == nil {
		return map[[2]string]pairKeySet{}
	}
	return priorKeysFromUsers(prev.Users)
}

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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, state, state, priorKeysOf(state), nil, 100, time.Unix(1_700_000_000, 0).UTC(), "blend", nil)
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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), nil, 200, time.Unix(1_700_000_100, 0).UTC(), "blend", nil)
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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), nil, 63_452_614, time.Unix(1_752_500_000, 0).UTC(), "blend", nil)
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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), nil, 300, time.Unix(1_700_000_300, 0).UTC(), "blend", nil)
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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, state, state, priorKeysOf(state), nil, 59_972_080, time.Unix(1_700_000_200, 0).UTC(), "blend", nil)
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

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, state, state, priorKeysOf(state), nil, 400, time.Unix(1_700_000_000, 0).UTC(), "blend", nil)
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
	_, _, _, ok, err := emitDirtyPositions(context.Background(), plainAdapter{}, &bindings.LedgerState{}, nil, priorKeysOf(nil), nil, 1, time.Unix(0, 0), "blend", nil)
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
// CI-visible: a handful of dirty pairs among a large accumulated state. Tier
// 1 folded the whole-state annotateArchived scan into the dirty-pair-filtered
// pass; Tier 2 replaces the previousState.Users walk with the priorKeysByPair
// cache, so the only remaining O(all accumulated users) term is the single
// filtered state.Users iteration — the lidapters-side cost #67 owns. The
// cache is seeded once outside the timer, exactly as production carries it
// across ledgers on AdapterRegistration. Run `go test ./internal/relay/...
// -run=^$ -bench=BenchmarkEmitDirtyPositions -benchmem` and compare ns/op
// across stateSize.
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
		priorKeys := priorKeysFromUsers(state.Users)
		b.Run(fmt.Sprintf("users_%d", stateSize), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, state, state, priorKeys, nil, 100, closeTime, "blend", nil)
				if err != nil || !ok {
					b.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

// stubFetcher records gold-fallback calls and serves scripted active keys.
type stubFetcher struct {
	calls   [][][2]string
	rows    []bindings.Position
	failErr error
}

func (f *stubFetcher) fetch(_ context.Context, _ string, pairs [][2]string) ([]bindings.Position, error) {
	f.calls = append(f.calls, pairs)
	if f.failErr != nil {
		return nil, f.failErr
	}
	return f.rows, nil
}

func activeKeyRow(address, pool, asset string, ptype contracts.PositionType) bindings.Position {
	return bindings.Position{Address: address, ContractID: pool, AssetID: asset, PositionType: ptype}
}

// TestEmissionGoldFallbackTombstonesUnseenPair is the restart blind spot at
// the emission layer: a pair absent from the prior-keys cache (its last touch
// predates this process) fully exits. The gold fallback must supply the diff
// basis so the tombstone still emits, and the pair's cache entry afterwards
// must be an explicit empty set — gold consulted at most once per pair.
func TestEmissionGoldFallbackTombstonesUnseenPair(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	fetcher := &stubFetcher{rows: []bindings.Position{
		activeKeyRow("GUNSEEN", pool, "CUSDC", contracts.PositionTypeSupply),
		activeKeyRow("GUNSEEN", pool, "CXLM", contracts.PositionTypeLiability),
	}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GUNSEEN", PoolContractID: pool, Kind: bindings.DirtyRemoval},
	}}
	cache := map[[2]string]pairKeySet{}

	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, &bindings.LedgerState{}, nil, cache, nil, 700, time.Unix(1_700_000_700, 0).UTC(), "blend", fetcher.fetch)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(fetcher.calls) != 1 || len(fetcher.calls[0]) != 1 || fetcher.calls[0][0] != [2]string{"GUNSEEN", pool} {
		t.Fatalf("fallback must be asked exactly the missing pair, got %+v", fetcher.calls)
	}
	if len(positions) != 2 {
		t.Fatalf("expected 2 tombstones from the gold basis, got %d: %+v", len(positions), positions)
	}
	for _, p := range positions {
		if p.Metadata["status"] != "closed" || p.ShareAmount != "0" || p.Metadata["closed_at_ledger"] != "700" {
			t.Fatalf("gold-basis tombstone shape wrong: %+v", p)
		}
	}
	set, present := cache[[2]string{"GUNSEEN", pool}]
	if !present || len(set) != 0 {
		t.Fatalf("pair must be cached as explicitly empty after the exit, got present=%v set=%v", present, set)
	}

	// Same pair dirty again: the explicit empty entry is a cache HIT — gold
	// must not be consulted a second time, and nothing new is fabricated.
	adapter.dirty = []bindings.DirtyPosition{{Address: "GUNSEEN", PoolContractID: pool, Kind: bindings.DirtyUpsert}}
	positions, _, _, ok, err = emitDirtyPositions(context.Background(), adapter, &bindings.LedgerState{}, nil, cache, nil, 701, time.Unix(1_700_000_701, 0).UTC(), "blend", fetcher.fetch)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions second ledger: ok=%v err=%v", ok, err)
	}
	if len(fetcher.calls) != 1 {
		t.Fatalf("seen-and-empty pair must not re-trigger the gold fallback, got %d calls", len(fetcher.calls))
	}
	if len(positions) != 0 {
		t.Fatalf("nothing to close for a seen-and-empty pair, got %+v", positions)
	}
}

// TestEmissionUnseenPairWithoutGoldFabricatesNothing: a pair unseen in the
// cache with no gold basis — either the fallback is disarmed (from-floor
// replay, nil fetcher) or gold has no active rows (a genuinely new pair) —
// must produce no tombstone. "No prior evidence" is never a close.
func TestEmissionUnseenPairWithoutGoldFabricatesNothing(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	for _, tc := range []struct {
		name    string
		fetcher GoldActivePositionsFetcher
	}{
		{"fallback_disarmed", nil},
		{"gold_has_no_rows", (&stubFetcher{}).fetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
				{Address: "GNEW", PoolContractID: pool, Kind: bindings.DirtyRemoval},
			}}
			cache := map[[2]string]pairKeySet{}
			positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, &bindings.LedgerState{}, nil, cache, nil, 710, time.Unix(1_700_000_710, 0).UTC(), "blend", tc.fetcher)
			if err != nil || !ok {
				t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
			}
			if len(positions) != 0 {
				t.Fatalf("no prior evidence must mean no tombstone, got %+v", positions)
			}
			if set, present := cache[[2]string{"GNEW", pool}]; !present || len(set) != 0 {
				t.Fatalf("the pair must still be cached as seen-and-empty, got present=%v set=%v", present, set)
			}
		})
	}
}

// TestEmissionGoldFallbackDisagreementSuppressed: gold claims a key active
// (fallback basis), the folded state dropped it, but the pair's written
// Positions entry this ledger STILL holds the key — the #76 resolution-gap
// shape arriving through the fallback path. The gate must win over gold:
// suppression, never a fabricated close.
func TestEmissionGoldFallbackDisagreementSuppressed(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	const wallet = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const asset = "CASSETA"
	fetcher := &stubFetcher{rows: []bindings.Position{
		activeKeyRow(wallet, pool, asset, contracts.PositionTypeCollateral),
	}}
	// The written entry still carries the collateral bucket the state dropped.
	written := positionsWrite(t, pool, wallet, scMapVal(
		mapEntry(scSymVal("collateral"), scMapVal(
			mapEntry(scU32Val(0), scI128Val(26)),
		)),
	))
	state := &bindings.LedgerState{Pools: []contracts.PoolState{poolWithReserves(pool, map[int32]string{0: asset})}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: wallet, PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, state, nil, map[[2]string]pairKeySet{}, []bindings.ContractDataChange{written}, 720, time.Unix(1_700_000_720, 0).UTC(), "blend", fetcher.fetch)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 0 {
		t.Fatalf("gold/chain disagreement must never fabricate a close, got %+v", positions)
	}
	if len(suppressed) != 1 || suppressed[0].AssetID != asset {
		t.Fatalf("the disagreement must surface as a suppression, got %+v", suppressed)
	}
}

// TestEmissionGoldFallbackErrorFailsLoud: a fallback query failure must fail
// the ledger, not silently skip the diff — silent under-tombstoning is the
// exact defect class (#63/#81) the fallback exists to prevent.
func TestEmissionGoldFallbackErrorFailsLoud(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	fetcher := &stubFetcher{failErr: errors.New("gold unavailable")}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GUNSEEN", PoolContractID: pool, Kind: bindings.DirtyRemoval},
	}}
	_, _, _, _, err := emitDirtyPositions(context.Background(), adapter, &bindings.LedgerState{}, nil, map[[2]string]pairKeySet{}, nil, 730, time.Unix(1_700_000_730, 0).UTC(), "blend", fetcher.fetch)
	if err == nil || !errors.Is(err, fetcher.failErr) {
		t.Fatalf("fallback failure must propagate as the ledger's error, got %v", err)
	}
}

// TestEmissionPriorKeysCacheTracksDirtyPairs pins the cache lifecycle across
// ledgers: an upsert replaces the pair's entry with its current keys, a
// partial closure narrows it, and untouched pairs keep their entries — so the
// next diff of any pair reads O(its keys), never the accumulated state.
func TestEmissionPriorKeysCacheTracksDirtyPairs(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	cache := map[[2]string]pairKeySet{}
	closeAt := func(l int64) time.Time { return time.Unix(1_700_000_000+l, 0).UTC() }

	// Ledger 1: A opens two keys, B opens one.
	stateOne := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GAAAA", pool, "CUSDC", contracts.PositionTypeSupply, "100"),
		userRow("GAAAA", pool, "CXLM", contracts.PositionTypeLiability, "50"),
		userRow("GBBBB", pool, "CUSDC", contracts.PositionTypeCollateral, "77"),
	}}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: "GAAAA", PoolContractID: pool, Kind: bindings.DirtyUpsert},
		{Address: "GBBBB", PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}
	if _, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, stateOne, nil, cache, nil, 1, closeAt(1), "blend", nil); err != nil || !ok {
		t.Fatalf("ledger 1: ok=%v err=%v", ok, err)
	}
	if len(cache[[2]string{"GAAAA", pool}]) != 2 || len(cache[[2]string{"GBBBB", pool}]) != 1 {
		t.Fatalf("cache must hold each dirty pair's current keys, got %+v", cache)
	}

	// Ledger 2: A repays the liability (partial closure); B untouched.
	stateTwo := &bindings.LedgerState{Users: []contracts.UserReservePosition{
		userRow("GAAAA", pool, "CUSDC", contracts.PositionTypeSupply, "100"),
		userRow("GBBBB", pool, "CUSDC", contracts.PositionTypeCollateral, "77"),
	}}
	adapter.dirty = []bindings.DirtyPosition{{Address: "GAAAA", PoolContractID: pool, Kind: bindings.DirtyUpsert}}
	positions, _, _, ok, err := emitDirtyPositions(context.Background(), adapter, stateTwo, nil, cache, nil, 2, closeAt(2), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("ledger 2: ok=%v err=%v", ok, err)
	}
	var tombstoned int
	for _, p := range positions {
		if p.Metadata["status"] == "closed" {
			tombstoned++
			if p.AssetID != "CXLM" || p.PositionType != contracts.PositionTypeLiability {
				t.Fatalf("only the repaid liability closes, got %+v", p)
			}
		}
	}
	if tombstoned != 1 {
		t.Fatalf("expected exactly 1 tombstone off the cached basis, got %d: %+v", tombstoned, positions)
	}
	if len(cache[[2]string{"GAAAA", pool}]) != 1 {
		t.Fatalf("A's cache entry must narrow to the surviving key, got %+v", cache[[2]string{"GAAAA", pool}])
	}
	if len(cache[[2]string{"GBBBB", pool}]) != 1 {
		t.Fatalf("untouched B must keep its cache entry, got %+v", cache)
	}
}

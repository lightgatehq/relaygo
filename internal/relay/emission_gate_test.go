package relay

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// The tombstone-gate tests stage the issue #76 defect shape: a full-state
// Positions rewrite whose written bytes still hold a bucket that the state
// builder silently dropped (an index-resolution gap). The state-vs-state diff
// alone reads that drop as an on-chain close; the gate must read the written
// entry itself and refuse the tombstone.

func scSymVal(s string) xdr.ScVal {
	sym := xdr.ScSymbol(s)
	return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym}
}

func scU32Val(v uint32) xdr.ScVal {
	u := xdr.Uint32(v)
	return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &u}
}

func scI128Val(lo uint64) xdr.ScVal {
	p := xdr.Int128Parts{Hi: 0, Lo: xdr.Uint64(lo)}
	return xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &p}
}

func scMapVal(entries ...xdr.ScMapEntry) xdr.ScVal {
	m := xdr.ScMap(entries)
	mp := &m
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &mp}
}

func mapEntry(key, val xdr.ScVal) xdr.ScMapEntry {
	return xdr.ScMapEntry{Key: key, Val: val}
}

// positionsWrite builds the ContractDataChange for a written Positions entry:
// key = vec[Symbol("Positions"), Address(wallet)], value = the given bucket
// map, both base64 XDR exactly as the extraction seam produces them.
func positionsWrite(t *testing.T, pool, wallet string, value xdr.ScVal) bindings.ContractDataChange {
	t.Helper()
	accountID := xdr.MustAddress(wallet)
	address := xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &accountID}
	vec := xdr.ScVec{scSymVal("Positions"), {Type: xdr.ScValTypeScvAddress, Address: &address}}
	vp := &vec
	keyXDR, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &vp})
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	valueXDR, err := xdr.MarshalBase64(value)
	if err != nil {
		t.Fatalf("marshal value: %v", err)
	}
	return bindings.ContractDataChange{
		ContractID: pool,
		KeyXDR:     keyXDR,
		ValueXDR:   &valueXDR,
		Durability: "ContractDataDurabilityPersistent",
		ChangeType: "LedgerEntryChangeTypeLedgerEntryUpdated",
		Live:       true,
	}
}

func poolWithReserves(pool string, reserves map[int32]string) contracts.PoolState {
	p := contracts.PoolState{ContractID: pool}
	for index, asset := range reserves {
		p.Reserves = append(p.Reserves, contracts.ReserveState{ReserveIndex: index, AssetID: asset})
	}
	return p
}

// TestEmissionGateSuppressesPhantomCloseForUnchangedDustBucket is issue #76's
// requested regression fixture: prior state holds bucket A (large, reserve 0)
// and B (dust, reserve 7); a full-state rewrite modifies only A, but the state
// builder silently drops B (resolution gap). The written entry still carries
// BOTH bucket keys, so the emitted rows must contain no close for B — the
// drop surfaces as a suppression, not a fabricated close.
func TestEmissionGateSuppressesPhantomCloseForUnchangedDustBucket(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	const wallet = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const assetA = "CASSETA"
	const assetB = "CASSETB"

	previous := &bindings.LedgerState{
		Pools: []contracts.PoolState{poolWithReserves(pool, map[int32]string{0: assetA, 7: assetB})},
		Users: []contracts.UserReservePosition{
			userRow(wallet, pool, assetA, contracts.PositionTypeCollateral, "1272792951119"),
			userRow(wallet, pool, assetB, contracts.PositionTypeCollateral, "26"),
		},
	}
	// The defect shape: the builder dropped the dust bucket from the folded state.
	next := &bindings.LedgerState{
		Pools: previous.Pools,
		Users: []contracts.UserReservePosition{
			userRow(wallet, pool, assetA, contracts.PositionTypeCollateral, "1272792951200"),
		},
	}
	written := positionsWrite(t, pool, wallet, scMapVal(
		mapEntry(scSymVal("collateral"), scMapVal(
			mapEntry(scU32Val(0), scI128Val(1272792951200)),
			mapEntry(scU32Val(7), scI128Val(26)),
		)),
	))
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: wallet, PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), []bindings.ContractDataChange{written}, 63_508_966, time.Unix(1_752_000_000, 0).UTC(), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	for _, p := range positions {
		if p.AssetID == assetB && p.Metadata["status"] == "closed" {
			t.Fatalf("bucket present in the written entry must never be emitted as closed: %+v", p)
		}
	}
	if len(suppressed) != 1 || suppressed[0].AssetID != assetB || suppressed[0].PositionType != contracts.PositionTypeCollateral {
		t.Fatalf("the dropped-but-written dust bucket must be reported as suppressed, got %+v", suppressed)
	}
	if len(positions) != 1 || positions[0].AssetID != assetA {
		t.Fatalf("the genuinely modified bucket must still emit its upsert row, got %+v", positions)
	}
}

// TestEmissionGateAllowsGenuineKeyDrop: the written entry no longer carries
// the dust bucket's key — a real per-asset closure. The gate must not
// over-suppress: the tombstone is emitted exactly as before.
func TestEmissionGateAllowsGenuineKeyDrop(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	const wallet = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const assetA = "CASSETA"
	const assetB = "CASSETB"

	previous := &bindings.LedgerState{
		Pools: []contracts.PoolState{poolWithReserves(pool, map[int32]string{0: assetA, 7: assetB})},
		Users: []contracts.UserReservePosition{
			userRow(wallet, pool, assetA, contracts.PositionTypeCollateral, "5000"),
			userRow(wallet, pool, assetB, contracts.PositionTypeCollateral, "26"),
		},
	}
	next := &bindings.LedgerState{
		Pools: previous.Pools,
		Users: []contracts.UserReservePosition{
			userRow(wallet, pool, assetA, contracts.PositionTypeCollateral, "5000"),
		},
	}
	written := positionsWrite(t, pool, wallet, scMapVal(
		mapEntry(scSymVal("collateral"), scMapVal(
			mapEntry(scU32Val(0), scI128Val(5000)),
		)),
	))
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: wallet, PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), []bindings.ContractDataChange{written}, 400, time.Unix(1_700_000_400, 0).UTC(), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(suppressed) != 0 {
		t.Fatalf("a key absent from the written entry is a genuine close; nothing to suppress: %+v", suppressed)
	}
	var sawTombstone bool
	for _, p := range positions {
		if p.AssetID == assetB && p.Metadata["status"] == "closed" && p.ShareAmount == "0" {
			sawTombstone = true
		}
	}
	if !sawTombstone {
		t.Fatalf("genuine key drop must still tombstone, got %+v", positions)
	}
}

// TestEmissionGateAllowsEmptyMapRewriteClose: the acceptance-sweep close shape
// (entry survives with EMPTIED bucket maps) carries a written entry whose
// bucket sets are empty — the gate must let every previously-held key
// tombstone through, preserving the 298-closer sweep behavior.
func TestEmissionGateAllowsEmptyMapRewriteClose(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	const wallet = "GA7UMBA276ZRNYY6GAII4NVBI7Y6ZPGUL4JGDBH7BAEULUO7OAL7SQEY"
	const asset = "CASSETA"

	previous := &bindings.LedgerState{
		Pools: []contracts.PoolState{poolWithReserves(pool, map[int32]string{0: asset})},
		Users: []contracts.UserReservePosition{
			userRow(wallet, pool, asset, contracts.PositionTypeCollateral, "1757269709"),
		},
	}
	next := &bindings.LedgerState{Pools: previous.Pools}
	written := positionsWrite(t, pool, wallet, scMapVal(
		mapEntry(scSymVal("collateral"), scMapVal()),
		mapEntry(scSymVal("liabilities"), scMapVal()),
		mapEntry(scSymVal("supply"), scMapVal()),
	))
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: wallet, PoolContractID: pool, Kind: bindings.DirtyUpsert},
	}}

	positions, _, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), []bindings.ContractDataChange{written}, 500, time.Unix(1_700_000_500, 0).UTC(), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(suppressed) != 0 {
		t.Fatalf("emptied maps are a genuine close; nothing to suppress: %+v", suppressed)
	}
	if len(positions) != 1 || positions[0].Metadata["status"] != "closed" {
		t.Fatalf("empty-map rewrite must tombstone the held key, got %+v", positions)
	}
}

// TestEmissionGateGoldenPhantomClose63508966 freezes the actual #76 incident:
// mainnet ledger 63,508,966's five-bucket Positions rewrite (raw key/value
// XDR from bronze close-meta). The fold recorded four buckets and fabricated
// a close for the unchanged reserve-7 dust bucket (26 stroops). Staged
// against the gate, the written bytes must win: no close row, one
// suppression.
func TestEmissionGateGoldenPhantomClose63508966(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("testdata", "phantom_close_63508966.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var fixture struct {
		LedgerSeq     int64  `json:"ledger_seq"`
		ContractID    string `json:"contract_id"`
		Address       string `json:"address"`
		AssetReserve7 string `json:"asset_reserve_7"`
		KeyXDR        string `json:"key_xdr"`
		ValueXDR      string `json:"value_xdr"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	change := bindings.ContractDataChange{
		ContractID: fixture.ContractID,
		KeyXDR:     fixture.KeyXDR,
		ValueXDR:   &fixture.ValueXDR,
		Live:       true,
	}

	// The written entry's raw bucket key sets, decoded from the frozen bytes:
	// collateral {0, 1, 3, 7}, liabilities {1}, supply empty.
	written := writtenPositionEntries([]bindings.ContractDataChange{change}, map[string]struct{}{fixture.ContractID: {}})
	entry, ok := written[[2]string{fixture.Address, fixture.ContractID}]
	if !ok {
		t.Fatalf("fixture write not decoded; got %+v", written)
	}
	wantCollateral := map[int32]struct{}{0: {}, 1: {}, 3: {}, 7: {}}
	if len(entry.buckets["collateral"]) != len(wantCollateral) {
		t.Fatalf("collateral bucket keys = %v, want indices 0,1,3,7", entry.buckets["collateral"])
	}
	for idx := range wantCollateral {
		if _, ok := entry.buckets["collateral"][idx]; !ok {
			t.Fatalf("collateral bucket missing index %d: %v", idx, entry.buckets["collateral"])
		}
	}
	if len(entry.buckets["liabilities"]) != 1 {
		t.Fatalf("liabilities bucket keys = %v, want exactly index 1", entry.buckets["liabilities"])
	}
	if len(entry.buckets["supply"]) != 0 {
		t.Fatalf("supply bucket must be empty, got %v", entry.buckets["supply"])
	}

	const asset0 = "CASSET0"
	const asset1 = "CASSET1"
	const asset3 = "CASSET3"
	reserves := map[int32]string{0: asset0, 1: asset1, 3: asset3, 7: fixture.AssetReserve7}
	previous := &bindings.LedgerState{
		Pools: []contracts.PoolState{poolWithReserves(fixture.ContractID, reserves)},
		Users: []contracts.UserReservePosition{
			userRow(fixture.Address, fixture.ContractID, asset0, contracts.PositionTypeCollateral, "1272792951119"),
			userRow(fixture.Address, fixture.ContractID, asset1, contracts.PositionTypeCollateral, "155913891941"),
			userRow(fixture.Address, fixture.ContractID, asset3, contracts.PositionTypeCollateral, "9"),
			userRow(fixture.Address, fixture.ContractID, fixture.AssetReserve7, contracts.PositionTypeCollateral, "26"),
			userRow(fixture.Address, fixture.ContractID, asset1, contracts.PositionTypeLiability, "120223750519"),
		},
	}
	// The defect: the folded state dropped reserve 7 while the written entry
	// (frozen above) still holds it.
	next := &bindings.LedgerState{Pools: previous.Pools}
	for _, u := range previous.Users {
		if u.AssetID == fixture.AssetReserve7 {
			continue
		}
		next.Users = append(next.Users, u)
	}
	adapter := &scriptedEmissionAdapter{dirty: []bindings.DirtyPosition{
		{Address: fixture.Address, PoolContractID: fixture.ContractID, Kind: bindings.DirtyUpsert},
	}}

	positions, _, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, next, previous, priorKeysOf(previous), []bindings.ContractDataChange{change}, fixture.LedgerSeq, time.Unix(1_752_699_038, 0).UTC(), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	for _, p := range positions {
		if p.Metadata["status"] == "closed" {
			t.Fatalf("ledger %d must fabricate no close (the chain holds reserve 7 open), got %+v", fixture.LedgerSeq, p)
		}
	}
	if len(suppressed) != 1 || suppressed[0].AssetID != fixture.AssetReserve7 {
		t.Fatalf("the reserve-7 drop must surface as exactly one suppression, got %+v", suppressed)
	}
	if len(positions) != 4 {
		t.Fatalf("the four recorded buckets must still emit, got %d: %+v", len(positions), positions)
	}
}

// TestEmissionEvictedWindowStaysSilent stages the issue #77 defect shape at
// the emission seam: a wallet whose Positions entry TTL-lapsed (archived) and
// was NOT touched by this ledger's changes must produce no rows at all — no
// revaluation inside the evicted window (the class deleted by the #77 data
// fix) and no tombstone (archival is never a close). The engine's silence
// across the window is the adjudicated-correct behavior the fold now matches.
func TestEmissionEvictedWindowStaysSilent(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	archived := userRow("GDORMANT", pool, "CASSET2", contracts.PositionTypeCollateral, "17999621615")
	archived.Archived = true
	archived.ArchivedLedgerSeq = 61_552_737
	state := &bindings.LedgerState{Users: []contracts.UserReservePosition{archived}}
	// No dirty pairs: the lapsed wallet was not written this ledger. Reserve
	// rate ticks may have landed, but they touch the pool's own entries, not
	// this wallet's Positions entry.
	adapter := &scriptedEmissionAdapter{}

	positions, summaries, suppressed, ok, err := emitDirtyPositions(context.Background(), adapter, state, state, priorKeysOf(state), nil, 62_000_000, time.Unix(1_752_000_000, 0).UTC(), "blend", nil)
	if err != nil || !ok {
		t.Fatalf("emitDirtyPositions: ok=%v err=%v", ok, err)
	}
	if len(positions) != 0 || len(summaries) != 0 || len(suppressed) != 0 {
		t.Fatalf("an untouched archived pair must emit nothing inside its evicted window, got positions=%+v summaries=%+v suppressed=%+v", positions, summaries, suppressed)
	}
}

package relay

// Dirty-scoped AMM emission (#66): the scoped path must be output-identical
// to the reference full-scan path — same pools, same components, same reward
// rows in the same order, same window-end snapshot — and its quiet-ledger
// cost must stay flat while accumulated position count grows.

import (
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// fakeAMMAdapter is a minimal whole-state AMM adapter: Transform decomposes
// every pool and every live position, exactly the contract shapeAMMEmission
// filters against. The base type deliberately does NOT implement
// bindings.AMMDirtyPositionsProvider — it drives the reference path.
type fakeAMMAdapter struct{}

func (f *fakeAMMAdapter) ID() string       { return "fake-amm" }
func (f *fakeAMMAdapter) Protocol() string { return "fake-amm" }

func (f *fakeAMMAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	out := &bindings.TransformOutput{}
	if input.State == nil {
		return out, nil
	}
	pools := map[string]bindings.AMMPoolState{}
	for _, p := range input.State.AMMPools {
		pools[p.ContractID] = p
		out.AMMPools = append(out.AMMPools, bindings.AMMPool{
			ContractID: p.ContractID,
			Protocol:   p.Protocol,
			PoolType:   p.PoolType,
		})
	}
	for _, pos := range input.State.AMMPositions {
		pool, ok := pools[pos.PoolContractID]
		if !ok || len(pool.Tokens) == 0 {
			continue
		}
		live := (pos.SharesRaw != "" && pos.SharesRaw != "0") ||
			(pos.LiquidityRaw != "" && pos.LiquidityRaw != "0")
		if !live {
			continue
		}
		kind := "lp_principal"
		var lower, upper *int32
		if pos.TickLower != 0 || pos.TickUpper != 0 {
			kind = "range_principal"
			lo, hi := pos.TickLower, pos.TickUpper
			lower, upper = &lo, &hi
		}
		for _, tok := range pool.Tokens {
			out.AMMComponents = append(out.AMMComponents, bindings.AMMPositionComponent{
				Address:        pos.Address,
				Protocol:       "fake-amm",
				PoolContractID: pos.PoolContractID,
				ComponentKind:  kind,
				AssetID:        tok.AssetID,
				AmountRaw:      pos.SharesRaw,
				ShareAmountRaw: pos.SharesRaw,
				TickLower:      lower,
				TickUpper:      upper,
				LedgerSeq:      input.LedgerSeq,
				Timestamp:      input.CloseTime.UTC(),
			})
		}
	}
	return out, nil
}

// fakeDirtyAMMAdapter layers the dirty capability on top: the test scripts
// the per-ledger dirty set exactly as a real adapter's fold would report it.
type fakeDirtyAMMAdapter struct {
	fakeAMMAdapter
	dirty []bindings.DirtyAMMPosition
}

func (f *fakeDirtyAMMAdapter) LastDirtyAMMPositions() []bindings.DirtyAMMPosition { return f.dirty }

func testContractID(seed byte) string {
	var raw [32]byte
	for i := range raw {
		raw[i] = seed
	}
	return strkey.MustEncode(strkey.VersionByteContract, raw[:])
}

func testAccountID(seed byte) string {
	var raw [32]byte
	for i := range raw {
		raw[i] = seed
	}
	return strkey.MustEncode(strkey.VersionByteAccountID, raw[:])
}

func mustScAddress(t testing.TB, id string) xdr.ScVal {
	t.Helper()
	var addr xdr.ScAddress
	if id[0] == 'C' {
		raw := strkey.MustDecode(strkey.VersionByteContract, id)
		var h xdr.ContractId
		copy(h[:], raw)
		addr = xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &h}
	} else {
		raw := strkey.MustDecode(strkey.VersionByteAccountID, id)
		var key xdr.Uint256
		copy(key[:], raw)
		accountID := xdr.AccountId(xdr.PublicKey{Type: xdr.PublicKeyTypePublicKeyTypeEd25519, Ed25519: &key})
		addr = xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &accountID}
	}
	v, err := xdr.NewScVal(xdr.ScValTypeScvAddress, addr)
	if err != nil {
		t.Fatalf("scval address: %v", err)
	}
	return v
}

func scSym(t testing.TB, s string) xdr.ScVal {
	t.Helper()
	v, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol(s))
	if err != nil {
		t.Fatalf("scval sym: %v", err)
	}
	return v
}

func scI32(t testing.TB, n int32) xdr.ScVal {
	t.Helper()
	v, err := xdr.NewScVal(xdr.ScValTypeScvI32, xdr.Int32(n))
	if err != nil {
		t.Fatalf("scval i32: %v", err)
	}
	return v
}

func scVecB64(t testing.TB, items ...xdr.ScVal) string {
	t.Helper()
	vec := xdr.ScVec(items)
	v, err := xdr.NewScVal(xdr.ScValTypeScvVec, &vec)
	if err != nil {
		t.Fatalf("scval vec: %v", err)
	}
	b64, err := xdr.MarshalBase64(v)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	return b64
}

func scI128B64(t testing.TB, lo uint64) string {
	t.Helper()
	v, err := xdr.NewScVal(xdr.ScValTypeScvI128, xdr.Int128Parts{Lo: xdr.Uint64(lo)})
	if err != nil {
		t.Fatalf("scval i128: %v", err)
	}
	b64, err := xdr.MarshalBase64(v)
	if err != nil {
		t.Fatalf("marshal value: %v", err)
	}
	return b64
}

func sortedComponents(in []bindings.AMMPositionComponent) []bindings.AMMPositionComponent {
	out := append([]bindings.AMMPositionComponent(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		ka := fmt.Sprintf("%s|%s|%s|%s|%v|%v", a.PoolContractID, a.Address, a.ComponentKind, a.AssetID, a.TickLower == nil, a.TickUpper == nil)
		kb := fmt.Sprintf("%s|%s|%s|%s|%v|%v", b.PoolContractID, b.Address, b.ComponentKind, b.AssetID, b.TickLower == nil, b.TickUpper == nil)
		if ka != kb {
			return ka < kb
		}
		return tickOrZero(a.TickLower) < tickOrZero(b.TickLower)
	})
	return out
}

func tickOrZero(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

// ammLedgerStep is one scripted fold result: the post-fold state, the raw
// change signals, and the dirty identities the fold touched.
type ammLedgerStep struct {
	next    *bindings.LedgerState
	changes []bindings.ContractDataChange
	dirty   []bindings.DirtyAMMPosition
}

func sortAMMState(s *bindings.LedgerState) *bindings.LedgerState {
	sort.Slice(s.AMMPools, func(i, j int) bool { return s.AMMPools[i].ContractID < s.AMMPools[j].ContractID })
	sort.Slice(s.AMMPositions, func(i, j int) bool {
		a, b := s.AMMPositions[i], s.AMMPositions[j]
		return ammSortKey(a.PoolContractID, a.Address, a.TickLower, a.TickUpper) <
			ammSortKey(b.PoolContractID, b.Address, b.TickLower, b.TickUpper)
	})
	return s
}

// TestAMMEmissionDirtyScopedMatchesReference replays one scripted multi-ledger
// scenario through both paths — an adapter with the dirty capability and one
// without — and requires identical emission at every ledger, plus an identical
// window-end snapshot. The scenario covers: creation, quiet ledger, share
// mutation, pre-window zero-write tombstone, reward checkpoint write and
// change, concentrated range creation and on-chain removal.
func TestAMMEmissionDirtyScopedMatchesReference(t *testing.T) {
	pool := testContractID(0x11)
	shareToken := testContractID(0x22)
	rewardToken := testContractID(0x33)
	asset0 := testContractID(0x44)
	asset1 := testContractID(0x55)
	alice := testAccountID(0x01)
	bob := testAccountID(0x02)
	carol := testAccountID(0x03) // pre-window holder: never in state
	closeTime := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

	poolState := bindings.AMMPoolState{
		Protocol:   "fake-amm",
		ContractID: pool,
		PoolType:   "volatile",
		Tokens: []bindings.AMMTokenReserve{
			{AssetID: asset0, ReserveRaw: "1000"},
			{AssetID: asset1, ReserveRaw: "2000"},
		},
		RewardTokenID: rewardToken,
	}

	state := func(positions ...bindings.AMMPositionState) *bindings.LedgerState {
		return sortAMMState(&bindings.LedgerState{
			AMMPools:     []bindings.AMMPoolState{poolState},
			AMMPositions: positions,
		})
	}

	alicePos := func(shares, pending string) bindings.AMMPositionState {
		return bindings.AMMPositionState{
			Address: alice, PoolContractID: pool, SharesRaw: shares,
			PendingRewardRaw: pending, HadShares: true,
		}
	}
	bobRange := bindings.AMMPositionState{
		Address: bob, PoolContractID: pool, LiquidityRaw: "777",
		TickLower: -60, TickUpper: 120, HadShares: true,
	}

	balanceKey := func(owner string) string { return scVecB64(t, scSym(t, "Balance"), mustScAddress(t, owner)) }
	positionKey := func(owner string, lo, hi int32) string {
		return scVecB64(t, scSym(t, "Position"), mustScAddress(t, owner), scI32(t, lo), scI32(t, hi))
	}
	rewardKey := func(owner string) string {
		return scVecB64(t, scSym(t, "UserRewardData"), mustScAddress(t, owner))
	}
	zeroVal := scI128B64(t, 0)
	liveVal := scI128B64(t, 500)

	steps := []ammLedgerStep{
		// L1: alice's classic holding and bob's range appear; alice's first
		// reward checkpoint arrives with them.
		{
			next: state(alicePos("500", "9"), bobRange),
			changes: []bindings.ContractDataChange{
				{ContractID: shareToken, KeyXDR: balanceKey(alice), ValueXDR: &liveVal, ChangeType: "Updated", Live: true},
				{ContractID: pool, KeyXDR: positionKey(bob, -60, 120), ValueXDR: &liveVal, ChangeType: "Created", Live: true},
				{ContractID: pool, KeyXDR: rewardKey(alice), ValueXDR: &liveVal, ChangeType: "Created", Live: true},
			},
			dirty: []bindings.DirtyAMMPosition{
				{Address: alice, PoolContractID: pool, Kind: bindings.DirtyUpsert},
				{Address: bob, PoolContractID: pool, TickLower: -60, TickUpper: 120, Kind: bindings.DirtyUpsert},
			},
		},
		// L2: quiet — nothing owned changed.
		{
			next:    state(alicePos("500", "9"), bobRange),
			changes: nil,
			dirty:   nil,
		},
		// L3: alice's shares move; carol's PRE-WINDOW holding is zeroed on
		// chain (never folded, so the zero rows are synthesized from the key).
		{
			next: state(alicePos("650", "9"), bobRange),
			changes: []bindings.ContractDataChange{
				{ContractID: shareToken, KeyXDR: balanceKey(alice), ValueXDR: &liveVal, ChangeType: "Updated", Live: true},
				{ContractID: shareToken, KeyXDR: balanceKey(carol), ValueXDR: &zeroVal, ChangeType: "Updated", Live: true},
			},
			dirty: []bindings.DirtyAMMPosition{
				{Address: alice, PoolContractID: pool, Kind: bindings.DirtyUpsert},
			},
		},
		// L4: alice's reward checkpoint advances (state-only signal: the raw
		// entry decode lives in the adapter).
		{
			next: state(alicePos("650", "21"), bobRange),
			changes: []bindings.ContractDataChange{
				{ContractID: pool, KeyXDR: rewardKey(alice), ValueXDR: &liveVal, ChangeType: "Updated", Live: true},
			},
			dirty: []bindings.DirtyAMMPosition{
				{Address: alice, PoolContractID: pool, Kind: bindings.DirtyUpsert},
			},
		},
		// L5: bob's range position is REMOVED on-chain; it leaves state
		// entirely and must stay gone at window end.
		{
			next: state(alicePos("650", "21")),
			changes: []bindings.ContractDataChange{
				{ContractID: pool, KeyXDR: positionKey(bob, -60, 120), ChangeType: "LedgerEntryChangeTypeLedgerEntryRemoved"},
			},
			dirty: []bindings.DirtyAMMPosition{
				{Address: bob, PoolContractID: pool, TickLower: -60, TickUpper: 120, Kind: bindings.DirtyRemoval},
			},
		},
	}

	scopedAdapter := &fakeDirtyAMMAdapter{}
	scopedReg := &AdapterRegistration{
		ProtocolID: "fake-amm",
		Adapter:    scopedAdapter,
		AMMShareTokens: map[string]string{
			shareToken: pool,
		},
	}
	referenceReg := &AdapterRegistration{
		ProtocolID: "fake-amm",
		Adapter:    &fakeAMMAdapter{},
		AMMShareTokens: map[string]string{
			shareToken: pool,
		},
	}

	var prior *bindings.LedgerState
	for i, step := range steps {
		ledgerSeq := int64(100 + i)
		ct := closeTime.Add(time.Duration(i) * 5 * time.Second)
		scopedAdapter.dirty = step.dirty
		transformFor := func(reg *AdapterRegistration) func() (*bindings.TransformOutput, error) {
			return func() (*bindings.TransformOutput, error) {
				return reg.Adapter.Transform(bindings.TransformInput{LedgerSeq: ledgerSeq, CloseTime: ct, State: step.next})
			}
		}
		scoped, err := shapeAMMEmission(scopedReg, prior, step.next, step.changes, transformFor(scopedReg), ledgerSeq, ct)
		if err != nil {
			t.Fatalf("ledger %d scoped: %v", ledgerSeq, err)
		}
		reference, err := shapeAMMEmission(referenceReg, prior, step.next, step.changes, transformFor(referenceReg), ledgerSeq, ct)
		if err != nil {
			t.Fatalf("ledger %d reference: %v", ledgerSeq, err)
		}
		if !reflect.DeepEqual(scoped.pools, reference.pools) {
			t.Fatalf("ledger %d pools diverge:\nscoped:    %+v\nreference: %+v", ledgerSeq, scoped.pools, reference.pools)
		}
		if !reflect.DeepEqual(sortedComponents(scoped.components), sortedComponents(reference.components)) {
			t.Fatalf("ledger %d components diverge:\nscoped:    %+v\nreference: %+v", ledgerSeq, sortedComponents(scoped.components), sortedComponents(reference.components))
		}
		// Reward rows compare UNSORTED: the scoped path must reproduce the
		// reference append order exactly.
		if !reflect.DeepEqual(scoped.rewards, reference.rewards) {
			t.Fatalf("ledger %d rewards diverge:\nscoped:    %+v\nreference: %+v", ledgerSeq, scoped.rewards, reference.rewards)
		}
		if i == 1 && !scoped.empty() {
			t.Fatalf("quiet ledger %d emitted: %+v", ledgerSeq, scoped)
		}
		if i != 1 && scoped.empty() {
			t.Fatalf("ledger %d expected emission, got none", ledgerSeq)
		}
		if !reflect.DeepEqual(scopedReg.ammBook.removedRanges, referenceReg.ammBook.removedRanges) {
			t.Fatalf("ledger %d removedRanges diverge: %v vs %v", ledgerSeq, scopedReg.ammBook.removedRanges, referenceReg.ammBook.removedRanges)
		}
		scopedReg.priorState = step.next
		referenceReg.priorState = step.next
		prior = step.next
	}

	scopedEnd, scopedLedger, _, err := shapeAMMWindowEnd(scopedReg)
	if err != nil {
		t.Fatalf("scoped window end: %v", err)
	}
	referenceEnd, referenceLedger, _, err := shapeAMMWindowEnd(referenceReg)
	if err != nil {
		t.Fatalf("reference window end: %v", err)
	}
	if scopedLedger != referenceLedger {
		t.Fatalf("window-end ledger diverges: %d vs %d", scopedLedger, referenceLedger)
	}
	if !reflect.DeepEqual(sortedComponents(scopedEnd.components), sortedComponents(referenceEnd.components)) {
		t.Fatalf("window-end components diverge:\nscoped:    %+v\nreference: %+v", sortedComponents(scopedEnd.components), sortedComponents(referenceEnd.components))
	}
	// Bob's removed range must not resurrect; carol's zeroed pre-window
	// holding must re-emit. Both are asserted via the shared reference, but
	// pin the semantics here so a joint regression cannot slip through.
	foundCarol := false
	for _, c := range scopedEnd.components {
		if c.Address == bob {
			t.Fatalf("window end resurrected removed range: %+v", c)
		}
		if c.Address == carol {
			foundCarol = true
		}
	}
	if !foundCarol {
		t.Fatalf("window end dropped carol's zeroed pre-window holding: %+v", scopedEnd.components)
	}
}

// TestAMMQuietLedgerEmissionFlatUnderGrowth pins the #66 fix: with the dirty
// capability, a quiet ledger's emission cost must not grow with accumulated
// position count. Thresholds live HERE: 10x positions may cost at most 2x
// the small-state allocations (the fixed per-call overhead is O(pools), so
// the ratio should be ~1.0; 2x is the regression alarm, far below the ~10x
// an O(n) scan would show). The reference path without the capability is
// measured alongside to prove the benchmark can tell the difference.
func TestAMMQuietLedgerEmissionFlatUnderGrowth(t *testing.T) {
	pool := testContractID(0x11)
	closeTime := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	poolState := bindings.AMMPoolState{
		Protocol:   "fake-amm",
		ContractID: pool,
		PoolType:   "volatile",
		Tokens: []bindings.AMMTokenReserve{
			{AssetID: testContractID(0x44), ReserveRaw: "1000"},
			{AssetID: testContractID(0x55), ReserveRaw: "2000"},
		},
	}
	build := func(n int) *bindings.LedgerState {
		positions := make([]bindings.AMMPositionState, 0, n)
		for i := 0; i < n; i++ {
			var raw [32]byte
			raw[0] = byte(i >> 16)
			raw[1] = byte(i >> 8)
			raw[2] = byte(i)
			positions = append(positions, bindings.AMMPositionState{
				Address:        strkey.MustEncode(strkey.VersionByteAccountID, raw[:]),
				PoolContractID: pool,
				SharesRaw:      "500",
				HadShares:      true,
			})
		}
		return sortAMMState(&bindings.LedgerState{
			AMMPools:     []bindings.AMMPoolState{poolState},
			AMMPositions: positions,
		})
	}

	quietCost := func(adapter ProtocolAdapter, state *bindings.LedgerState) float64 {
		reg := &AdapterRegistration{ProtocolID: "fake-amm", Adapter: adapter}
		return testing.AllocsPerRun(50, func() {
			emission, err := shapeAMMEmission(reg, state, state, nil, func() (*bindings.TransformOutput, error) {
				t.Fatal("quiet ledger must not call transform")
				return nil, nil
			}, 100, closeTime)
			if err != nil {
				t.Fatalf("quiet emission: %v", err)
			}
			if !emission.empty() {
				t.Fatalf("quiet ledger emitted: %+v", emission)
			}
		})
	}

	const small, large = 2000, 20000
	scopedSmall := quietCost(&fakeDirtyAMMAdapter{}, build(small))
	scopedLarge := quietCost(&fakeDirtyAMMAdapter{}, build(large))
	referenceSmall := quietCost(&fakeAMMAdapter{}, build(small))
	referenceLarge := quietCost(&fakeAMMAdapter{}, build(large))

	t.Logf("quiet-ledger allocs: scoped %.0f -> %.0f (10x positions), reference %.0f -> %.0f",
		scopedSmall, scopedLarge, referenceSmall, referenceLarge)

	if scopedLarge > scopedSmall*2+8 {
		t.Fatalf("dirty-scoped quiet-ledger cost grew with state: %.0f allocs at %d positions vs %.0f at %d (threshold 2x)",
			scopedLarge, large, scopedSmall, small)
	}
	// Sanity: the measurement itself must be able to see O(n) growth, or the
	// flatness assertion above proves nothing.
	if referenceLarge < referenceSmall*4 {
		t.Fatalf("reference path no longer scales with state (%.0f -> %.0f); benchmark assumptions stale — revisit thresholds",
			referenceSmall, referenceLarge)
	}
}

// BenchmarkQuietLedgerAMMEmission reports the raw quiet-ledger numbers behind
// the flatness test: scoped vs reference at 2k and 20k accumulated positions.
func BenchmarkQuietLedgerAMMEmission(b *testing.B) {
	pool := testContractID(0x11)
	closeTime := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	poolState := bindings.AMMPoolState{
		Protocol: "fake-amm", ContractID: pool, PoolType: "volatile",
		Tokens: []bindings.AMMTokenReserve{
			{AssetID: testContractID(0x44), ReserveRaw: "1000"},
			{AssetID: testContractID(0x55), ReserveRaw: "2000"},
		},
	}
	build := func(n int) *bindings.LedgerState {
		positions := make([]bindings.AMMPositionState, 0, n)
		for i := 0; i < n; i++ {
			var raw [32]byte
			raw[0], raw[1], raw[2] = byte(i>>16), byte(i>>8), byte(i)
			positions = append(positions, bindings.AMMPositionState{
				Address:        strkey.MustEncode(strkey.VersionByteAccountID, raw[:]),
				PoolContractID: pool,
				SharesRaw:      "500",
				HadShares:      true,
			})
		}
		return sortAMMState(&bindings.LedgerState{
			AMMPools:     []bindings.AMMPoolState{poolState},
			AMMPositions: positions,
		})
	}
	for _, n := range []int{2000, 20000} {
		state := build(n)
		for name, adapter := range map[string]ProtocolAdapter{
			"scoped":    &fakeDirtyAMMAdapter{},
			"reference": &fakeAMMAdapter{},
		} {
			b.Run(fmt.Sprintf("%s/positions_%d", name, n), func(b *testing.B) {
				reg := &AdapterRegistration{ProtocolID: "fake-amm", Adapter: adapter}
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					_, err := shapeAMMEmission(reg, state, state, nil, func() (*bindings.TransformOutput, error) {
						return nil, nil
					}, 100, closeTime)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

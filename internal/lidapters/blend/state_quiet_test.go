package blend

// Quiet-ledger snapshot cost (#67): when a ledger touches no position, the
// incremental strategy's snapshot must reuse the last output's pending/users
// slices instead of copying every accumulated entry — so quiet-ledger cost
// stays flat as state grows. The byte-identity of that reuse against the
// paranoid strategy is enforced by the parity suite (state_parity_test.go);
// this test pins the cost.

import "testing"

// TestQuietLedgerSnapshotCostFlatUnderAccumulation folds quiet ledgers (no
// changes) against 1,000 and 10,000 accumulated users. Thresholds live here:
// 10x users may cost at most 2x the small-state allocations per quiet ledger
// (it should be ~1x); before the slice-reuse fix the ratio tracked user
// count (~10x), because snapshot rebuilt both output slices from scratch on
// every ledger, dirty or not.
func TestQuietLedgerSnapshotCostFlatUnderAccumulation(t *testing.T) {
	measure := func(nUsers int) int64 {
		result := testing.Benchmark(func(b *testing.B) {
			poolID := benchContract(b, 1)
			adapter, err := New(Config{StateMode: StateModeIncremental})
			if err != nil {
				b.Fatalf("new adapter: %v", err)
			}
			// The first fold reseeds the mirror from the synthetic prior —
			// the one paid O(state) ledger; quiet folds continue from it.
			state, err := adapter.DecodeState(benchPrior(b, poolID, nUsers), nil, 999)
			if err != nil {
				b.Fatalf("seed decode: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := adapter.DecodeState(state, nil, int64(1000+i))
				if err != nil {
					b.Fatalf("decode: %v", err)
				}
				state = next
			}
		})
		return result.AllocsPerOp()
	}

	small := measure(1000)
	large := measure(10000)
	t.Logf("quiet-ledger snapshot allocs/op: %d at 1k users -> %d at 10k users", small, large)
	if large > small*2+16 {
		t.Fatalf("quiet-ledger snapshot cost grew with accumulated users: %d -> %d allocs/op (threshold 2x)", small, large)
	}
}

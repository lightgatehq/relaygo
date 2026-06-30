package i4

import (
	"regexp"
	"testing"
)

// TestFrozenOracleParsesWithExpectedGrain pins the committed plan-IV ground-truth fixture
// (oracle_testnet_v2.json) as a DB-free contract: it must parse, carry the meta replay anchor,
// and be keyed to relay's TypedUserPositions / Reserve grain (raw per-(pool,address,asset_id,
// position_type) amounts + per-reserve b_rate/d_rate). The docker-gated I4 harness consumes this
// fixture but skips by default, so this is the only automatic guard that the frozen oracle stays
// loadable and correctly shaped for the correctness leg (D-10).
func TestFrozenOracleParsesWithExpectedGrain(t *testing.T) {
	o, err := LoadOracle()
	if err != nil {
		t.Fatalf("LoadOracle: %v", err)
	}

	if o.Meta.PinnedLedger == 0 {
		t.Error("frozen oracle missing meta.pinned_ledger replay anchor")
	}
	if o.Meta.PoolID == "" {
		t.Error("frozen oracle missing meta.pool_id")
	}
	if len(o.Reserves) == 0 {
		t.Fatal("frozen oracle has no reserves")
	}
	if len(o.Positions) == 0 {
		t.Fatal("frozen oracle has no positions")
	}

	for i, r := range o.Reserves {
		if r.PoolContractID == "" || r.AssetID == "" {
			t.Errorf("reserve[%d] not keyed to (pool, asset): %+v", i, r)
		}
		if r.BRate == "" || r.DRate == "" {
			t.Errorf("reserve[%d] missing b_rate/d_rate (the D-10 rate accumulators): %+v", i, r)
		}
	}

	for i, p := range o.Positions {
		if p.PoolContractID == "" || p.Address == "" || p.AssetID == "" || p.PositionType == "" {
			t.Errorf("position[%d] not keyed to (pool,address,asset_id,position_type): %+v", i, p)
		}
		if p.BTokensRaw == "" && p.DTokensRaw == "" && p.UnderlyingRaw == "" {
			t.Errorf("position[%d] carries no raw amount", i)
		}
	}
}

// TestFrozenOracleExcludesDerivedValuation guards the D-10 grain boundary: the oracle's diffable
// surface is raw state only. Health-factor / USD / borrow-limit are the deferred T2-8 valuation
// layer that relay's core does not emit this sprint, so they must not leak into the fixture (a
// re-pin that reintroduced them would make the correctness leg assert numbers the pipeline can't
// produce). Mirrors the plan-IV Done-when grep.
func TestFrozenOracleExcludesDerivedValuation(t *testing.T) {
	forbidden := regexp.MustCompile(`(?i)health_?factor|usd|borrow_?limit`)
	if loc := forbidden.FindString(string(oracleFixture)); loc != "" {
		t.Errorf("frozen oracle contains a deferred-T2-8 valuation field (%q); the I4 grain is raw state only", loc)
	}
}

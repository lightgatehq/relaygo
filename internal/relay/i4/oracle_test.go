package i4

import (
	"regexp"
	"testing"

	"github.com/shopspring/decimal"
)

// TestAssertWithinToleranceHasTeeth is the zero-DB proof that the valuation gate is
// price-sensitive: the exact folded health factor passes, but a health factor
// perturbed past the band fails. Without this, a regression that widened the band
// (or compared the wrong field) could let a wrong oracle decode through unnoticed.
func TestAssertWithinToleranceHasTeeth(t *testing.T) {
	tol := decimal.RequireFromString(valuationTolerance)

	// JASON's frozen cross-asset health factor and the value the fold reproduces.
	const expected = "59.38241469884524"
	const folded = "59.38241480645897368"

	if err := assertWithinTolerance("JASON health_factor", expected, folded, tol); err != nil {
		t.Fatalf("in-band health factor flagged as a mismatch: %v", err)
	}

	// Perturb the expected health factor by one full unit — far outside ±0.001.
	perturbed, err := decimal.NewFromString(expected)
	if err != nil {
		t.Fatalf("parse expected: %v", err)
	}
	perturbed = perturbed.Add(decimal.NewFromInt(1))
	if err := assertWithinTolerance("JASON health_factor", perturbed.String(), folded, tol); err == nil {
		t.Fatal("a perturbed expected health factor was NOT flagged — the correctness gate has no teeth")
	}

	// A blank gold value (the leg ran but the summary row was empty) must also fail.
	if err := assertWithinTolerance("JASON health_factor", expected, "", tol); err == nil {
		t.Fatal("an empty gold value was accepted — the gate would pass on missing gold")
	}
}

// TestLoadGroundTruthShape pins the rich ground truth the correctness leg asserts
// against: it must parse, carry the pinned ledger, and include at least one
// cross-asset wallet with a non-empty expected health factor (the price-sensitive
// assertion). This is the DB-free guard that the file stays loadable and shaped.
func TestLoadGroundTruthShape(t *testing.T) {
	gt, err := LoadGroundTruth()
	if err != nil {
		t.Fatalf("LoadGroundTruth: %v", err)
	}
	if gt.Meta.LedgerSeq == 0 {
		t.Error("ground truth missing meta.ledger_seq pinned anchor")
	}
	if len(gt.Wallets) == 0 {
		t.Fatal("ground truth has no wallets")
	}
	sawCrossAsset := false
	for _, w := range gt.Wallets {
		if w.ExpectedHealthFactor == "" {
			t.Errorf("wallet %s missing expected_health_factor", w.Name)
		}
		if w.CrossAsset {
			sawCrossAsset = true
		}
	}
	if !sawCrossAsset {
		t.Error("ground truth has no cross-asset wallet; the price-sensitive gate would be vacuous")
	}
}

// TestFrozenOracleParsesWithExpectedGrain pins the committed ground-truth fixture
// (oracle_testnet_v2.json) as a DB-free contract: it must parse, carry the meta replay anchor,
// and be keyed to relay's TypedUserPositions / Reserve grain (raw per-(pool,address,asset_id,
// position_type) amounts + per-reserve b_rate/d_rate). The docker-gated I4 harness consumes this
// fixture but skips by default, so this is the only automatic guard that the frozen oracle stays
// loadable and correctly shaped for the correctness leg.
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

// TestFrozenOracleExcludesDerivedValuation guards the grain boundary: the oracle's diffable
// surface is raw state only. Health-factor / USD / borrow-limit are the deferred valuation
// layer that relay's core does not emit, so they must not leak into the fixture — a re-pin that
// reintroduced them would make the correctness leg assert numbers the pipeline can't produce.
func TestFrozenOracleExcludesDerivedValuation(t *testing.T) {
	forbidden := regexp.MustCompile(`(?i)health_?factor|usd|borrow_?limit`)
	if loc := forbidden.FindString(string(oracleFixture)); loc != "" {
		t.Errorf("frozen oracle contains a deferred-T2-8 valuation field (%q); the I4 grain is raw state only", loc)
	}
}

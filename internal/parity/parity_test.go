// Package parity holds the relay's on-chain valuation and health-factor parity
// gate. It loads a frozen per-wallet testnet ground truth and runs the same
// adapter math the relay write path runs, asserting the decoded oracle price
// produces a health factor within 0.001 of the Blend SDK on every wallet,
// including a cross-asset wallet where the collateral and debt assets differ so
// the oracle price does not cancel out. A sibling perturbation check doubles the
// collateral oracle price and proves the health factor genuinely moves, so a
// wrong oracle decode could never silently pass this gate.
package parity

import (
	"encoding/json"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"math/big"
	"os"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/shopspring/decimal"
)

// reserveRecord is one reserve a wallet touches: its own oracle price, rates,
// collateral/liability factors, token balances and decimals.
type reserveRecord struct {
	AssetCode      string `json:"asset_code"`
	AssetID        string `json:"asset_id"`
	OraclePriceRaw string `json:"oracle_price_raw"`
	OracleDecimals int32  `json:"oracle_decimals"`
	BRateRaw       string `json:"b_rate_raw"`
	DRateRaw       string `json:"d_rate_raw"`
	BTokensRaw     string `json:"b_tokens_raw"`
	DTokensRaw     string `json:"d_tokens_raw"`
	CFactorRaw     string `json:"c_factor_raw"`
	LFactorRaw     string `json:"l_factor_raw"`
	AssetDecimals  int32  `json:"asset_decimals"`
}

// walletRecord is one wallet's nested per-reserve inputs plus the SDK-expected
// full-precision outputs frozen at the pinned ledger.
type walletRecord struct {
	Address                  string          `json:"address"`
	Name                     string          `json:"name"`
	CrossAsset               bool            `json:"cross_asset"`
	Reserves                 []reserveRecord `json:"reserves"`
	ExpectedHealthFactor     string          `json:"expected_health_factor"`
	ExpectedBorrowUSD        string          `json:"expected_borrow_usd"`
	ExpectedBorrowLimitPct   string          `json:"expected_borrow_limit_pct"`
	ExpectedLiquidationPrice string          `json:"expected_liquidation_price"`
}

type groundTruth struct {
	Meta struct {
		PoolContract   string `json:"pool_contract"`
		OracleContract string `json:"oracle_contract"`
		LedgerSeq      int64  `json:"ledger_seq"`
	} `json:"meta"`
	Wallets []walletRecord `json:"wallets"`
}

func loadGroundTruth(t *testing.T) groundTruth {
	t.Helper()
	b, err := os.ReadFile("../../testdata/testnet_ground_truth.json")
	if err != nil {
		t.Fatalf("read ground truth: %v", err)
	}
	var gt groundTruth
	if err := json.Unmarshal(b, &gt); err != nil {
		t.Fatalf("decode ground truth: %v", err)
	}
	if len(gt.Wallets) == 0 {
		t.Fatal("ground truth has no wallets")
	}
	return gt
}

func newBlendAdapter(t *testing.T) *blend.Adapter {
	t.Helper()
	// The synthetic pool carries the fixture build (see cvtest), approved for
	// the V2 valuation; the testnet corpus is V2-only, so the V2 rate scalar is
	// the right normalization.
	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	return adapter
}

// buildSummary runs the wallet's nested reserves through the adapter exactly as
// the relay write path would (zero DB), and returns the resulting position
// summary. When doubleCollateralPrice is set, every reserve the wallet holds as
// collateral has its oracle price doubled first, so the caller can prove the
// health factor depends on the decoded price.
func buildSummary(t *testing.T, adapter *blend.Adapter, gt groundTruth, w walletRecord, doubleCollateralPrice bool) bindings.PositionSummary {
	t.Helper()

	reserves := make([]contracts.ReserveState, 0, len(w.Reserves))
	users := make([]contracts.UserReservePosition, 0, len(w.Reserves)*2)
	for i, r := range w.Reserves {
		hasCollateral := r.BTokensRaw != "" && r.BTokensRaw != "0"
		hasLiability := r.DTokensRaw != "" && r.DTokensRaw != "0"

		oraclePrice := r.OraclePriceRaw
		if doubleCollateralPrice && hasCollateral {
			oraclePrice = doubledIntString(r.OraclePriceRaw)
		}

		reserves = append(reserves, contracts.ReserveState{
			ReserveIndex:   int32(i),
			AssetID:        r.AssetID,
			AssetDecimals:  r.AssetDecimals,
			BRateRaw:       r.BRateRaw,
			DRateRaw:       r.DRateRaw,
			CFactorRaw:     r.CFactorRaw,
			LFactorRaw:     r.LFactorRaw,
			OraclePriceRaw: oraclePrice,
			OracleDecimals: r.OracleDecimals,
		})
		if hasCollateral {
			users = append(users, contracts.UserReservePosition{
				Address:        w.Address,
				PoolContractID: gt.Meta.PoolContract,
				AssetID:        r.AssetID,
				PositionType:   contracts.PositionTypeCollateral,
				BTokensRaw:     r.BTokensRaw,
			})
		}
		if hasLiability {
			users = append(users, contracts.UserReservePosition{
				Address:        w.Address,
				PoolContractID: gt.Meta.PoolContract,
				AssetID:        r.AssetID,
				PositionType:   contracts.PositionTypeLiability,
				DTokensRaw:     r.DTokensRaw,
			})
		}
	}

	out, err := adapter.Transform(bindings.TransformInput{
		LedgerSeq: gt.Meta.LedgerSeq,
		State: &bindings.LedgerState{
			Pools: []contracts.PoolState{{
				WasmHash:       cvtest.FixtureBuild,
				ContractID:     gt.Meta.PoolContract,
				OracleContract: gt.Meta.OracleContract,
				Reserves:       reserves,
			}},
			Users: users,
		},
	})
	if err != nil {
		t.Fatalf("%s: transform: %v", w.Name, err)
	}
	for i := range out.Summaries {
		if out.Summaries[i].Address == w.Address {
			return out.Summaries[i]
		}
	}
	t.Fatalf("%s: no position summary produced", w.Name)
	return bindings.PositionSummary{}
}

// TestParityHealthFactor is the sprint gate: for every frozen wallet, the
// health factor the relay math derives from the decoded oracle price must land
// within 0.001 of the Blend SDK, including the cross-asset wallet where the
// price does not algebraically cancel. The wallet's borrowed USD and borrow
// limit are checked the same way; the single-collateral wallet additionally
// pins its liquidation price.
func TestParityHealthFactor(t *testing.T) {
	t.Parallel()

	gt := loadGroundTruth(t)
	adapter := newBlendAdapter(t)

	sawCrossAsset := false
	for _, w := range gt.Wallets {
		w := w
		t.Run(w.Name, func(t *testing.T) {
			if w.CrossAsset {
				sawCrossAsset = true
			}
			summary := buildSummary(t, adapter, gt, w, false)

			assertWithinTolerance(t, w.ExpectedHealthFactor, summary.HealthFactor, "0.001", "health_factor")

			// usd_value: the wallet's borrowed USD is the price-derived valuation
			// present on every fixture wallet; it must be non-empty and within the
			// 0.001 band of the frozen SDK value.
			if summary.BorrowedUSD == "" {
				t.Fatal("usd_value (borrowed_usd) is empty")
			}
			assertWithinTolerance(t, w.ExpectedBorrowUSD, summary.BorrowedUSD, "0.001", "usd_value")

			if summary.BorrowLimitPct == "" {
				t.Fatal("borrow_limit_pct is empty")
			}
			assertWithinTolerance(t, w.ExpectedBorrowLimitPct, summary.BorrowLimitPct, "0.001", "borrow_limit_pct")

			// liquidation_price is defined only for a single-collateral position; the
			// frozen value is empty for every multi-collateral wallet, so match that.
			if w.ExpectedLiquidationPrice != "" {
				assertWithinTolerance(t, w.ExpectedLiquidationPrice, summary.LiquidationPrice, "0.001", "liquidation_price")
			} else if summary.LiquidationPrice != "" {
				t.Fatalf("expected empty liquidation_price for multi-collateral wallet, got %s", summary.LiquidationPrice)
			}
		})
	}
	if !sawCrossAsset {
		t.Fatal("ground truth carries no cross-asset wallet; the health-factor gate would be price-invariant")
	}
}

// TestParityPriceSensitivity proves the gate genuinely depends on the decoded
// oracle price. It takes the cross-asset, single-collateral wallet (collateral
// asset != debt asset), doubles its collateral oracle price, and asserts the
// recomputed health factor moves away from the expected value by far more than
// the 0.001 tolerance — so a wrong oracle decode could not slip through.
func TestParityPriceSensitivity(t *testing.T) {
	t.Parallel()

	gt := loadGroundTruth(t)
	adapter := newBlendAdapter(t)

	w, ok := crossAssetSingleCollateralWallet(gt)
	if !ok {
		t.Fatal("no cross-asset single-collateral wallet to perturb")
	}

	base := buildSummary(t, adapter, gt, w, false)
	perturbed := buildSummary(t, adapter, gt, w, true)

	expected, err := decimal.NewFromString(w.ExpectedHealthFactor)
	if err != nil {
		t.Fatalf("invalid expected health factor: %v", err)
	}
	if perturbed.HealthFactor == "" {
		t.Fatal("perturbed health factor is empty")
	}
	got, err := decimal.NewFromString(perturbed.HealthFactor)
	if err != nil {
		t.Fatalf("invalid perturbed health factor: %v", err)
	}

	tolerance := decimal.RequireFromString("0.001")
	moved := expected.Sub(got).Abs()
	if !moved.GreaterThan(tolerance) {
		t.Fatalf("%s: doubling the collateral oracle price did not move the health factor: base=%s perturbed=%s expected=%s moved=%s <= tol=%s",
			w.Name, base.HealthFactor, perturbed.HealthFactor, w.ExpectedHealthFactor, moved, tolerance)
	}
	t.Logf("%s price sensitivity: base health factor %s, doubled-collateral-price health factor %s, moved %s",
		w.Name, base.HealthFactor, perturbed.HealthFactor, moved)
}

// crossAssetSingleCollateralWallet returns the cross-asset wallet with exactly
// one collateral reserve, where doubling that one price scales effective
// collateral cleanly and the move in the health factor is unambiguous.
func crossAssetSingleCollateralWallet(gt groundTruth) (walletRecord, bool) {
	for _, w := range gt.Wallets {
		if !w.CrossAsset {
			continue
		}
		collateralReserves := 0
		for _, r := range w.Reserves {
			if r.BTokensRaw != "" && r.BTokensRaw != "0" {
				collateralReserves++
			}
		}
		if collateralReserves == 1 {
			return w, true
		}
	}
	return walletRecord{}, false
}

// doubledIntString returns the base-10 integer string scaled by two, widening
// through big.Int so a 128-bit oracle price can never overflow.
func doubledIntString(s string) string {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return s
	}
	doubledPrice := new(big.Int).Mul(n, big.NewInt(2))
	return doubledPrice.String()
}

// assertWithinTolerance mirrors the lidapters parity helper: it compares two
// decimal strings and fails when they differ by more than the tolerance.
func assertWithinTolerance(t *testing.T, expected, actual, tol, field string) {
	t.Helper()
	exp, err := decimal.NewFromString(expected)
	if err != nil {
		t.Fatalf("invalid expected decimal for %s: %v", field, err)
	}
	got, err := decimal.NewFromString(actual)
	if err != nil {
		t.Fatalf("invalid actual decimal for %s: %v", field, err)
	}
	tolerance, err := decimal.NewFromString(tol)
	if err != nil {
		t.Fatalf("invalid tolerance for %s: %v", field, err)
	}
	diff := exp.Sub(got).Abs()
	if diff.GreaterThan(tolerance) {
		t.Fatalf("%s mismatch: expected %s got %s diff %s > tol %s", field, exp, got, diff, tolerance)
	}
}

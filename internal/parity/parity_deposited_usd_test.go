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

// v2RateScalar is the V2 bToken/dToken rate scalar (10^12). The testnet corpus
// is V2-only, so every reserve converts its bToken share to underlying by
// flooring share*rate / 10^12 — the same normalization the adapter applies.
const v2RateScalar = 1_000_000_000_000

// depositedReserve mirrors the frozen per-reserve raw inputs this test needs to
// reconstruct a supplied position's USD value from first principles, without
// going through the adapter math.
type depositedReserve struct {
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

type depositedWallet struct {
	Address                        string             `json:"address"`
	Name                           string             `json:"name"`
	Reserves                       []depositedReserve `json:"reserves"`
	ExpectedEffectiveCollateralUSD string             `json:"expected_effective_collateral_usd"`
}

type depositedGroundTruth struct {
	Meta struct {
		PoolContract   string `json:"pool_contract"`
		OracleContract string `json:"oracle_contract"`
		LedgerSeq      int64  `json:"ledger_seq"`
	} `json:"meta"`
	Wallets []depositedWallet `json:"wallets"`
}

func loadDepositedGroundTruth(t *testing.T) depositedGroundTruth {
	t.Helper()
	b, err := os.ReadFile("../../testdata/testnet_ground_truth.json")
	if err != nil {
		t.Fatalf("read ground truth: %v", err)
	}
	var gt depositedGroundTruth
	if err := json.Unmarshal(b, &gt); err != nil {
		t.Fatalf("decode ground truth: %v", err)
	}
	if len(gt.Wallets) == 0 {
		t.Fatal("ground truth has no wallets")
	}
	return gt
}

// expectedDepositedUSD reconstructs a supplied reserve's USD value straight from
// the frozen raw inputs and the decoded oracle price, independent of the adapter:
//
//	underlying = floor(b_tokens * b_rate / 10^12) / 10^asset_decimals
//	usd        = underlying * (oracle_price_raw / 10^oracle_decimals)
//
// This is the literal "tokens -> underlying * oracle price" the gold usd_value
// must materialize for a deposited position.
func expectedDepositedUSD(t *testing.T, r depositedReserve) decimal.Decimal {
	t.Helper()
	bTokens, ok := new(big.Int).SetString(r.BTokensRaw, 10)
	if !ok {
		t.Fatalf("bad b_tokens_raw %q", r.BTokensRaw)
	}
	bRate, ok := new(big.Int).SetString(r.BRateRaw, 10)
	if !ok {
		t.Fatalf("bad b_rate_raw %q", r.BRateRaw)
	}
	// Quo truncates toward zero; with non-negative operands that is floor, the
	// same rounding the adapter's fixedMulFloor applies.
	underlyingRaw := new(big.Int).Quo(new(big.Int).Mul(bTokens, bRate), big.NewInt(v2RateScalar))
	underlying := decimal.NewFromBigInt(underlyingRaw, -r.AssetDecimals)

	priceRaw, ok := new(big.Int).SetString(r.OraclePriceRaw, 10)
	if !ok {
		t.Fatalf("bad oracle_price_raw %q", r.OraclePriceRaw)
	}
	price := decimal.NewFromBigInt(priceRaw, -r.OracleDecimals)
	return underlying.Mul(price)
}

// TestParityDepositedUsdValueMaterialized covers the deposited (supply) side of
// the goal — "gold materializes usd_value". The frozen expected_supply_usd is a
// different, wallet-level SDK metric (it runs 1.0x-3.8x the in-pool deposited
// value, a non-constant ratio), so it is not the per-position deposited value and
// is intentionally not asserted here. Instead the deposited usd_value is pinned
// two independent ways:
//
//  1. every collateral position the adapter materializes carries a usd_value that
//     equals the from-scratch tokens*price reconstruction above; and
//  2. those values, weighted by each reserve's collateral factor and summed,
//     reproduce the SDK's frozen expected_effective_collateral_usd — the very
//     effective collateral that drives the health factor the sibling gate checks.
//
// A materialization error (for example a usd_value several times too large) would
// blow both checks, so the deposited side can no longer pass silently.
func TestParityDepositedUsdValueMaterialized(t *testing.T) {
	t.Parallel()

	gt := loadDepositedGroundTruth(t)
	adapter := newBlendAdapter(t)

	checkedPositions := 0
	for _, w := range gt.Wallets {
		w := w
		t.Run(w.Name, func(t *testing.T) {
			positions := transformPositions(t, adapter, gt, w)

			effectiveCollateral := decimal.Zero
			for _, r := range w.Reserves {
				if r.BTokensRaw == "" || r.BTokensRaw == "0" {
					continue
				}
				expectedUSD := expectedDepositedUSD(t, r)

				pos, ok := findCollateralPosition(positions, w.Address, r.AssetID)
				if !ok {
					t.Fatalf("no collateral position materialized for asset %s", r.AssetID)
				}
				if pos.USDValue == "" {
					t.Fatalf("collateral usd_value for asset %s is empty; the deposited value did not materialize", r.AssetID)
				}
				actual, err := decimal.NewFromString(pos.USDValue)
				if err != nil {
					t.Fatalf("unparseable usd_value %q: %v", pos.USDValue, err)
				}
				// The adapter and this reconstruction floor the same product, so the
				// per-position value matches to well within a millionth.
				assertWithinRelativeTolerance(t, expectedUSD, actual, "0.000001", "deposited_usd_value:"+r.AssetID)
				checkedPositions++

				cFactorRaw, err := decimal.NewFromString(r.CFactorRaw)
				if err != nil {
					t.Fatalf("bad c_factor_raw %q", r.CFactorRaw)
				}
				cFactor := cFactorRaw.Div(decimal.New(1, 7)) // factor scalar 10^7
				effectiveCollateral = effectiveCollateral.Add(expectedUSD.Mul(cFactor))
			}

			// SDK cross-check: deposited usd_value * collateral factor, summed, is
			// the effective collateral the Blend SDK froze for this wallet.
			expectedEff, err := decimal.NewFromString(w.ExpectedEffectiveCollateralUSD)
			if err != nil {
				t.Fatalf("bad expected_effective_collateral_usd %q", w.ExpectedEffectiveCollateralUSD)
			}
			assertWithinRelativeTolerance(t, expectedEff, effectiveCollateral, "0.0001", "effective_collateral_usd")
		})
	}

	if checkedPositions == 0 {
		t.Fatal("no collateral positions were checked; the deposited usd_value gate verified nothing")
	}
}

// transformPositions runs a wallet's nested reserves through the adapter exactly
// as the relay write path would (zero DB) and returns the materialized positions.
func transformPositions(t *testing.T, adapter *blend.Adapter, gt depositedGroundTruth, w depositedWallet) []bindings.Position {
	t.Helper()

	reserves := make([]contracts.ReserveState, 0, len(w.Reserves))
	users := make([]contracts.UserReservePosition, 0, len(w.Reserves)*2)
	for i, r := range w.Reserves {
		reserves = append(reserves, contracts.ReserveState{
			ReserveIndex:   int32(i),
			AssetID:        r.AssetID,
			AssetDecimals:  r.AssetDecimals,
			BRateRaw:       r.BRateRaw,
			DRateRaw:       r.DRateRaw,
			CFactorRaw:     r.CFactorRaw,
			LFactorRaw:     r.LFactorRaw,
			OraclePriceRaw: r.OraclePriceRaw,
			OracleDecimals: r.OracleDecimals,
		})
		if r.BTokensRaw != "" && r.BTokensRaw != "0" {
			users = append(users, contracts.UserReservePosition{
				Address:        w.Address,
				PoolContractID: gt.Meta.PoolContract,
				AssetID:        r.AssetID,
				PositionType:   contracts.PositionTypeCollateral,
				BTokensRaw:     r.BTokensRaw,
			})
		}
		if r.DTokensRaw != "" && r.DTokensRaw != "0" {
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
	return out.Positions
}

func findCollateralPosition(positions []bindings.Position, address, assetID string) (bindings.Position, bool) {
	for _, p := range positions {
		if p.Address == address && p.AssetID == assetID && p.PositionType == contracts.PositionTypeCollateral {
			return p, true
		}
	}
	return bindings.Position{}, false
}

// assertWithinRelativeTolerance fails when two decimals differ by more than a
// relative fraction of the expected value — the right comparison for large USD
// sums, where an absolute band is dominated by accumulated rounding.
func assertWithinRelativeTolerance(t *testing.T, expected, actual decimal.Decimal, relTol, field string) {
	t.Helper()
	tol := decimal.RequireFromString(relTol)
	if expected.IsZero() {
		if !actual.IsZero() {
			t.Fatalf("%s: expected zero, got %s", field, actual)
		}
		return
	}
	rel := expected.Sub(actual).Abs().Div(expected.Abs())
	if rel.GreaterThan(tol) {
		t.Fatalf("%s: relative diff %s exceeds %s (expected %s, got %s)", field, rel, tol, expected, actual)
	}
}

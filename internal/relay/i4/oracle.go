package i4

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// oracleFixture is the frozen testnet ground-truth. Every divergence a live eval
// catches against ground truth becomes a frozen golden fixture — a living
// regression corpus. The grain is raw state ONLY: per-(pool,address,asset_id,
// position_type) bToken/dToken + underlying raw amounts and per-reserve
// b_rate/d_rate. Valuation metrics (the deferred read path) are intentionally
// absent, so the correctness leg diffs raw state, not derived portfolio headline
// numbers.
//
//go:embed testdata/oracle_testnet_v2.json
var oracleFixture []byte

// Oracle is the parsed frozen fixture.
type Oracle struct {
	Meta      OracleMeta       `json:"meta"`
	Reserves  []OracleReserve  `json:"reserves"`
	Positions []OraclePosition `json:"positions"`
}

// OracleMeta pins the ground truth's provenance: which pool, at which
// ledger, on which network.
type OracleMeta struct {
	PoolID            string `json:"pool_id"`
	PinnedLedger      int64  `json:"pinned_ledger"`
	NetworkPassphrase string `json:"network_passphrase"`
}

// OracleReserve carries a reserve's frozen b/d exchange rates at the
// pinned ledger, as decimal strings.
type OracleReserve struct {
	PoolContractID string `json:"pool_contract_id"`
	AssetID        string `json:"asset_id"`
	BRate          string `json:"b_rate"`
	DRate          string `json:"d_rate"`
}

// OraclePosition is one wallet's frozen position row: raw b/d token
// balances and their underlying conversion at the pinned ledger.
type OraclePosition struct {
	PoolContractID string `json:"pool_contract_id"`
	Address        string `json:"address"`
	AssetID        string `json:"asset_id"`
	PositionType   string `json:"position_type"`
	BTokensRaw     string `json:"b_tokens_raw"`
	DTokensRaw     string `json:"d_tokens_raw"`
	UnderlyingRaw  string `json:"underlying_raw"`
}

// LoadOracle parses the embedded frozen fixture.
func LoadOracle() (*Oracle, error) {
	var o Oracle
	if err := json.Unmarshal(oracleFixture, &o); err != nil {
		return nil, fmt.Errorf("parse frozen oracle: %w", err)
	}
	if o.Meta.PinnedLedger == 0 {
		return nil, fmt.Errorf("frozen oracle missing meta.pinned_ledger anchor")
	}
	return &o, nil
}

// defaultGroundTruthPath is the rich per-wallet reference the correctness leg
// asserts the folded gold against. It carries, per wallet, the nested per-reserve
// raw inputs (b/d tokens, b/d rates, factors, oracle price) plus the full-precision
// SDK-expected health factor, borrowed USD and borrow limit at the pinned ledger,
// including a cross-asset wallet where the collateral and debt assets differ.
const defaultGroundTruthPath = "../../../testdata/testnet_ground_truth.json"

// valuationTolerance is the absolute band the folded valuation/health metrics must
// land within. It matches the frozen ground truth's own health_factor_tolerance.
const valuationTolerance = "0.001"

// LoadGroundTruth parses the rich per-wallet ground truth the correctness leg
// asserts against (the synthetic bronze is assembled from the same file, so the
// folded gold and the expected values align by construction at the pinned ledger).
func LoadGroundTruth() (*groundTruthFile, error) {
	return loadGroundTruthFile(defaultGroundTruthPath)
}

// assertOracleMatchesGold is the correctness gate. It folds to two tiers, both
// asserted against the rich ground truth at the pinned ledger:
//
//   - Raw state (lower tier): for every wallet/reserve the ground truth references,
//     the position's raw share count must be present in blend_position_snapshots_current
//     (the dropped plain positions table is gone — current state is the view over
//     the snapshot history), and the reserve must be present in
//     blend_reserve_snapshots_current. The Blend collateral leg's share is the bToken and
//     the liability leg's share is the dToken, so per wallet/asset:
//     collateral -> share_amount = b_tokens_raw, liability -> share_amount = d_tokens_raw.
//   - Valuation/health (the hard gate): for every wallet, the materialized
//     health_factor, borrowed USD and borrow_limit_pct in
//     position_summary_snapshots_current must be within the tolerance band of the
//     full-precision expected values. At least one cross-asset wallet is asserted,
//     so a wrong oracle decode (which would move a cross-asset health factor)
//     cannot silently pass.
//
// Comparisons use the ::numeric SQL-equality idiom for the exact raw amounts (so
// decimal scale formatting never causes a false miss) and the tolerance band for
// the derived valuation metrics.
func assertOracleMatchesGold(ctx context.Context, ref *pgxpool.Pool, gt *groundTruthFile) error {
	ledger := gt.Meta.LedgerSeq
	tol := decimal.RequireFromString(valuationTolerance)
	var mismatches []string

	// Reserve presence: each asset the ground truth references must have a current
	// reserve row (the rate accumulators are stored normalized, so this is a presence
	// check; the rate values themselves feed the valuation tier below).
	reserveSeen := map[string]bool{}
	for _, w := range gt.Wallets {
		for _, r := range w.Reserves {
			if reserveSeen[r.AssetID] {
				continue
			}
			reserveSeen[r.AssetID] = true
			var count int
			if err := ref.QueryRow(ctx, `
				SELECT count(*)
				FROM blend_reserve_snapshots_current
				WHERE protocol = 'blend' AND asset_id = $1
			`, r.AssetID).Scan(&count); err != nil {
				return fmt.Errorf("query blend_reserve_snapshots_current for %s: %w", short(r.AssetID), err)
			}
			if count < 1 {
				mismatches = append(mismatches, fmt.Sprintf(
					"reserve %s: no current reserve row at ledger %d", short(r.AssetID), ledger))
			}
		}
	}

	sawCrossAsset := false
	for _, w := range gt.Wallets {
		// Raw-state tier: the position's raw share count must match exactly.
		for _, r := range w.Reserves {
			if isPositiveRaw(r.BTokensRaw) {
				mismatches = appendPositionShareMismatch(ctx, ref, mismatches, w, r, "collateral", r.BTokensRaw)
			}
			if isPositiveRaw(r.DTokensRaw) {
				mismatches = appendPositionShareMismatch(ctx, ref, mismatches, w, r, "liability", r.DTokensRaw)
			}
		}

		// Valuation tier: the materialized health/USD metrics within tolerance.
		var hf, borrowedUSD, borrowLimit string
		err := ref.QueryRow(ctx, `
			SELECT COALESCE(health_factor::text, ''),
			       COALESCE(borrowed_usd::text, ''),
			       COALESCE(borrow_limit_pct::text, '')
			FROM position_summary_snapshots_current
			WHERE protocol = 'blend' AND address = $1
		`, w.Address).Scan(&hf, &borrowedUSD, &borrowLimit)
		if errors.Is(err, pgx.ErrNoRows) {
			mismatches = append(mismatches, fmt.Sprintf(
				"%s (%s): no current position summary row at ledger %d", w.Name, short(w.Address), ledger))
			continue
		}
		if err != nil {
			return fmt.Errorf("query position_summary_snapshots_current for %s: %w", short(w.Address), err)
		}

		if e := assertWithinTolerance(w.Name+" health_factor", w.ExpectedHealthFactor, hf, tol); e != nil {
			mismatches = append(mismatches, e.Error())
		}
		if w.ExpectedBorrowUSD != "" {
			if e := assertWithinTolerance(w.Name+" borrowed_usd", w.ExpectedBorrowUSD, borrowedUSD, tol); e != nil {
				mismatches = append(mismatches, e.Error())
			}
		}
		if w.ExpectedBorrowLimit != "" {
			if e := assertWithinTolerance(w.Name+" borrow_limit_pct", w.ExpectedBorrowLimit, borrowLimit, tol); e != nil {
				mismatches = append(mismatches, e.Error())
			}
		}
		if w.CrossAsset {
			sawCrossAsset = true
		}
	}

	if !sawCrossAsset {
		return fmt.Errorf("no cross-asset wallet in the ground truth: the price-sensitive health-factor assertion would be vacuous")
	}

	if len(mismatches) > 0 {
		sort.Strings(mismatches)
		return fmt.Errorf("reference gold diverged from the ground truth on %d checks:\n  %s",
			len(mismatches), strings.Join(mismatches, "\n  "))
	}
	return nil
}

// appendPositionShareMismatch asserts the wallet's raw share count for one reserve
// leg is present in blend_position_snapshots_current (the current view over the snapshot
// history — the plain positions table was dropped) and records a mismatch otherwise.
func appendPositionShareMismatch(ctx context.Context, ref *pgxpool.Pool, mismatches []string, w groundTruthWallet, r groundTruthReserve, positionType, shareWant string) []string {
	var count int
	err := ref.QueryRow(ctx, `
		SELECT count(*)
		FROM blend_position_snapshots_current
		WHERE protocol = 'blend'
		  AND address = $1
		  AND asset_id = $2
		  AND position_type::text = $3
		  AND share_amount = $4::numeric
	`, w.Address, r.AssetID, positionType, shareWant).Scan(&count)
	if err != nil {
		return append(mismatches, fmt.Sprintf(
			"%s %s/%s: query blend_position_snapshots_current failed: %v", w.Name, short(r.AssetID), positionType, err))
	}
	if count != 1 {
		return append(mismatches, fmt.Sprintf(
			"%s %s/%s: expected share_amount=%s (no matching current position row)",
			w.Name, short(r.AssetID), positionType, shareWant))
	}
	return mismatches
}

// assertWithinTolerance fails when the folded value is empty or diverges from the
// expected full-precision value by more than the band. Both sides are parsed as
// arbitrary-precision decimals, so decimal scale never causes a false miss.
func assertWithinTolerance(label, expected, actual string, tol decimal.Decimal) error {
	if strings.TrimSpace(actual) == "" {
		return fmt.Errorf("%s: gold produced no value (expected %s)", label, expected)
	}
	exp, err := decimal.NewFromString(expected)
	if err != nil {
		return fmt.Errorf("%s: invalid expected value %q: %w", label, expected, err)
	}
	got, err := decimal.NewFromString(actual)
	if err != nil {
		return fmt.Errorf("%s: invalid gold value %q: %w", label, actual, err)
	}
	if exp.Sub(got).Abs().GreaterThan(tol) {
		return fmt.Errorf("%s: gold %s diverged from expected %s by more than %s", label, actual, expected, tol)
	}
	return nil
}

func short(id string) string {
	if len(id) <= 10 {
		return id
	}
	return id[:6] + ".." + id[len(id)-4:]
}

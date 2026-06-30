package i4

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// oracleFixture is the frozen testnet ground-truth (plan IV). D-10: every
// divergence a live eval catches against ground truth becomes a frozen golden
// fixture — a living regression corpus. The grain is raw state ONLY: per-(pool,
// address,asset_id,position_type) bToken/dToken + underlying raw amounts and
// per-reserve b_rate/d_rate. Valuation metrics (the deferred T2-8 read path) are
// intentionally absent, so I4's correctness leg diffs raw state, not derived
// portfolio headline numbers.
//
//go:embed testdata/oracle_testnet_v2.json
var oracleFixture []byte

// Oracle is the parsed frozen fixture.
type Oracle struct {
	Meta      OracleMeta       `json:"meta"`
	Reserves  []OracleReserve  `json:"reserves"`
	Positions []OraclePosition `json:"positions"`
}

type OracleMeta struct {
	PoolID            string `json:"pool_id"`
	PinnedLedger      int64  `json:"pinned_ledger"`
	NetworkPassphrase string `json:"network_passphrase"`
}

type OracleReserve struct {
	PoolContractID string `json:"pool_contract_id"`
	AssetID        string `json:"asset_id"`
	BRate          string `json:"b_rate"`
	DRate          string `json:"d_rate"`
}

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

// assertOracleMatchesGold is the D-10 correctness gate.
//
// D-10: a divergence the oracle catches against ground truth becomes a frozen
// fixture — this is the living regression corpus. The grain is raw state, NOT
// derived valuation parity (that lives in the deferred T2-8 read path): the
// reference gold built by the folded pipeline must equal the frozen oracle at the
// pinned ledger on per-reserve b_rate/d_rate and per-position raw share/asset
// amounts.
// It compares numerically (::numeric equality in SQL) so decimal scale formatting
// never causes a false miss, and stays raw-state only (no derived valuation — that
// is the deferred T2-8 leg).
//
// Token-grain mapping (gold positions vs the frozen oracle): the Blend collateral
// leg's share is the bToken and its asset is the underlying; the liability leg's
// share is the dToken and its asset is the underlying. So per row:
//
//	collateral -> share_amount = b_tokens_raw, asset_amount = underlying_raw
//	liability  -> share_amount = d_tokens_raw, asset_amount = underlying_raw
func assertOracleMatchesGold(ctx context.Context, ref *pgxpool.Pool, oracle *Oracle) error {
	ledger := oracle.Meta.PinnedLedger
	var mismatches []string

	for _, r := range oracle.Reserves {
		var matches int
		err := ref.QueryRow(ctx, `
			SELECT count(*)
			FROM reserve_snapshots
			WHERE protocol = 'blend'
			  AND contract = $1
			  AND asset_id = $2
			  AND ledger = $3
			  AND b_rate = $4::numeric
			  AND d_rate = $5::numeric
		`, r.PoolContractID, r.AssetID, ledger, r.BRate, r.DRate).Scan(&matches)
		if err != nil {
			return fmt.Errorf("query reserve_snapshots for %s/%s: %w", r.PoolContractID, r.AssetID, err)
		}
		if matches != 1 {
			mismatches = append(mismatches, fmt.Sprintf(
				"reserve %s/%s @%d: expected b_rate=%s d_rate=%s (no matching reserve_snapshots row)",
				short(r.PoolContractID), short(r.AssetID), ledger, r.BRate, r.DRate))
		}
	}

	for _, p := range oracle.Positions {
		shareWant := p.BTokensRaw
		if strings.EqualFold(p.PositionType, "liability") {
			shareWant = p.DTokensRaw
		}
		var matches int
		err := ref.QueryRow(ctx, `
			SELECT count(*)
			FROM positions
			WHERE protocol = 'blend'
			  AND contract = $1
			  AND address = $2
			  AND asset_id = $3
			  AND position_type = $4
			  AND share_amount = $5::numeric
			  AND asset_amount = $6::numeric
		`, p.PoolContractID, p.Address, p.AssetID, strings.ToLower(p.PositionType), shareWant, p.UnderlyingRaw).Scan(&matches)
		if err != nil {
			return fmt.Errorf("query positions for %s/%s/%s: %w", p.Address, p.AssetID, p.PositionType, err)
		}
		if matches != 1 {
			mismatches = append(mismatches, fmt.Sprintf(
				"position %s/%s/%s/%s: expected share=%s asset=%s (no matching positions row)",
				short(p.PoolContractID), short(p.Address), short(p.AssetID), p.PositionType, shareWant, p.UnderlyingRaw))
		}
	}

	if len(mismatches) > 0 {
		sort.Strings(mismatches)
		return fmt.Errorf("reference gold diverged from frozen oracle on %d entries:\n  %s",
			len(mismatches), strings.Join(mismatches, "\n  "))
	}
	return nil
}

func short(id string) string {
	if len(id) <= 10 {
		return id
	}
	return id[:6] + ".." + id[len(id)-4:]
}

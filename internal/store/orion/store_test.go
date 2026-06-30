package orion

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newTestPool opens a pool against RELAY_TEST_DATABASE_URL (a throwaway
// timescaledb pg17), applies every migration, and truncates the gold tables so
// each DB-backed test starts clean. Skips when the env var is unset so the
// default `go test ./...` (no DB) still exits 0; the I4 harness / local verify
// set the var to run them for real.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed store test")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open test pool: %v", err)
	}
	t.Cleanup(pool.Close)
	applyTestMigrations(t, pool)
	truncateGold(t, pool)
	return pool
}

func applyTestMigrations(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", path, err)
		}
		if _, err := pool.Exec(context.Background(), string(b)); err != nil {
			t.Fatalf("apply migration %s: %v", path, err)
		}
	}
}

func truncateGold(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		TRUNCATE reserve_snapshots, reserves, position_snapshots, positions,
			position_summary_snapshots, position_summaries, activities,
			adapter_health, protocols, contracts, assets, cursors`)
	if err != nil {
		t.Fatalf("truncate gold: %v", err)
	}
}

// TestPersistLedgerAppendsReserveSnapshot proves PersistLedger appends a
// reserve_snapshots row (keyed protocol/contract/asset_id/ledger, carrying
// b_rate/d_rate) from the same []Reserve it upserts into current-state reserves.
func TestPersistLedgerAppendsReserveSnapshot(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(62986500)
	closeTime := time.Unix(1_700_000_000, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &contractsv1.TransformOutput{
			Reserves: []contractsv1.Reserve{{
				Protocol:      "blend",
				ContractID:    "CPOOL",
				AssetID:       "CASSET",
				TotalSupplied: "1000",
				TotalBorrowed: "250",
				LedgerSeq:     ledger,
				Metadata:      map[string]string{"b_rate": "1.05", "d_rate": "1.10"},
			}},
		},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var count int
	var bRate, dRate string
	err := pool.QueryRow(ctx, `
		SELECT count(*), COALESCE(max(b_rate)::text, ''), COALESCE(max(d_rate)::text, '')
		FROM reserve_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND ledger = $1
	`, ledger).Scan(&count, &bRate, &dRate)
	if err != nil {
		t.Fatalf("query reserve_snapshots: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 reserve_snapshot row, got %d", count)
	}
	if bRate == "" || dRate == "" {
		t.Fatalf("expected b_rate/d_rate persisted, got b_rate=%q d_rate=%q", bRate, dRate)
	}
}

// TestPersistLedgerSummarySnapshotChangeOnly proves the position_summary_snapshots
// writer is change-only: an account gets a per-ledger row only when its economic
// state changes. An unchanged summary at a later ledger writes NO new row; a
// changed summary does, and the latest row carries the new value. observed_at
// (which moves every ledger) is excluded from the change decision, so a pure
// close-time change does not create a redundant row.
func TestPersistLedgerSummarySnapshotChangeOnly(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	summaryAt := func(ledger int64, healthFactor string) AdapterLedgerWrite {
		return AdapterLedgerWrite{
			AdapterID: "blend",
			Protocol:  "blend",
			Output: &contractsv1.TransformOutput{
				Summaries: []contractsv1.PositionSummary{{
					Address:                "GUSER",
					Protocol:               "blend",
					HealthFactor:           healthFactor,
					NetAPY:                 "0.05",
					BorrowLimitPct:         "0.40",
					DepositedUSD:           "1000",
					BorrowedUSD:            "250",
					EffectiveCollateralUSD: "800",
					EffectiveLiabilityUSD:  "250",
					NetAPYWeightUSD:        "1000",
					LiquidationPrice:       "0.5",
					LedgerSeq:              ledger,
				}},
			},
		}
	}

	rowCount := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM position_summary_snapshots WHERE address='GUSER' AND protocol='blend'`).Scan(&n); err != nil {
			t.Fatalf("count summary snapshots: %v", err)
		}
		return n
	}

	const l1, l2, l3 = int64(62986700), int64(62986800), int64(62986900)
	t1 := time.Unix(1_700_001_000, 0).UTC()
	t2 := time.Unix(1_700_002_000, 0).UTC()
	t3 := time.Unix(1_700_003_000, 0).UTC()

	// First ledger: the account is born, so its first state is emitted.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l1, t1, []AdapterLedgerWrite{summaryAt(l1, "1.5")}, nil); err != nil {
		t.Fatalf("persist l1: %v", err)
	}
	if got := rowCount(); got != 1 {
		t.Fatalf("after first ledger expected 1 summary snapshot, got %d", got)
	}

	// Later ledger, identical economic state (only close time moved): no new row.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l2, t2, []AdapterLedgerWrite{summaryAt(l2, "1.5")}, nil); err != nil {
		t.Fatalf("persist l2: %v", err)
	}
	if got := rowCount(); got != 1 {
		t.Fatalf("unchanged summary at a later ledger must not write a new row, got %d rows", got)
	}

	// Later ledger, changed health factor: a new row is emitted at that ledger.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l3, t3, []AdapterLedgerWrite{summaryAt(l3, "2.0")}, nil); err != nil {
		t.Fatalf("persist l3: %v", err)
	}
	if got := rowCount(); got != 2 {
		t.Fatalf("changed summary must write a new row, expected 2 rows, got %d", got)
	}

	var latestLedger int64
	var latestHF string
	if err := pool.QueryRow(ctx, `
		SELECT ledger, health_factor::text FROM position_summary_snapshots
		WHERE address='GUSER' AND protocol='blend'
		ORDER BY ledger DESC LIMIT 1
	`).Scan(&latestLedger, &latestHF); err != nil {
		t.Fatalf("query latest summary snapshot: %v", err)
	}
	if latestLedger != l3 {
		t.Fatalf("expected latest snapshot at ledger %d, got %d", l3, latestLedger)
	}
	if latestHF != "2.00000000" {
		t.Fatalf("expected latest health_factor 2.0, got %q", latestHF)
	}
}

// TestSweepOrphansReprojectVsConstructive proves that under reproject-with-sweep,
// PersistLedger removes per-ledger snapshot rows whose identity the ledger did not
// produce across ALL three snapshot tables (position_snapshots, reserve_snapshots
// and position_summary_snapshots — the table-driven sweep); under the constructive
// default, the same orphans survive.
func TestSweepOrphansReprojectVsConstructive(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	const ledger = int64(62986600)
	closeTime := time.Unix(1_700_000_500, 0).UTC()

	seedOrphans := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO reserve_snapshots (observed_at, protocol, contract, asset_id, ledger)
			VALUES ($1, 'blend', 'CORPHAN', 'CASSET', $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed reserve orphan: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO position_snapshots (time, address, protocol, contract, asset_id, position_type, ledger)
			VALUES ($1, 'GORPHAN', 'blend', 'CORPHAN', 'CASSET', 'supply', $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed position orphan: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO position_summary_snapshots (
				observed_at, address, protocol, deposited_usd, borrowed_usd,
				effective_collateral_usd, effective_liability_usd, net_apy, net_apy_weight_usd, ledger
			) VALUES ($1, 'GORPHAN', 'blend', 0, 0, 0, 0, 0, 0, $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed summary orphan: %v", err)
		}
	}

	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &contractsv1.TransformOutput{
			Reserves: []contractsv1.Reserve{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				TotalSupplied: "1000", TotalBorrowed: "250", LedgerSeq: ledger,
			}},
			Positions: []contractsv1.Position{{
				Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				PositionType: "supply", ShareAmount: "10", AssetAmount: "10", LedgerSeq: ledger,
			}},
			Summaries: []contractsv1.PositionSummary{{
				Address: "GUSER", Protocol: "blend", HealthFactor: "1.5", NetAPY: "0.05",
				BorrowLimitPct: "0.40", DepositedUSD: "1000", BorrowedUSD: "250",
				EffectiveCollateralUSD: "800", EffectiveLiabilityUSD: "250",
				NetAPYWeightUSD: "1000", LedgerSeq: ledger,
			}},
		},
	}

	orphanCounts := func() (reserve, position, summary int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM reserve_snapshots WHERE contract='CORPHAN' AND ledger=$1`, ledger).Scan(&reserve); err != nil {
			t.Fatalf("count reserve orphan: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM position_snapshots WHERE contract='CORPHAN' AND ledger=$1`, ledger).Scan(&position); err != nil {
			t.Fatalf("count position orphan: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM position_summary_snapshots WHERE address='GORPHAN' AND ledger=$1`, ledger).Scan(&summary); err != nil {
			t.Fatalf("count summary orphan: %v", err)
		}
		return reserve, position, summary
	}
	producedPresent := func() bool {
		t.Helper()
		var reserve, position, summary int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM reserve_snapshots WHERE contract='CPOOL' AND ledger=$1`, ledger).Scan(&reserve); err != nil {
			t.Fatalf("count produced reserve: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM position_snapshots WHERE contract='CPOOL' AND ledger=$1`, ledger).Scan(&position); err != nil {
			t.Fatalf("count produced position: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM position_summary_snapshots WHERE address='GUSER' AND ledger=$1`, ledger).Scan(&summary); err != nil {
			t.Fatalf("count produced summary: %v", err)
		}
		return reserve == 1 && position == 1 && summary == 1
	}

	// reproject-with-sweep: the orphan at this ledger is swept, produced rows kept.
	truncateGold(t, pool)
	seedOrphans()
	reproject, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteReprojectWithSweep})
	if err != nil {
		t.Fatalf("new reproject writer: %v", err)
	}
	if err := reproject.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil); err != nil {
		t.Fatalf("reproject persist: %v", err)
	}
	if rc, pc, sc := orphanCounts(); rc != 0 || pc != 0 || sc != 0 {
		t.Fatalf("reproject-with-sweep left orphans: reserve=%d position=%d summary=%d", rc, pc, sc)
	}
	if !producedPresent() {
		t.Fatal("reproject-with-sweep deleted the produced rows it should keep")
	}

	// constructive (default): the same orphans survive.
	truncateGold(t, pool)
	seedOrphans()
	constructive, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new constructive writer: %v", err)
	}
	if err := constructive.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil); err != nil {
		t.Fatalf("constructive persist: %v", err)
	}
	if rc, pc, sc := orphanCounts(); rc != 1 || pc != 1 || sc != 1 {
		t.Fatalf("constructive mode swept orphans it should keep: reserve=%d position=%d summary=%d", rc, pc, sc)
	}
}

func TestSummaryMetadataMapParsesPoolBreakdownAndBooleans(t *testing.T) {
	t.Parallel()

	mapped := summaryMetadataMap(map[string]string{
		"risk_semantics":  "blend_pool_isolated",
		"net_apy_partial": "true",
		"pool_breakdown":  `{"CPOOL":{"health_factor":"0","apr_partial":true}}`,
	}, nil)

	if v, ok := mapped["net_apy_partial"].(bool); !ok || !v {
		t.Fatalf("expected net_apy_partial to be boolean true")
	}
	pb, ok := mapped["pool_breakdown"].(map[string]any)
	if !ok {
		t.Fatalf("expected parsed pool_breakdown object")
	}
	if _, ok := pb["CPOOL"]; !ok {
		t.Fatalf("expected CPOOL in pool_breakdown")
	}
}

func TestSummaryMetadataMapPrefersStructuredMetadata(t *testing.T) {
	t.Parallel()

	mapped := summaryMetadataMap(map[string]string{
		"pool_breakdown": `{"CPOOL":{"health_factor":"0"}}`,
	}, map[string]any{
		"pool_breakdown": map[string]any{
			"CPOOL": map[string]any{
				"liquidation_price_scenarios": map[string]string{"CASSET": "1.25"},
			},
		},
	})

	pb, ok := mapped["pool_breakdown"].(map[string]any)
	if !ok {
		t.Fatalf("expected structured pool_breakdown object")
	}
	pool, ok := pb["CPOOL"].(map[string]any)
	if !ok {
		t.Fatalf("expected CPOOL object")
	}
	if _, ok := pool["liquidation_price_scenarios"]; !ok {
		t.Fatalf("expected structured liquidation scenarios")
	}
}

func TestAdapterHealthForWriteDegradesWhenStateProducesNoNormalizedOutput(t *testing.T) {
	t.Parallel()

	status, errText := adapterHealthForWrite(AdapterLedgerWrite{
		Output:         &contractsv1.TransformOutput{},
		StatePoolCount: 4,
		StateUserCount: 24,
	})

	if status != "degraded" {
		t.Fatalf("expected degraded, got %s", status)
	}
	if errText == "" {
		t.Fatal("expected degradation reason")
	}
}

func TestAdapterHealthForWriteHealthyWithNormalizedOutput(t *testing.T) {
	t.Parallel()

	status, errText := adapterHealthForWrite(AdapterLedgerWrite{
		Output: &contractsv1.TransformOutput{
			Reserves: []contractsv1.Reserve{{AssetID: "CASSET"}},
		},
		StatePoolCount: 1,
	})

	if status != "healthy" || errText != "" {
		t.Fatalf("expected healthy without reason, got %s %q", status, errText)
	}
}

func TestReserveAssetDecimalsRejectsBlendZeroSentinel(t *testing.T) {
	t.Parallel()

	if _, ok := reserveAssetDecimals("blend", "0"); ok {
		t.Fatal("expected zero decimals to be treated as unavailable for blend")
	}

	decimals, ok := reserveAssetDecimals("blend", "7")
	if !ok || decimals != 7 {
		t.Fatalf("expected decimals=7, ok=true, got %d %t", decimals, ok)
	}
}

func TestReserveOraclePriceTreatsBlendZeroAsUnavailable(t *testing.T) {
	t.Parallel()

	meta := map[string]any{"oracle_price_usd": "0"}
	if price := reserveOraclePrice("blend", meta, "0"); price != "" {
		t.Fatalf("expected empty price, got %q", price)
	}
	if v, ok := meta["oracle_price_unavailable"].(bool); !ok || !v {
		t.Fatalf("expected oracle_price_unavailable=true, got %#v", meta["oracle_price_unavailable"])
	}
	if meta["oracle_price_usd"] != nil {
		t.Fatalf("expected oracle_price_usd=null, got %#v", meta["oracle_price_usd"])
	}
}

func TestSanitizeBlendPositionMetadataNullsZeroSentinels(t *testing.T) {
	t.Parallel()

	meta := map[string]any{
		"oracle_price_usd": "0",
		"oracle_price":     "0.0000",
		"c_factor":         "0",
		"l_factor":         "0",
	}
	sanitizeBlendPositionMetadata("blend", meta)

	for _, key := range []string{"oracle_price_usd", "oracle_price", "c_factor", "l_factor"} {
		if meta[key] != nil {
			t.Fatalf("expected %s to be null, got %#v", key, meta[key])
		}
	}
}

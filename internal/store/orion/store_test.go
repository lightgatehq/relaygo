package orion

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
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
		TRUNCATE blend_reserve_snapshots, blend_reserve_emission_snapshots, blend_user_emission_snapshots, blend_position_snapshots,
			blend_auction_snapshots, blend_queued_reserve_snapshots,
			position_summary_snapshots, blend_activities, blend_backstop_snapshots,
			adapter_quarantine_events, adapter_health, protocols, contracts, assets,
			cursors, discovered_contracts, relay_fold_checkpoints, blend_position_entries`)
	if err != nil {
		t.Fatalf("truncate gold: %v", err)
	}
}

// TestPersistLedgerAppendsReserveSnapshot proves PersistLedger appends a
// blend_reserve_snapshots row (keyed protocol/contract/asset_id/ledger, carrying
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
		Output: &bindings.TransformOutput{
			Reserves: []bindings.Reserve{{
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

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var count int
	var bRate, dRate string
	err := pool.QueryRow(ctx, `
		SELECT count(*), COALESCE(max(b_rate)::text, ''), COALESCE(max(d_rate)::text, '')
		FROM blend_reserve_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND ledger = $1
	`, ledger).Scan(&count, &bRate, &dRate)
	if err != nil {
		t.Fatalf("query blend_reserve_snapshots: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 reserve_snapshot row, got %d", count)
	}
	if bRate == "" || dRate == "" {
		t.Fatalf("expected b_rate/d_rate persisted, got b_rate=%q d_rate=%q", bRate, dRate)
	}
}

// TestPersistLedgerAppendsReserveEmissionSnapshot is the relay#26 fold gate at
// the store layer: PersistLedger appends one blend_reserve_emission_snapshots
// row per (protocol, contract, asset_id, side) from []ReserveEmission, and a
// side the adapter never produced (no on-chain EmisConfig) gets no row at all
// — never a fabricated eps=0. emission_apy stays NULL (the adapter emits "").
func TestPersistLedgerAppendsReserveEmissionSnapshot(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(62986500)
	closeTime := time.Unix(1_700_000_000, 0).UTC()
	expiration := time.Unix(1_800_000_000, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			ReserveEmissions: []bindings.ReserveEmission{{
				Protocol:   "blend",
				ContractID: "CPOOL",
				AssetID:    "CASSET",
				Side:       "supply",
				EPSRaw:     "1000000",
				Expiration: expiration,
				APY:        "",
				LedgerSeq:  ledger,
			}},
		},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var count int
	var eps string
	var emissionAPY *string
	var gotExpiration time.Time
	err := pool.QueryRow(ctx, `
		SELECT count(*), max(eps)::text, max(expiration)
		FROM blend_reserve_emission_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND side = 'supply' AND ledger = $1
		GROUP BY eps, expiration
	`, ledger).Scan(&count, &eps, &gotExpiration)
	if err != nil {
		t.Fatalf("query blend_reserve_emission_snapshots: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 supply-side row, got %d", count)
	}
	if eps != "1000000" {
		t.Fatalf("expected eps=1000000, got %q", eps)
	}
	if !gotExpiration.Equal(expiration) {
		t.Fatalf("expected expiration=%v, got %v", expiration, gotExpiration)
	}

	var borrowCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_reserve_emission_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND side = 'borrow' AND ledger = $1
	`, ledger).Scan(&borrowCount); err != nil {
		t.Fatalf("query borrow side: %v", err)
	}
	if borrowCount != 0 {
		t.Fatalf("expected 0 borrow-side rows (adapter produced none), got %d", borrowCount)
	}

	if err := pool.QueryRow(ctx, `
		SELECT emission_apy FROM blend_reserve_emission_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND side = 'supply' AND ledger = $1
	`, ledger).Scan(&emissionAPY); err != nil {
		t.Fatalf("query emission_apy: %v", err)
	}
	if emissionAPY != nil {
		t.Fatalf("expected emission_apy NULL (no price feed), got %v", *emissionAPY)
	}
}

// TestPersistLedgerReserveSnapshotCarriesEnabledAndReactivity is the relay#27
// gold-surfacing regression: the reserve's per-reserve enabled flag and
// reactivity constant (carried on Reserve.Metadata by the adapter since
// lidapters v0.5.3) must land in blend_reserve_snapshots.reserve_config, the
// column the API actually reads — not just the adapter's own config-record path.
func TestPersistLedgerReserveSnapshotCarriesEnabledAndReactivity(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(62986600)
	closeTime := time.Unix(1_700_000_100, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			Reserves: []bindings.Reserve{{
				Protocol:      "blend",
				ContractID:    "CPOOL",
				AssetID:       "CASSET",
				TotalSupplied: "1000",
				TotalBorrowed: "250",
				LedgerSeq:     ledger,
				Metadata:      map[string]string{"b_rate": "1.05", "d_rate": "1.10", "enabled": "true", "reactivity": "0.002"},
			}},
		},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var reserveConfig []byte
	err := pool.QueryRow(ctx, `
		SELECT reserve_config FROM blend_reserve_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND asset_id = 'CASSET' AND ledger = $1
	`, ledger).Scan(&reserveConfig)
	if err != nil {
		t.Fatalf("query blend_reserve_snapshots: %v", err)
	}
	var decoded map[string]string
	if err := json.Unmarshal(reserveConfig, &decoded); err != nil {
		t.Fatalf("unmarshal reserve_config: %v", err)
	}
	if decoded["enabled"] != "true" {
		t.Fatalf("expected reserve_config.enabled=true, got %q (full: %s)", decoded["enabled"], reserveConfig)
	}
	if decoded["reactivity"] != "0.002" {
		t.Fatalf("expected reserve_config.reactivity=0.002, got %q (full: %s)", decoded["reactivity"], reserveConfig)
	}
}

// TestPersistLedgerAppendsBackstopSnapshot proves PersistLedger appends a
// blend_backstop_snapshots row (keyed protocol/contract/ledger, contract being
// the pool) from the same []Backstop the fold produces — the pool-level
// aggregate backstop total, distinct from a user's own backstop deposit on
// blend_position_snapshots.
func TestPersistLedgerAppendsBackstopSnapshot(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(62986700)
	closeTime := time.Unix(1_700_000_200, 0).UTC()
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			Backstops: []bindings.Backstop{{
				Protocol:         "blend",
				ContractID:       "CPOOL",
				BackstopContract: "CBACKSTOP",
				SharesRaw:        "8000",
				LPTokensRaw:      "10000",
				Q4WSharesRaw:     "800",
				Q4WPct:           "0.1",
				LedgerSeq:        ledger,
			}},
		},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger: %v", err)
	}

	var count int
	var backstopContract, shares, lpTokens, q4wShares, q4wPct string
	err := pool.QueryRow(ctx, `
		SELECT count(*), max(backstop_contract), COALESCE(max(shares)::text, ''),
		       COALESCE(max(lp_tokens)::text, ''), COALESCE(max(q4w_shares)::text, ''),
		       COALESCE(max(q4w_pct)::text, '')
		FROM blend_backstop_snapshots
		WHERE protocol = 'blend' AND contract = 'CPOOL' AND ledger = $1
	`, ledger).Scan(&count, &backstopContract, &shares, &lpTokens, &q4wShares, &q4wPct)
	if err != nil {
		t.Fatalf("query blend_backstop_snapshots: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 backstop_snapshot row, got %d", count)
	}
	if backstopContract != "CBACKSTOP" {
		t.Fatalf("expected backstop_contract CBACKSTOP, got %q", backstopContract)
	}
	if shares != "8000" || lpTokens != "10000" || q4wShares != "800" {
		t.Fatalf("unexpected totals: shares=%q lp_tokens=%q q4w_shares=%q", shares, lpTokens, q4wShares)
	}
	if q4wPct != "0.1000000000" {
		t.Fatalf("expected q4w_pct 0.1000000000, got %q", q4wPct)
	}

	var currentCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM blend_backstop_snapshots_current WHERE protocol = 'blend' AND contract = 'CPOOL'
	`).Scan(&currentCount); err != nil {
		t.Fatalf("query blend_backstop_snapshots_current: %v", err)
	}
	if currentCount != 1 {
		t.Fatalf("expected exactly 1 current-view row, got %d", currentCount)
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
			Output: &bindings.TransformOutput{
				Summaries: []bindings.PositionSummary{{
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
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l1, t1, []AdapterLedgerWrite{summaryAt(l1, "1.5")}, nil, nil); err != nil {
		t.Fatalf("persist l1: %v", err)
	}
	if got := rowCount(); got != 1 {
		t.Fatalf("after first ledger expected 1 summary snapshot, got %d", got)
	}

	// Later ledger, identical economic state (only close time moved): no new row.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l2, t2, []AdapterLedgerWrite{summaryAt(l2, "1.5")}, nil, nil); err != nil {
		t.Fatalf("persist l2: %v", err)
	}
	if got := rowCount(); got != 1 {
		t.Fatalf("unchanged summary at a later ledger must not write a new row, got %d rows", got)
	}

	// Later ledger, changed health factor: a new row is emitted at that ledger.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l3, t3, []AdapterLedgerWrite{summaryAt(l3, "2.0")}, nil, nil); err != nil {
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
	// Plain NUMERIC (migration 011) stores the value at exactly the scale the
	// fold emitted — no typmod padding to 8 dp, no clamping.
	if latestHF != "2.0" {
		t.Fatalf("expected latest health_factor 2.0, got %q", latestHF)
	}
}

// TestSweepOrphansReprojectVsConstructive proves that under reproject-with-sweep,
// PersistLedger removes per-ledger snapshot rows whose identity the ledger did not
// produce across ALL three snapshot tables (blend_position_snapshots, blend_reserve_snapshots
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
			INSERT INTO blend_reserve_snapshots (observed_at, protocol, contract, asset_id, ledger)
			VALUES ($1, 'blend', 'CORPHAN', 'CASSET', $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed reserve orphan: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO blend_position_snapshots (time, address, protocol, contract, asset_id, position_type, ledger)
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
		Output: &bindings.TransformOutput{
			Reserves: []bindings.Reserve{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				TotalSupplied: "1000", TotalBorrowed: "250", LedgerSeq: ledger,
			}},
			Positions: []bindings.Position{{
				Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				PositionType: "supply", ShareAmount: "10", AssetAmount: "10", LedgerSeq: ledger,
			}},
			Summaries: []bindings.PositionSummary{{
				Address: "GUSER", Protocol: "blend", HealthFactor: "1.5", NetAPY: "0.05",
				BorrowLimitPct: "0.40", DepositedUSD: "1000", BorrowedUSD: "250",
				EffectiveCollateralUSD: "800", EffectiveLiabilityUSD: "250",
				NetAPYWeightUSD: "1000", LedgerSeq: ledger,
			}},
		},
	}

	orphanCounts := func() (reserve, position, summary int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_snapshots WHERE contract='CORPHAN' AND ledger=$1`, ledger).Scan(&reserve); err != nil {
			t.Fatalf("count reserve orphan: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_position_snapshots WHERE contract='CORPHAN' AND ledger=$1`, ledger).Scan(&position); err != nil {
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
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_snapshots WHERE contract='CPOOL' AND ledger=$1`, ledger).Scan(&reserve); err != nil {
			t.Fatalf("count produced reserve: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_position_snapshots WHERE contract='CPOOL' AND ledger=$1`, ledger).Scan(&position); err != nil {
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
	if err := reproject.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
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
	if err := constructive.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("constructive persist: %v", err)
	}
	if rc, pc, sc := orphanCounts(); rc != 1 || pc != 1 || sc != 1 {
		t.Fatalf("constructive mode swept orphans it should keep: reserve=%d position=%d summary=%d", rc, pc, sc)
	}
}

// TestSweepOrphansReserveEmissions is the emission-table twin of
// TestSweepOrphansReprojectVsConstructive: a reproject-with-sweep removes a
// side no longer produced at this ledger (e.g. an emission config that
// expired between folds) while keeping the side still produced; a
// constructive write leaves both alone.
func TestSweepOrphansReserveEmissions(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	const ledger = int64(62986700)
	closeTime := time.Unix(1_700_000_600, 0).UTC()

	seedOrphan := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO blend_reserve_emission_snapshots (observed_at, protocol, contract, asset_id, side, eps, ledger)
			VALUES ($1, 'blend', 'CPOOL', 'CASSET', 'borrow', 500000, $2)`, closeTime, ledger); err != nil {
			t.Fatalf("seed emission orphan: %v", err)
		}
	}
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			ReserveEmissions: []bindings.ReserveEmission{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				Side: "supply", EPSRaw: "1000000", LedgerSeq: ledger,
			}},
		},
	}
	counts := func() (supply, borrow int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_emission_snapshots WHERE contract='CPOOL' AND side='supply' AND ledger=$1`, ledger).Scan(&supply); err != nil {
			t.Fatalf("count supply: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_emission_snapshots WHERE contract='CPOOL' AND side='borrow' AND ledger=$1`, ledger).Scan(&borrow); err != nil {
			t.Fatalf("count borrow: %v", err)
		}
		return supply, borrow
	}

	truncateGold(t, pool)
	seedOrphan()
	reproject, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteReprojectWithSweep})
	if err != nil {
		t.Fatalf("new reproject writer: %v", err)
	}
	if err := reproject.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("reproject persist: %v", err)
	}
	if supply, borrow := counts(); supply != 1 || borrow != 0 {
		t.Fatalf("reproject-with-sweep: expected supply=1 borrow=0, got supply=%d borrow=%d", supply, borrow)
	}

	truncateGold(t, pool)
	seedOrphan()
	constructive, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteConstructive})
	if err != nil {
		t.Fatalf("new constructive writer: %v", err)
	}
	if err := constructive.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, closeTime, []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("constructive persist: %v", err)
	}
	if supply, borrow := counts(); supply != 1 || borrow != 1 {
		t.Fatalf("constructive: expected supply=1 borrow=1 (orphan kept), got supply=%d borrow=%d", supply, borrow)
	}
}

// TestPersistLedgerPositionReserveSnapshotChangeOnly proves the position and
// reserve snapshot writers are change-only: a key gets a per-ledger row only when
// its economic state changes. An unchanged key at a later ledger writes NO new row,
// re-folding a ledger (changed or not) is byte-identical (no extra rows), and a
// changed key writes a new row whose latest snapshot carries the new value. time /
// observed_at (which move every ledger) are excluded from the change decision.
func TestPersistLedgerPositionReserveSnapshotChangeOnly(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	writeAt := func(ledger int64, share, supplied string) AdapterLedgerWrite {
		return AdapterLedgerWrite{
			AdapterID: "blend",
			Protocol:  "blend",
			Output: &bindings.TransformOutput{
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					TotalSupplied: supplied, TotalBorrowed: "250", LedgerSeq: ledger,
				}},
				Positions: []bindings.Position{{
					Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					PositionType: "supply", ShareAmount: share, AssetAmount: share, LedgerSeq: ledger,
				}},
			},
		}
	}
	counts := func() (pos, res int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_position_snapshots WHERE address='GUSER' AND protocol='blend'`).Scan(&pos); err != nil {
			t.Fatalf("count position snapshots: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_snapshots WHERE contract='CPOOL' AND asset_id='CASSET'`).Scan(&res); err != nil {
			t.Fatalf("count reserve snapshots: %v", err)
		}
		return pos, res
	}

	const l1, l2, l3 = int64(62987000), int64(62987100), int64(62987200)
	t1 := time.Unix(1_700_010_000, 0).UTC()
	t2 := time.Unix(1_700_020_000, 0).UTC()
	t3 := time.Unix(1_700_030_000, 0).UTC()

	// First ledger: both keys are born, so their first state is emitted.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l1, t1, []AdapterLedgerWrite{writeAt(l1, "10", "1000")}, nil, nil); err != nil {
		t.Fatalf("persist l1: %v", err)
	}
	if pos, res := counts(); pos != 1 || res != 1 {
		t.Fatalf("after first ledger expected 1 position + 1 reserve snapshot, got pos=%d res=%d", pos, res)
	}

	// Later ledger, identical economic state (only close time moved): no new row.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l2, t2, []AdapterLedgerWrite{writeAt(l2, "10", "1000")}, nil, nil); err != nil {
		t.Fatalf("persist l2: %v", err)
	}
	if pos, res := counts(); pos != 1 || res != 1 {
		t.Fatalf("unchanged keys at a later ledger must not write new rows, got pos=%d res=%d", pos, res)
	}

	// Re-folding the same unchanged ledger is byte-identical (no extra rows).
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l2, t2, []AdapterLedgerWrite{writeAt(l2, "10", "1000")}, nil, nil); err != nil {
		t.Fatalf("re-persist l2: %v", err)
	}
	if pos, res := counts(); pos != 1 || res != 1 {
		t.Fatalf("re-folding an unchanged ledger must stay byte-identical, got pos=%d res=%d", pos, res)
	}

	// Later ledger, changed amounts: a new row is emitted for each key.
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l3, t3, []AdapterLedgerWrite{writeAt(l3, "20", "2000")}, nil, nil); err != nil {
		t.Fatalf("persist l3: %v", err)
	}
	if pos, res := counts(); pos != 2 || res != 2 {
		t.Fatalf("changed keys must write new rows, expected pos=2 res=2, got pos=%d res=%d", pos, res)
	}

	// Re-folding the changed ledger is idempotent (overwrites in place, no 3rd row).
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", l3, t3, []AdapterLedgerWrite{writeAt(l3, "20", "2000")}, nil, nil); err != nil {
		t.Fatalf("re-persist l3: %v", err)
	}
	if pos, res := counts(); pos != 2 || res != 2 {
		t.Fatalf("re-folding a changed ledger must stay byte-identical, got pos=%d res=%d", pos, res)
	}

	var posShare, resSupplied string
	var posLedger, resLedger int64
	if err := pool.QueryRow(ctx, `SELECT ledger, share_amount::text FROM blend_position_snapshots WHERE address='GUSER' ORDER BY ledger DESC LIMIT 1`).Scan(&posLedger, &posShare); err != nil {
		t.Fatalf("query latest position snapshot: %v", err)
	}
	if posLedger != l3 || posShare != "20" {
		t.Fatalf("expected latest position at ledger %d share 20, got ledger %d share %q", l3, posLedger, posShare)
	}
	if err := pool.QueryRow(ctx, `SELECT ledger, total_supplied::text FROM blend_reserve_snapshots WHERE contract='CPOOL' ORDER BY ledger DESC LIMIT 1`).Scan(&resLedger, &resSupplied); err != nil {
		t.Fatalf("query latest reserve snapshot: %v", err)
	}
	if resLedger != l3 || resSupplied != "2000" {
		t.Fatalf("expected latest reserve at ledger %d supplied 2000, got ledger %d supplied %q", l3, resLedger, resSupplied)
	}
}

// TestReprojectUnchangedKeyKeepsPreRangeSnapshot proves change-only composes with
// the scoped orphan-sweep: when a key's last change is BEFORE a replay range, the
// reprojected range produces no in-range row for it, the sweep (scoped per ledger)
// deletes no out-of-range history, and the key's pre-range snapshot stays intact so
// the *_current view still resolves it via ledger DESC.
func TestReprojectUnchangedKeyKeepsPreRangeSnapshot(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	write := func(ledger int64) AdapterLedgerWrite {
		return AdapterLedgerWrite{
			AdapterID: "blend",
			Protocol:  "blend",
			Output: &bindings.TransformOutput{
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					TotalSupplied: "1000", TotalBorrowed: "250", LedgerSeq: ledger,
				}},
				Positions: []bindings.Position{{
					Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					PositionType: "supply", ShareAmount: "10", AssetAmount: "10", LedgerSeq: ledger,
				}},
			},
		}
	}

	const lPre, lRange = int64(62988000), int64(62988100)
	tPre := time.Unix(1_700_040_000, 0).UTC()
	tRange := time.Unix(1_700_050_000, 0).UTC()

	// The key is born and last changes at lPre (before the replay range).
	store := New(pool)
	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", lPre, tPre, []AdapterLedgerWrite{write(lPre)}, nil, nil); err != nil {
		t.Fatalf("persist pre-range ledger: %v", err)
	}

	// Reproject a later ledger where the key is unchanged, with the sweep on.
	reproject, err := NewWriter(WriterConfig{Pool: pool, Mode: WriteReprojectWithSweep})
	if err != nil {
		t.Fatalf("new reproject writer: %v", err)
	}
	if err := reproject.PersistLedger(ctx, "relay_blend", "event_backfill", lRange, tRange, []AdapterLedgerWrite{write(lRange)}, nil, nil); err != nil {
		t.Fatalf("reproject in-range ledger: %v", err)
	}

	// No in-range row was produced (change-only) and the pre-range snapshot survived.
	var posInRange, resInRange int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_position_snapshots WHERE address='GUSER' AND ledger=$1`, lRange).Scan(&posInRange); err != nil {
		t.Fatalf("count in-range position: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_reserve_snapshots WHERE contract='CPOOL' AND ledger=$1`, lRange).Scan(&resInRange); err != nil {
		t.Fatalf("count in-range reserve: %v", err)
	}
	if posInRange != 0 || resInRange != 0 {
		t.Fatalf("unchanged key must produce no in-range row, got pos=%d res=%d at ledger %d", posInRange, resInRange, lRange)
	}

	// blend_reserve_snapshots_current is still a DISTINCT-ON view over history:
	// the unchanged in-range write produced no new row, so it resolves via the
	// intact pre-range snapshot.
	var resCurLedger int64
	if err := pool.QueryRow(ctx, `SELECT ledger FROM blend_reserve_snapshots_current WHERE contract='CPOOL' AND asset_id='CASSET'`).Scan(&resCurLedger); err != nil {
		t.Fatalf("query blend_reserve_snapshots_current: %v", err)
	}
	if resCurLedger != lPre {
		t.Fatalf("reserve current view must resolve the key via the pre-range snapshot at %d, got res=%d", lPre, resCurLedger)
	}

	// blend_position_snapshots_current (migration 014) is no longer a view over
	// history: it is blend_positions_current, replaced atomically on every
	// write that touches a key -- "current" now means "last touched", not
	// "last changed". The reproject at lRange still touches GUSER/CPOOL/CASSET
	// (even though its value is unchanged and produced no new history row), so
	// the current row now reports lRange.
	var posCurLedger int64
	if err := pool.QueryRow(ctx, `SELECT ledger FROM blend_position_snapshots_current WHERE address='GUSER' AND protocol='blend'`).Scan(&posCurLedger); err != nil {
		t.Fatalf("query blend_position_snapshots_current: %v", err)
	}
	if posCurLedger != lRange {
		t.Fatalf("position current row must reflect the last ledger the key was touched at (%d), got %d", lRange, posCurLedger)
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
		Output:         &bindings.TransformOutput{},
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
		Output: &bindings.TransformOutput{
			Reserves: []bindings.Reserve{{AssetID: "CASSET"}},
		},
		StatePoolCount: 1,
	})

	if status != "healthy" || errText != "" {
		t.Fatalf("expected healthy without reason, got %s %q", status, errText)
	}
}

func TestReserveAssetDecimalsRejectsZeroSentinel(t *testing.T) {
	t.Parallel()

	if _, ok := reserveAssetDecimals("0"); ok {
		t.Fatal("expected zero decimals to be treated as unavailable")
	}

	decimals, ok := reserveAssetDecimals("7")
	if !ok || decimals != 7 {
		t.Fatalf("expected decimals=7, ok=true, got %d %t", decimals, ok)
	}
}

// A reserve that carries no decimals is unknown, whatever protocol produced
// it. This used to be protocol-dependent: anything that was not blend got a
// hardcoded 7 reported as known, so a token with any other scale was silently
// registered at the wrong one and every USD figure derived from it was off by
// a power of ten. Decimals are never inferred — an asset the fold cannot
// establish them for stays out of the registry.
func TestReserveAssetDecimalsNeverDefaults(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{"", "   ", "0", "abc", "7.5", "-1", "40000"} {
		if got, ok := reserveAssetDecimals(raw); ok {
			t.Fatalf("reserveAssetDecimals(%q) = %d, true; want unknown", raw, got)
		}
	}

	for raw, want := range map[string]int16{"7": 7, "6": 6, "18": 18} {
		got, ok := reserveAssetDecimals(raw)
		if !ok || got != want {
			t.Fatalf("reserveAssetDecimals(%q) = %d, %t; want %d, true", raw, got, ok, want)
		}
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

// TestPersistLedgerAcceptsUnboundedRatios is the numeric-overflow regression
// (SQLSTATE 22003): the fold's ratio outputs are mathematically unbounded — a
// dust-liability position makes health_factor = collateral/liability arbitrarily
// large — and the pre-011 NUMERIC(12,8) columns killed the fold at the first
// such position (testnet ledger 151,878 twice; mainnet cursor 56,721,239).
// Persisting ratios far beyond the old 10^4 cap must succeed and round-trip
// unclamped.
func TestPersistLedgerAcceptsUnboundedRatios(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	const ledger = int64(56721239)
	// The measured failure class, then some: HF ~10^12 at 18 dp, APYs and
	// borrow-limit ratios past the old precision on every widened column.
	const hugeHF = "1873421906154.732818113355129381"
	write := AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Output: &bindings.TransformOutput{
			Reserves: []bindings.Reserve{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				TotalSupplied: "1", TotalBorrowed: "1000000000000",
				Utilization: "1000000000000", SupplyAPY: "123456.789", BorrowAPY: "987654.321",
				LedgerSeq: ledger,
				Metadata:  map[string]string{"b_rate": "1.05", "d_rate": "1.10"},
			}},
			ReserveEmissions: []bindings.ReserveEmission{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET", Side: "supply",
				EPSRaw: "1000000", APY: "50000000.25", LedgerSeq: ledger,
			}},
			Positions: []bindings.Position{{
				Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				PositionType: "supply", ShareAmount: "10", AssetAmount: "10",
				APY: "99999.99999999", LedgerSeq: ledger,
			}},
			Summaries: []bindings.PositionSummary{{
				Address: "GUSER", Protocol: "blend",
				HealthFactor: hugeHF, NetAPY: "12345.6789", BorrowLimitPct: "1000000.5",
				DepositedUSD: "1000", BorrowedUSD: "0.0000001",
				EffectiveCollateralUSD: "800", EffectiveLiabilityUSD: "0.0000001",
				NetAPYWeightUSD: "1000", LedgerSeq: ledger,
			}},
		},
	}

	if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", ledger, time.Unix(1_700_000_000, 0).UTC(), []AdapterLedgerWrite{write}, nil, nil); err != nil {
		t.Fatalf("persist ledger with unbounded ratios: %v (pre-011 this was SQLSTATE 22003)", err)
	}

	var hf string
	if err := pool.QueryRow(ctx, `SELECT health_factor::text FROM position_summary_snapshots WHERE address='GUSER' AND protocol='blend' AND ledger=$1`, ledger).Scan(&hf); err != nil {
		t.Fatalf("read back health factor: %v", err)
	}
	if hf != hugeHF {
		t.Fatalf("health_factor round-trip = %q, want %q unclamped and unrounded", hf, hugeHF)
	}
}

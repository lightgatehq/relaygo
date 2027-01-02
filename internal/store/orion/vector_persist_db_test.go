package orion

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// vectorGoldTables are the tables the vectorized path writes; the digest below
// is the equivalence oracle between the row-wise and set-based writers.
// vectorGoldTables maps each vector-written table to {order key, projected
// columns}. Projections list every DETERMINISTIC column — the BIGSERIAL id and
// wall-clock created_at defaults are excluded, since they differ between any
// two runs regardless of writer.
var vectorGoldTables = map[string][2]string{
	"blend_activities":                 {"tx_hash, event_index, timestamp", "(t.address, t.protocol, t.activity_type, t.contract, t.asset_id, t.asset_symbol, t.amount, t.usd_value, t.share_amount, t.share_type, t.counterparty, t.metadata, t.tx_hash, t.ledger, t.event_index, t.timestamp)"},
	"blend_position_snapshots":         {"address, protocol, contract, asset_id, position_type, ledger", "t"},
	"blend_reserve_snapshots":          {"protocol, contract, asset_id, ledger", "t"},
	"blend_reserve_emission_snapshots": {"protocol, contract, asset_id, side, ledger", "t"},
	"blend_user_emission_snapshots":    {"address, protocol, contract, reserve_token_id, ledger", "t"},
	"blend_auction_snapshots":          {"protocol, contract, user_address, auction_type, ledger", "t"},
	"blend_queued_reserve_snapshots":   {"protocol, contract, asset_id, ledger", "t"},
	"blend_backstop_snapshots":         {"protocol, contract, ledger", "t"},
	"position_summary_snapshots":       {"address, protocol, ledger", "t"},
	"adapter_quarantine_events":        {"id", "(t.id, t.adapter_id, t.ledger_seq, t.tx_hash, t.event_index, t.contract_id, t.reason, t.raw_event, t.metadata)"},
}

// goldDigest hashes every vector-written table's full ordered contents
// (excluding wall-clock created_at on quarantine rows) into one digest per
// table. Two persistence paths are equivalent iff every digest matches.
func goldDigest(t *testing.T, pool *pgxpool.Pool, ctx context.Context) map[string]string {
	t.Helper()
	out := map[string]string{}
	for table, spec := range vectorGoldTables {
		order, projection := spec[0], spec[1]
		var digest *string
		q := "SELECT md5(string_agg(" + projection + "::text, '|' ORDER BY " + order + ")) FROM " + table + " t"
		if err := pool.QueryRow(ctx, q).Scan(&digest); err != nil {
			t.Fatalf("digest %s: %v", table, err)
		}
		if digest == nil {
			out[table] = "<empty>"
		} else {
			out[table] = *digest
		}
	}
	return out
}

// vectorFixtureBatches builds two consecutive persist batches exercising every
// equivalence-sensitive behavior: in-batch change-only chains (changed ->
// unchanged -> changed), cross-batch chains (batch 2 continues batch 1's
// baseline through the LATERAL lookup), NULL-bearing columns, and a duplicate
// conflict key within one batch (last staged wins, as the sequential writers'
// upserts behave).
func vectorFixtureBatches() ([][]LedgerPersist, int64) {
	ct := func(l int64) time.Time { return time.Unix(1_700_000_000+l, 0).UTC() }
	write := func(l int64, hf, dep string, resSupplied string, posShare string, tempActive bool) AdapterLedgerWrite {
		var auction bindings.AuctionLifecycle
		var queued bindings.QueuedReserveLifecycle
		auction.Active = tempActive
		queued.Active = tempActive
		auction.Auction = bindings.Auction{
			Protocol: "blend", ContractID: "CPOOL", UserAddress: "GUSER",
			AuctionType: "user_liquidation", LedgerSeq: l,
		}
		queued.QueuedReserve = bindings.QueuedReserve{
			Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET", LedgerSeq: l,
		}
		if tempActive {
			// Payload columns track resSupplied, so the existing
			// changed/unchanged ledger pattern exercises the lifecycle tables'
			// change-only filter too. Inactive rows leave the payload zero —
			// the writers store NULL for it. Block stays constant so the
			// unchanged ledgers (102, 106) are genuinely unchanged.
			auction.Block = 62986500
			auction.Lot = []bindings.AuctionAmount{{AssetID: "CASSET", AmountRaw: resSupplied}}
			auction.Bid = []bindings.AuctionAmount{{AssetID: "CASSET2", AmountRaw: posShare}}
			queued.UnlockTimeRaw = "1800000000"
			queued.UnlockTime = time.Unix(1_800_000_000, 0).UTC()
			queued.NewConfig = map[string]string{"c_factor": resSupplied}
		}
		return AdapterLedgerWrite{
			AdapterID: "blend", Protocol: "blend",
			Output: &bindings.TransformOutput{
				Activities: []bindings.Activity{{
					ID: "act-" + hf + "-" + resSupplied, Address: "GUSER", Protocol: "blend",
					ActivityType: "deposit", ContractID: "CPOOL", AssetID: "CASSET",
					AmountRaw: resSupplied, TxHash: "tx-" + time.Unix(l, 0).UTC().Format("150405"),
					LedgerSeq: l, EventIndex: 0, Timestamp: ct(l),
				}},
				Positions: []bindings.Position{{
					Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					PositionType: "supply", ShareAmount: posShare, AssetAmount: posShare, USDValue: "", APY: "",
					LedgerSeq: l,
				}},
				Reserves: []bindings.Reserve{{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
					TotalSupplied: resSupplied, TotalBorrowed: "5", Utilization: "", SupplyAPY: "0.01",
					// accrual_last_time tracks resSupplied so the accrual-checkpoint
					// column moves exactly when the reserve's economic state does —
					// both writers' comparison sets are exercised on it (V1-09 020).
					LedgerSeq: l, Metadata: map[string]string{"b_rate": "1.01", "d_rate": "1.02", "accrual_last_time": resSupplied, "asset_decimals": "7"},
				}},
				ReserveEmissions: []bindings.ReserveEmission{{
					Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET", Side: "supply",
					EPSRaw: resSupplied, IndexRaw: resSupplied, LastTimeRaw: resSupplied, LedgerSeq: l,
				}},
				UserEmissions: []bindings.UserEmission{
					// Resolved asset + supply side; accrual tracks the position value.
					{
						Protocol: "blend", ContractID: "CPOOL", Address: "GUSER", AssetID: "CASSET",
						ReserveTokenID: 1, Side: "supply", IndexRaw: resSupplied, AccruedRaw: posShare, LedgerSeq: l,
					},
					// Unresolvable asset (NULL asset_id) on the borrow side — the
					// NULL-bearing coverage for the user-emission stage.
					{
						Protocol: "blend", ContractID: "CPOOL", Address: "GUSER", AssetID: "",
						ReserveTokenID: 2, Side: "borrow", IndexRaw: resSupplied, AccruedRaw: "", LedgerSeq: l,
					},
				},
				AuctionLifecycle:       []bindings.AuctionLifecycle{auction},
				QueuedReserveLifecycle: []bindings.QueuedReserveLifecycle{queued},
				Backstops: []bindings.Backstop{{
					Protocol: "blend", ContractID: "CPOOL", BackstopContract: "CBACK",
					SharesRaw: resSupplied, Q4WPct: "0.1", LedgerSeq: l,
				}},
				Summaries: []bindings.PositionSummary{{
					Address: "GUSER", Protocol: "blend", HealthFactor: hf, NetAPY: "0.05",
					DepositedUSD: dep, BorrowedUSD: "10", EffectiveCollateralUSD: dep,
					EffectiveLiabilityUSD: "10", NetAPYWeightUSD: dep, LedgerSeq: l,
				}},
				Quarantine: []bindings.QuarantineEvent{{
					ID: "q-" + hf, AdapterID: "blend", LedgerSeq: l, TxHash: "qtx", EventIndex: 1,
					Reason: "test", RawEvent: []byte("raw"), Metadata: map[string]string{"k": "v"},
				}},
			},
		}
	}
	lp := func(l int64, w ...AdapterLedgerWrite) LedgerPersist {
		return LedgerPersist{LedgerSeq: l, CloseTime: ct(l), Writes: w}
	}

	batch1 := []LedgerPersist{
		lp(101, write(101, "1.5", "1000", "500", "10", true)),  // first rows for every key
		lp(102, write(102, "1.5", "1000", "500", "10", true)),  // fully unchanged -> change-only skips snapshots
		lp(103, write(103, "2.5", "1000", "600", "10", true)),  // hf+reserve+auction-lot change, position unchanged
		lp(104, write(104, "2.5", "2000", "600", "25", false)), // summary+position change, temporary entries REMOVED
	}
	// Duplicate conflict key inside one batch: two writes for the same ledger,
	// the second must win everywhere (sequential upsert semantics). The
	// temporary entries are RESTORED here (active again after the ledger-104
	// removal) — restore-after-removal must land a new active row.
	dup := lp(105, write(105, "3.0", "2000", "600", "25", true), write(105, "3.5", "2100", "650", "30", true))
	batch1 = append(batch1, dup)

	batch2 := []LedgerPersist{
		lp(106, write(106, "3.5", "2100", "650", "30", true)), // unchanged ACROSS batches -> LATERAL baseline must skip
		lp(107, write(107, "4.0", "2100", "999", "30", true)), // changes again
	}
	return [][]LedgerPersist{batch1, batch2}, 107
}

// TestVectorizedPersistMatchesRowwise is the equivalence gate: the set-based
// path must produce byte-identical gold to the sequential row-at-a-time
// writers over batches that exercise in-batch chains, cross-batch chains,
// duplicate keys, and NULL columns — including a repeat run (reprojection
// idempotency).
func TestVectorizedPersistMatchesRowwise(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	batches, _ := vectorFixtureBatches()

	// Reference leg: the row-wise writers, batch-per-transaction like
	// production, via the same persistLedgerInTx body the sweep path uses.
	for _, batch := range batches {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		// Rollback on any Fatalf below — a wedged tx otherwise blocks the pool
		// Close in Cleanup and every later test's migrations.
		defer tx.Rollback(ctx)
		for _, lp := range batch {
			if err := store.persistLedgerInTx(ctx, tx, "relay_blend", lp, 0); err != nil {
				t.Fatalf("row-wise persist ledger %d: %v", lp.LedgerSeq, err)
			}
		}
		if err := upsertCursor(ctx, tx, "relay_blend", "event_tail", batch[len(batch)-1].LedgerSeq); err != nil {
			t.Fatalf("cursor: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	want := goldDigest(t, pool, ctx)

	// Vectorized leg on a clean slate.
	truncateGold(t, pool)
	for _, batch := range batches {
		if err := store.PersistLedgers(ctx, "relay_blend", "event_tail", batch[len(batch)-1].LedgerSeq, batch); err != nil {
			t.Fatalf("vectorized persist: %v", err)
		}
	}
	got := goldDigest(t, pool, ctx)
	for table, wantDigest := range want {
		if got[table] != wantDigest {
			t.Errorf("table %s: vectorized digest %s != row-wise %s", table, got[table], wantDigest)
		}
	}
	if want["blend_position_snapshots"] == "<empty>" || want["position_summary_snapshots"] == "<empty>" ||
		want["blend_auction_snapshots"] == "<empty>" || want["blend_queued_reserve_snapshots"] == "<empty>" {
		t.Fatal("fixture produced no snapshot rows — the equivalence comparison is vacuous")
	}

	// Reprojection idempotency: replaying the same batches over the vectorized
	// gold must not change a byte.
	for _, batch := range batches {
		if err := store.PersistLedgers(ctx, "relay_blend", "event_tail", batch[len(batch)-1].LedgerSeq, batch); err != nil {
			t.Fatalf("vectorized re-persist: %v", err)
		}
	}
	again := goldDigest(t, pool, ctx)
	for table, wantDigest := range got {
		if again[table] != wantDigest {
			t.Errorf("table %s: reprojection changed the digest (%s -> %s)", table, wantDigest, again[table])
		}
	}
}

// TestVectorizedPersistChangeOnlySkips pins the economics the change-only
// writers exist for: unchanged ledgers add no snapshot rows, in-batch or
// across batches.
func TestVectorizedPersistChangeOnlySkips(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	batches, _ := vectorFixtureBatches()
	for _, batch := range batches {
		if err := store.PersistLedgers(ctx, "relay_blend", "event_tail", batch[len(batch)-1].LedgerSeq, batch); err != nil {
			t.Fatalf("persist: %v", err)
		}
	}
	// Ledgers with summary rows: 101 (first), 103 (hf change), 104 (deposited
	// change), 105 (dup, last write), 107. Skipped: 102 (unchanged), 106
	// (unchanged across batches).
	var ledgers []int64
	rows, err := pool.Query(ctx, `SELECT ledger FROM position_summary_snapshots WHERE address='GUSER' ORDER BY ledger`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var l int64
		if err := rows.Scan(&l); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ledgers = append(ledgers, l)
	}
	want := []int64{101, 103, 104, 105, 107}
	if len(ledgers) != len(want) {
		t.Fatalf("summary snapshot ledgers = %v, want %v", ledgers, want)
	}
	for i := range want {
		if ledgers[i] != want[i] {
			t.Fatalf("summary snapshot ledgers = %v, want %v", ledgers, want)
		}
	}
	// The in-batch duplicate's last write won.
	var hf string
	if err := pool.QueryRow(ctx, `SELECT health_factor::text FROM position_summary_snapshots WHERE ledger=105`).Scan(&hf); err != nil {
		t.Fatalf("dup row: %v", err)
	}
	if hf != "3.5" {
		t.Fatalf("duplicate conflict key: health_factor = %s, want the LAST staged write (3.5)", hf)
	}
}

// TestVectorizedPersistAtomicOnFailure pins crash-consistency at the batch
// boundary: a poisoned ledger anywhere in the batch rolls back the WHOLE
// transaction — no partial gold, no cursor advance.
func TestVectorizedPersistAtomicOnFailure(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	batches, _ := vectorFixtureBatches()
	poisoned := batches[0]
	// Poison the WINNING write of the duplicate-key ledger: a superseded
	// duplicate is deduped away before any cast in the vectorized path (the
	// sequential writers evaluated then overwrote it), so only the surviving
	// row's values are ever parsed.
	lastWrites := poisoned[len(poisoned)-1].Writes
	lastWrites[len(lastWrites)-1].Output.Summaries[0].HealthFactor = "not-a-number"

	err := store.PersistLedgers(ctx, "relay_blend", "event_tail", poisoned[len(poisoned)-1].LedgerSeq, poisoned)
	if err == nil || !strings.Contains(err.Error(), "22P02") && !strings.Contains(err.Error(), "invalid input") {
		t.Fatalf("poisoned batch error = %v, want a numeric parse failure", err)
	}

	for table := range vectorGoldTables {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if n != 0 {
			t.Errorf("table %s holds %d rows after a failed batch — the transaction was not atomic", table, n)
		}
	}
	var cursorRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM cursors WHERE name='relay_blend'`).Scan(&cursorRows); err != nil {
		t.Fatalf("cursor count: %v", err)
	}
	if cursorRows != 0 {
		t.Error("cursor advanced despite the failed batch")
	}
}

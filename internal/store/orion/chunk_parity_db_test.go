package orion

// Chunked-replay commit-race parity tests (the two classes the parallel
// chunked replay's parity gate failed on, Refs #32):
//
// C1 — the change-only snapshot writers baseline a key's first staged row
// against the latest earlier COMMITTED row, so a chunk's first emission per
// key races the previous chunk's uncommitted tail. Both failure modes are
// pinned: the phantom insert (previous tail invisible -> a duplicate row at
// the chunk's first event ledger) and the wrong skip (a partially committed
// previous chunk makes an old equal row look like the predecessor).
//
// C2 — the non-ledger-keyed current-state upserts (assets price, contracts
// discovery/status, adapter_health) are last-commit-wins, so their final
// values depend on chunk completion order instead of ledger order.
//
// Every test asserts one invariant: the end state of an adversarially
// ordered chunked persist equals the end state of the same ledgers persisted
// serially, byte for byte.

import (
	"context"
	"testing"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/jackc/pgx/v5/pgxpool"
)

func chunkCloseTime(l int64) time.Time { return time.Unix(1_700_000_000+l, 0).UTC() }

// chunkWrite builds one adapter write carrying every snapshot entity plus the
// C2 current-state entities (asset price via reserve metadata, contract,
// health via the write itself). All valued columns derive from `val` so
// "unchanged" ledgers are trivially constructed.
func chunkWrite(l int64, val string, contractStatus string) AdapterLedgerWrite {
	return AdapterLedgerWrite{
		AdapterID: "blend", Protocol: "blend",
		ContractsTracked: 1,
		Output: &bindings.TransformOutput{
			Contracts: []bindings.Contract{{
				Address: "CPOOL", Protocol: "blend", ContractType: "pool",
				Status: contractStatus, FirstSeenLedger: l,
			}},
			Positions: []bindings.Position{{
				Address: "GUSER", Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				PositionType: "supply", ShareAmount: val, AssetAmount: val,
				LedgerSeq: l,
			}},
			Reserves: []bindings.Reserve{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET",
				TotalSupplied: val, TotalBorrowed: "5",
				LedgerSeq: l,
				Metadata: map[string]string{
					"asset_decimals": "7", "oracle_price_usd": "0." + val,
				},
			}},
			ReserveEmissions: []bindings.ReserveEmission{{
				Protocol: "blend", ContractID: "CPOOL", AssetID: "CASSET", Side: "supply",
				EPSRaw: val, LedgerSeq: l,
			}},
			Backstops: []bindings.Backstop{{
				Protocol: "blend", ContractID: "CPOOL", BackstopContract: "CBACK",
				SharesRaw: val, LedgerSeq: l,
			}},
			Summaries: []bindings.PositionSummary{{
				Address: "GUSER", Protocol: "blend", DepositedUSD: val, BorrowedUSD: "10",
				EffectiveCollateralUSD: val, EffectiveLiabilityUSD: "10", NetAPYWeightUSD: val,
				LedgerSeq: l,
			}},
		},
	}
}

func chunkLedger(l int64, val, status string) LedgerPersist {
	return LedgerPersist{LedgerSeq: l, CloseTime: chunkCloseTime(l), Writes: []AdapterLedgerWrite{chunkWrite(l, val, status)}}
}

// chunkFixture is a two-chunk replay [100,199] + [200,299] with event ledgers
// chosen to arm both C1 modes at the 200 boundary:
//
//	chunk 1: 110 (val 20, active), 190 (val 30, active)
//	chunk 2: 205 (val 30 — EQUAL to the chunk-1 tail: serial skips it),
//	         220 (val 20 — equal to STALE 110, differs from 205: serial keeps it),
//	         250 (val 40, frozen)
//
// Serial snapshot rows per key: 110, 190, 220, 250 (205 skipped as unchanged).
// Phantom mode: chunk 2 committing before chunk 1 baselines 205 against
// nothing and inserts it. Wrong-skip mode: chunk 2 committing after only the
// 110 prefix of chunk 1 baselines 205 against val-20 and keeps it, then
// baselines nothing new at 220 — same divergences, opposite sign.
func chunkFixture() (chunk1, chunk2 []LedgerPersist) {
	chunk1 = []LedgerPersist{
		chunkLedger(110, "20", "active"),
		chunkLedger(190, "30", "active"),
	}
	chunk2 = []LedgerPersist{
		chunkLedger(205, "30", "active"),
		chunkLedger(220, "20", "active"),
		chunkLedger(250, "40", "frozen"),
	}
	return chunk1, chunk2
}

// chunkParityTables digests every table both race classes touch. Snapshot
// tables order by their conflict key; the C2 current-state tables are single
// row here, keyed by primary key.
var chunkParityTables = map[string][2]string{
	"blend_position_snapshots":         {"address, protocol, contract, asset_id, position_type, ledger", "(t.address, t.protocol, t.contract, t.asset_id, t.position_type, t.share_amount, t.asset_amount, t.usd_value, t.apy, t.ledger, t.metadata)"},
	"blend_reserve_snapshots":          {"protocol, contract, asset_id, ledger", "(t.protocol, t.contract, t.asset_id, t.total_supplied, t.total_borrowed, t.utilization, t.supply_apy, t.borrow_apy, t.supply_cap, t.borrow_cap, t.c_factor, t.l_factor, t.b_rate, t.d_rate, t.oracle_contract, t.reserve_config, t.metadata, t.ledger)"},
	"blend_reserve_emission_snapshots": {"protocol, contract, asset_id, side, ledger", "(t.protocol, t.contract, t.asset_id, t.side, t.eps, t.expiration, t.emission_apy, t.metadata, t.ledger)"},
	"blend_backstop_snapshots":         {"protocol, contract, ledger", "(t.protocol, t.contract, t.backstop_contract, t.shares, t.lp_tokens, t.q4w_shares, t.q4w_pct, t.blnd_amount, t.usdc_amount, t.usd_value, t.metadata, t.ledger)"},
	"position_summary_snapshots":       {"address, protocol, ledger", "(t.address, t.protocol, t.deposited_usd, t.borrowed_usd, t.effective_collateral_usd, t.effective_liability_usd, t.net_apy, t.net_apy_weight_usd, t.health_factor, t.borrow_limit_pct, t.borrow_cap_usd, t.liquidation_price, t.metadata, t.ledger)"},
	"assets":                           {"contract_id", "(t.contract_id, t.symbol, t.name, t.decimals, t.asset_type, t.issuer, t.tags, t.price_usd, t.price_source, t.price_ledger, t.metadata)"},
	"contracts":                        {"address", "(t.address, t.protocol, t.contract_type, t.name, t.version, t.wasm_hash, t.status, t.position_types, t.discovered_at_ledger, t.metadata)"},
	"adapter_health":                   {"adapter_id", "(t.adapter_id, t.status, t.contracts_tracked, t.last_sync_ledger, t.version, t.error)"},
}

func chunkParityDigest(t *testing.T, ctx context.Context, pool *pgxpool.Pool) map[string]string {
	t.Helper()
	out := map[string]string{}
	for table, spec := range chunkParityTables {
		order, projection := spec[0], spec[1]
		var digest *string
		sql := "SELECT md5(string_agg(" + projection + "::text, '|' ORDER BY " + order + ")) FROM " + table + " t"
		if err := pool.QueryRow(ctx, sql).Scan(&digest); err != nil {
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

// snapshotLedgers returns the ledgers holding position snapshot rows for the
// fixture key — the direct phantom/missing-row probe backing the digests.
func snapshotLedgers(t *testing.T, ctx context.Context, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT ledger FROM blend_position_snapshots WHERE address='GUSER' ORDER BY ledger`)
	if err != nil {
		t.Fatalf("query snapshot ledgers: %v", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var l int64
		if err := rows.Scan(&l); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, l)
	}
	return out
}

// assertChunkParity compares an adversarial end state against the serial
// oracle digest-by-digest and names the divergent tables.
func assertChunkParity(t *testing.T, scenario string, serial, got map[string]string) {
	t.Helper()
	for table, want := range serial {
		if got[table] != want {
			t.Errorf("%s: table %s diverged from the serial fold (digest %s != %s)", scenario, table, got[table], want)
		}
	}
}

func assertSnapshotLedgers(t *testing.T, scenario string, got, want []int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: position snapshot ledgers = %v, want the serial fold's %v", scenario, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s: position snapshot ledgers = %v, want the serial fold's %v", scenario, got, want)
			return
		}
	}
}

// serialOracle persists the whole fixture range in ledger order on a clean
// gold and returns its digests — the end state any chunked commit order must
// reproduce.
func serialOracle(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *Store) map[string]string {
	t.Helper()
	chunk1, chunk2 := chunkFixture()
	all := append(append([]LedgerPersist{}, chunk1...), chunk2...)
	if err := store.PersistLedgers(ctx, "relay_parity", "event_tail", 299, all); err != nil {
		t.Fatalf("serial oracle persist: %v", err)
	}
	// Guard the oracle itself: 205 is skipped as unchanged from the 190 tail.
	assertSnapshotLedgers(t, "serial oracle", snapshotLedgers(t, ctx, pool), []int64{110, 190, 220, 250})
	return chunkParityDigest(t, ctx, pool)
}

// TestChunkedCommitParityC1BatchOrders pins C1 at the batch level: the same
// two chunks committed in adversarial orders must land the serial end state.
//
//	phantom:    chunk 2 commits before chunk 1 exists — its first emission per
//	            key must not survive as a duplicate of chunk 1's tail.
//	wrong-skip: chunk 2 commits between chunk 1's two batches — an old equal
//	            row must not swallow a row the serial fold keeps.
func TestChunkedCommitParityC1BatchOrders(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	serial := serialOracle(t, ctx, pool, store)
	chunk1, chunk2 := chunkFixture()

	// The chunk protocol as the chunked replay runs it: every chunk persists
	// with its change-only baseline bounded to its own range, and once all
	// chunks have committed, one deterministic boundary-repair pass removes
	// the redundant first-per-key rows the serial fold would have skipped.
	chunkBounds := []ChunkBounds{{Start: 100, End: 199}, {Start: 200, End: 299}}
	persistChunk := func(t *testing.T, cursor string, cursorLedger int64, batch []LedgerPersist, floor int64) {
		t.Helper()
		if err := store.PersistLedgersBounded(ctx, cursor, "event_tail", cursorLedger, batch, floor); err != nil {
			t.Fatalf("chunk persist %s: %v", cursor, err)
		}
	}
	repairBoundaries := func(t *testing.T, scenario string, wantRemoved int64) {
		t.Helper()
		removed, err := store.RepairChunkBoundaries(ctx, chunkBounds)
		if err != nil {
			t.Fatalf("%s: boundary repair: %v", scenario, err)
		}
		if removed != wantRemoved {
			t.Errorf("%s: boundary repair removed %d rows, want %d", scenario, removed, wantRemoved)
		}
		// Determinism: a second pass over the repaired state removes nothing.
		again, err := store.RepairChunkBoundaries(ctx, chunkBounds)
		if err != nil {
			t.Fatalf("%s: boundary repair re-run: %v", scenario, err)
		}
		if again != 0 {
			t.Errorf("%s: boundary repair re-run removed %d rows, want 0", scenario, again)
		}
	}

	t.Run("phantom", func(t *testing.T) {
		truncateGold(t, pool)
		persistChunk(t, "relay_parity_chunk_200", 299, chunk2, 200)
		persistChunk(t, "relay_parity_chunk_100", 199, chunk1, 100)
		// The unchanged 205 boundary row lands in all five snapshot tables
		// (bounded baseline) and the repair pass removes all five.
		repairBoundaries(t, "phantom", 5)
		assertSnapshotLedgers(t, "phantom", snapshotLedgers(t, ctx, pool), []int64{110, 190, 220, 250})
		assertChunkParity(t, "phantom", serial, chunkParityDigest(t, ctx, pool))
	})

	t.Run("stale-baseline", func(t *testing.T) {
		truncateGold(t, pool)
		persistChunk(t, "relay_parity_chunk_100", 110, chunk1[:1], 100)
		persistChunk(t, "relay_parity_chunk_200", 299, chunk2, 200)
		persistChunk(t, "relay_parity_chunk_100", 199, chunk1[1:], 100)
		repairBoundaries(t, "stale-baseline", 5)
		assertSnapshotLedgers(t, "stale-baseline", snapshotLedgers(t, ctx, pool), []int64{110, 190, 220, 250})
		assertChunkParity(t, "stale-baseline", serial, chunkParityDigest(t, ctx, pool))
	})

	// wrong-skip arms the missing-row mode: chunk 2's first event value equals
	// chunk 1's committed PREFIX (110) but differs from its uncommitted tail
	// (190) — an unbounded stale baseline would swallow a row the serial fold
	// keeps; the bounded baseline lands it and the repair pass must keep it.
	t.Run("wrong-skip", func(t *testing.T) {
		c2 := []LedgerPersist{chunkLedger(205, "20", "active"), chunkLedger(250, "40", "frozen")}
		truncateGold(t, pool)
		all := append(append([]LedgerPersist{}, chunk1...), c2...)
		if err := store.PersistLedgers(ctx, "relay_parity", "event_tail", 299, all); err != nil {
			t.Fatalf("serial oracle persist: %v", err)
		}
		assertSnapshotLedgers(t, "wrong-skip serial oracle", snapshotLedgers(t, ctx, pool), []int64{110, 190, 205, 250})
		variantSerial := chunkParityDigest(t, ctx, pool)

		truncateGold(t, pool)
		persistChunk(t, "relay_parity_chunk_100", 110, chunk1[:1], 100)
		persistChunk(t, "relay_parity_chunk_200", 299, c2, 200)
		persistChunk(t, "relay_parity_chunk_100", 199, chunk1[1:], 100)
		repairBoundaries(t, "wrong-skip", 0)
		assertSnapshotLedgers(t, "wrong-skip", snapshotLedgers(t, ctx, pool), []int64{110, 190, 205, 250})
		assertChunkParity(t, "wrong-skip", variantSerial, chunkParityDigest(t, ctx, pool))
	})
}

// TestChunkedCommitParityC1RowWise pins C1 through the row-wise writers (the
// reproject-with-sweep path shares them): the same staggered chunk commits,
// one transaction per chunk batch, committed out of ledger order.
func TestChunkedCommitParityC1RowWise(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	serial := serialOracle(t, ctx, pool, store)
	chunk1, chunk2 := chunkFixture()
	truncateGold(t, pool)

	commitChunk := func(t *testing.T, cursor string, batch []LedgerPersist, floor int64) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %s: %v", cursor, err)
		}
		defer tx.Rollback(ctx)
		for _, lp := range batch {
			if err := store.persistLedgerInTx(ctx, tx, cursor, lp, floor); err != nil {
				t.Fatalf("%s row-wise persist ledger %d: %v", cursor, lp.LedgerSeq, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit %s: %v", cursor, err)
		}
	}

	// Chunk 2 commits first — its first emission per key baselines against a
	// gold that does not yet hold chunk 1's tail.
	commitChunk(t, "relay_parity_chunk_200", chunk2, 200)
	commitChunk(t, "relay_parity_chunk_100", chunk1, 100)
	if _, err := store.RepairChunkBoundaries(ctx, []ChunkBounds{{Start: 100, End: 199}, {Start: 200, End: 299}}); err != nil {
		t.Fatalf("boundary repair: %v", err)
	}

	assertSnapshotLedgers(t, "row-wise", snapshotLedgers(t, ctx, pool), []int64{110, 190, 220, 250})
	assertChunkParity(t, "row-wise", serial, chunkParityDigest(t, ctx, pool))
}

// TestChangeOnlyComparesAtStoredPrecision pins the change-only guards to the
// column's STORED precision. The fold emits full-precision decimal strings
// (q4w_pct is a per-ledger time-weighted ratio; numeric(20,10) in the table),
// so comparing the unrounded staged value against the rounded stored
// predecessor sees a perpetual "change" and appends a row that is
// byte-identical once stored — row bloat in a serial fold, and an
// irreproducible decision for the chunked replay's boundary repair (which can
// only compare stored against stored). Two emissions that round to the same
// stored value must produce ONE row, in-batch and across batches.
func TestChangeOnlyComparesAtStoredPrecision(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()

	backstop := func(l int64, pct string) LedgerPersist {
		return LedgerPersist{LedgerSeq: l, CloseTime: chunkCloseTime(l), Writes: []AdapterLedgerWrite{{
			AdapterID: "blend", Protocol: "blend",
			Output: &bindings.TransformOutput{
				Backstops: []bindings.Backstop{{
					Protocol: "blend", ContractID: "CPOOL", BackstopContract: "CBACK",
					SharesRaw: "5553698733591", Q4WPct: pct, LedgerSeq: l,
				}},
			},
		}}}
	}
	// All three round to 0.0000018006 at numeric(20,10); 103 shares a batch
	// with 101 (in-batch LAG), 105 arrives in a later batch (LATERAL against
	// the stored row).
	if err := store.PersistLedgers(ctx, "relay_parity", "event_tail", 103, []LedgerPersist{
		backstop(101, "0.0000018005513"),
		backstop(103, "0.0000018005771"),
	}); err != nil {
		t.Fatalf("persist batch 1: %v", err)
	}
	if err := store.PersistLedgers(ctx, "relay_parity", "event_tail", 105, []LedgerPersist{
		backstop(105, "0.0000018006402"),
	}); err != nil {
		t.Fatalf("persist batch 2: %v", err)
	}
	var ledgers []int64
	rows, err := pool.Query(ctx, `SELECT ledger FROM blend_backstop_snapshots WHERE contract='CPOOL' ORDER BY ledger`)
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
	if len(ledgers) != 1 || ledgers[0] != 101 {
		t.Errorf("backstop snapshot ledgers = %v, want [101] — emissions that round to the same stored value must not append rows", ledgers)
	}

	// Row-wise writer: same contract.
	truncateGold(t, pool)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	for _, lp := range []LedgerPersist{backstop(101, "0.0000018005513"), backstop(103, "0.0000018005771")} {
		if err := store.persistLedgerInTx(ctx, tx, "relay_parity", lp, 0); err != nil {
			t.Fatalf("row-wise persist %d: %v", lp.LedgerSeq, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM blend_backstop_snapshots WHERE contract='CPOOL'`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Errorf("row-wise wrote %d backstop rows, want 1", n)
	}
}

// TestChunkedCommitParityC2HighestLedgerWins pins C2: the current-state
// upserts must resolve to the highest-ledger write regardless of chunk
// completion order — the asset price, the contract's status, its
// discovered_at_ledger (lowest, first-seen semantics), and adapter health.
func TestChunkedCommitParityC2HighestLedgerWins(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	serial := serialOracle(t, ctx, pool, store)
	chunk1, chunk2 := chunkFixture()
	truncateGold(t, pool)

	// Out-of-order completion: chunk 2 (ledgers 205-250) lands first, chunk 1
	// (110-190) commits last.
	if err := store.PersistLedgers(ctx, "relay_parity_chunk_200", "event_tail", 299, chunk2); err != nil {
		t.Fatalf("chunk 2 persist: %v", err)
	}
	if err := store.PersistLedgers(ctx, "relay_parity_chunk_100", "event_tail", 199, chunk1); err != nil {
		t.Fatalf("chunk 1 persist: %v", err)
	}

	var priceLedger int64
	var price string
	if err := pool.QueryRow(ctx, `SELECT price_ledger, price_usd::text FROM assets WHERE contract_id = 'CASSET'`).Scan(&priceLedger, &price); err != nil {
		t.Fatalf("read asset price: %v", err)
	}
	if priceLedger != 250 {
		t.Errorf("assets.price_ledger = %d (price %s), want 250 — the price must equal the highest-ledger value, not the last commit's", priceLedger, price)
	}

	var status string
	var discovered int64
	if err := pool.QueryRow(ctx, `SELECT status::text, discovered_at_ledger FROM contracts WHERE address = 'CPOOL'`).Scan(&status, &discovered); err != nil {
		t.Fatalf("read contract: %v", err)
	}
	if status != "frozen" {
		t.Errorf("contracts.status = %q, want the highest-ledger write's \"frozen\"", status)
	}
	if discovered != 110 {
		t.Errorf("contracts.discovered_at_ledger = %d, want the first-seen 110", discovered)
	}

	var lastSync int64
	if err := pool.QueryRow(ctx, `SELECT last_sync_ledger FROM adapter_health WHERE adapter_id = 'blend'`).Scan(&lastSync); err != nil {
		t.Fatalf("read adapter health: %v", err)
	}
	if lastSync != 250 {
		t.Errorf("adapter_health.last_sync_ledger = %d, want 250", lastSync)
	}

	// Digest parity restricted to the C2 current-state tables — the snapshot
	// tables' commit-order behavior is C1's concern, pinned above.
	got := chunkParityDigest(t, ctx, pool)
	for _, table := range []string{"assets", "contracts", "adapter_health"} {
		if got[table] != serial[table] {
			t.Errorf("c2-out-of-order: table %s diverged from the serial fold (digest %s != %s)", table, got[table], serial[table])
		}
	}
}

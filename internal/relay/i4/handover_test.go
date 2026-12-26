package i4

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// The handover property: a relay folding a ledger window in ONE cold pass from
// the deploy floor produces gold byte-identical to a relay that folds partway,
// retires, and a NEW relay instance that resumes from the gold cursor and
// finishes. Cold-from-pin ≡ fold-with-handover — the operational story of relay
// replacement (spin up a new relay, retire the old, everything computationally
// identical).
//
// The window is contiguous, with four state-bearing ledgers and no-op ledgers
// between them. K is mid-window so every state class crosses the handover:
//
//	floor      — the committed synthetic floor: oracle instance (asset->index
//	             map, decimals) + oracle PRICES + pool Config/ResList/ResConfig
//	             + ResData + positions. All config-class state is written HERE
//	             and never re-emitted, so everything after floor depends on carry.
//	floor+50   — an activity ledger (ResData + positions, NO config, NO prices),
//	             values identical to floor: exercises the change-only dedupe.
//	floor+60=K — the oracle price of the cross-asset wallet's first reserve is
//	             EVICTED (State+Removed on the temporary entry): the tombstone
//	             crosses the handover — the resuming relay must not resurrect the
//	             price from its reload.
//	floor+100  — an activity ledger with every wallet's token balances scaled ×2:
//	             new position AND summary rows are due here, and their valuation
//	             resolves ONLY from carried state (prices from floor; no set_price
//	             after floor). This ledger folds AFTER the handover.
//
// Each ledger carries one synthetic routed event so the live replay's Transform
// actually materializes gold from the folded state (the committed fixture is
// state-only and would otherwise write no snapshots).
//
// State classes crossing K: the oracle asset->index map + decimals, the oracle
// prices (minus the evicted one — as a reload-skipped tombstone), the pool
// config (oracle binding / status / take rate), and the per-reserve configs
// (factors, caps, rate params). Positions and ResData cross as DATA — the post-K
// ledger rewrites them, which is Blend's real shape (every interaction rewrites
// the full entry) — so the resume path being pinned is exactly the config-reload
// contract.

// handoverWindow is the assembled fixture plus its shape.
type handoverWindow struct {
	Bronze         []BronzeLedger
	Floor          int64
	K              int64
	End            int64
	PoolContract   string
	OracleContract string
}

// buildHandoverBronze assembles the 4-ledger handover window from the frozen
// synth-bronze inputs. Pure function of the frozen inputs — byte-identical
// across runs, like the committed fixture itself.
func buildHandoverBronze(t *testing.T) handoverWindow {
	t.Helper()

	layout, err := loadOracleLayout(oracleLayoutPath)
	if err != nil {
		t.Fatalf("load oracle layout: %v", err)
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}
	floorBronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble floor bronze: %v", err)
	}

	assetIndex := map[string]int64{}
	for i, asset := range layout.IndexToAsset {
		assetIndex[asset] = int64(i)
	}

	floor := floorBronze.LedgerSeq
	activitySeq := floor + 50
	evictionSeq := floor + 60 // K: the handover point
	perturbedSeq := floor + 100

	// floor+50: same values as floor — the change-only writers dedupe it.
	activityMeta := buildActivityLedger(t, layout, gt, assetIndex, activitySeq, false)

	// floor+60 (K): evict the cross-asset wallet's first-reserve price entry.
	evictionMeta := buildPriceEvictionLedger(t, layout, gt, assetIndex, evictionSeq)

	// floor+100: every wallet's balances scale ×2 — new valued rows are due, and
	// they can only value from carried state.
	perturbed := scaleGroundTruthTokens(t, gt, 2)
	perturbedMeta := buildActivityLedger(t, layout, perturbed, assetIndex, perturbedSeq, false)

	mkLedger := func(seq int64, rawMeta []byte, withEvent bool) BronzeLedger {
		ledger := BronzeLedger{
			LedgerSeq:  seq,
			LedgerHash: fmt.Sprintf("i4-handover-%d", seq),
			CloseTime:  time.Unix(1_700_000_000+seq, 0).UTC(),
			RawMetaB64: base64.StdEncoding.EncodeToString(rawMeta),
		}
		if withEvent {
			ledger.Events = []BronzeEvent{{
				TxHash:     fmt.Sprintf("i4-handover-evt-%d", seq),
				EventIndex: 0,
				ContractID: floorBronze.PoolContract,
				Topic:      "i4_synthetic",
				Raw:        []byte("i4-handover"),
			}}
		}
		return ledger
	}

	floorLedger := mkLedger(floor, floorBronze.RawMeta, true)
	// The floor row rides the same synthetic close-time axis as the rest of the
	// window. It previously overrode the axis with the frozen fixture's REAL
	// chain close time, making the window non-monotone (a 2026 stamp followed
	// by 2023 stamps) — impossible on-chain, and rejected by the committed
	// close-time freshness anchor (V1-09 D-05), which requires exactly the
	// monotonicity this fixture faked away. The fold's own close time comes
	// from the close-meta either way, so fold semantics are unchanged.
	special := map[int64]BronzeLedger{
		floor:        floorLedger,
		activitySeq:  mkLedger(activitySeq, activityMeta, true),
		evictionSeq:  mkLedger(evictionSeq, evictionMeta, true),
		perturbedSeq: mkLedger(perturbedSeq, perturbedMeta, true),
	}
	bronze := make([]BronzeLedger, 0, perturbedSeq-floor+1)
	for seq := floor; seq <= perturbedSeq; seq++ {
		if ledger, ok := special[seq]; ok {
			bronze = append(bronze, ledger)
			continue
		}
		meta, err := wrapInCloseMeta(nil, seq, 1_700_000_000+seq)
		if err != nil {
			t.Fatalf("build no-op close meta %d: %v", seq, err)
		}
		raw, err := meta.MarshalBinary()
		if err != nil {
			t.Fatalf("marshal no-op close meta %d: %v", seq, err)
		}
		bronze = append(bronze, mkLedger(seq, raw, false))
	}

	return handoverWindow{
		Bronze:         bronze,
		Floor:          floor,
		K:              evictionSeq,
		End:            perturbedSeq,
		PoolContract:   floorBronze.PoolContract,
		OracleContract: floorBronze.OracleContract,
	}
}

// buildPriceEvictionLedger assembles a close-meta whose only contract_data
// change is the removal of one temporary oracle price entry (the cross-asset
// wallet's first reserve), as State+Removed — the shape the change reader folds
// into a dead entry and the adapter tombstones in its price config.
func buildPriceEvictionLedger(t *testing.T, layout *oracleLayout, gt *groundTruthFile, assetIndex map[string]int64, ledgerSeq int64) []byte {
	t.Helper()

	oracleAddr, err := contractScAddress(layout.OracleContract)
	if err != nil {
		t.Fatalf("oracle address: %v", err)
	}

	// Evict an asset the cross-asset (debt) wallet does NOT hold: the tombstone
	// still crosses the handover (reload must skip it; wallets holding the asset
	// are suppressed identically in both scenarios), while the debt wallet's
	// health factor stays resolvable post-K — the sharp carried-price signal the
	// bite guard requires.
	jasonHeld := map[int64]struct{}{}
	for _, w := range gt.Wallets {
		if w.Address != jasonAddress {
			continue
		}
		for _, r := range w.Reserves {
			if idx, ok := assetIndex[r.AssetID]; ok {
				jasonHeld[idx] = struct{}{}
			}
		}
	}
	evictIdx := int64(-1)
	for _, asset := range layout.Assets {
		if _, held := jasonHeld[asset.AssetIndex]; !held {
			evictIdx = asset.AssetIndex
			break
		}
	}
	if evictIdx < 0 {
		t.Fatal("every layout asset is held by the cross-asset wallet; no evictable price")
	}

	var changes xdr.LedgerEntryChanges
	found := false
	for _, asset := range layout.Assets {
		if asset.AssetIndex != evictIdx {
			continue
		}
		key, err := scValFromBase64(asset.StoredKeyXDRB64)
		if err != nil {
			t.Fatalf("evicted price key %s: %v", asset.AssetID, err)
		}
		val, err := scValFromBase64(asset.StoredValXDRB64)
		if err != nil {
			t.Fatalf("evicted price value %s: %v", asset.AssetID, err)
		}
		entry := contractDataEntry(oracleAddr, key, val, xdr.ContractDataDurabilityTemporary)
		changes = append(changes, stateChange(entry), removedContractDataChange(oracleAddr, key, xdr.ContractDataDurabilityTemporary))
		found = true
	}
	if !found {
		t.Fatalf("no oracle layout asset at index %d to evict", evictIdx)
	}

	lcm, err := wrapInCloseMeta(changes, ledgerSeq, 1_700_000_000+ledgerSeq)
	if err != nil {
		t.Fatalf("wrap eviction close meta: %v", err)
	}
	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal eviction close meta: %v", err)
	}
	return raw
}

func stateChange(entry xdr.ContractDataEntry) xdr.LedgerEntryChange {
	led := xdr.LedgerEntry{
		LastModifiedLedgerSeq: 1,
		Data: xdr.LedgerEntryData{
			Type:         xdr.LedgerEntryTypeContractData,
			ContractData: &entry,
		},
	}
	return xdr.LedgerEntryChange{
		Type:  xdr.LedgerEntryChangeTypeLedgerEntryState,
		State: &led,
	}
}

func removedContractDataChange(contract xdr.ScAddress, key xdr.ScVal, durability xdr.ContractDataDurability) xdr.LedgerEntryChange {
	return xdr.LedgerEntryChange{
		Type: xdr.LedgerEntryChangeTypeLedgerEntryRemoved,
		Removed: &xdr.LedgerKey{
			Type: xdr.LedgerEntryTypeContractData,
			ContractData: &xdr.LedgerKeyContractData{
				Contract:   contract,
				Key:        key,
				Durability: durability,
			},
		},
	}
}

// scaleGroundTruthTokens deep-copies the ground truth and multiplies every
// wallet's raw b/d token balances by factor — a deterministic perturbation that
// forces new position/summary rows without touching rates or config.
func scaleGroundTruthTokens(t *testing.T, gt *groundTruthFile, factor int64) *groundTruthFile {
	t.Helper()
	raw, err := json.Marshal(gt)
	if err != nil {
		t.Fatalf("marshal ground truth: %v", err)
	}
	var out groundTruthFile
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal ground truth copy: %v", err)
	}
	mul := big.NewInt(factor)
	scale := func(s string) string {
		if s == "" {
			return s
		}
		n, ok := new(big.Int).SetString(s, 10)
		if !ok {
			t.Fatalf("unparseable raw token amount %q", s)
		}
		return new(big.Int).Mul(n, mul).String()
	}
	for wi := range out.Wallets {
		for ri := range out.Wallets[wi].Reserves {
			out.Wallets[wi].Reserves[ri].BTokensRaw = scale(out.Wallets[wi].Reserves[ri].BTokensRaw)
			out.Wallets[wi].Reserves[ri].DTokensRaw = scale(out.Wallets[wi].Reserves[ri].DTokensRaw)
		}
	}
	return &out
}

// runHandoverScenario drives the property against two prepared databases:
//
//	Y (one-pass):  a single relay folds [floor..end] cold from the pin.
//	X (handover):  relay 1 folds [floor..K] and returns (retirement);
//	               relay 2 — a FRESH instance, same config — is started with NO
//	               start ledger, so it takes the REAL resume path (gold cursor
//	               read + complete fold-checkpoint restore) and folds (K..end].
//
// It asserts X ≡ Y with the harness comparator (counts + exact decimal sums +
// content hashes per entity), plus two bite guards: post-K valued rows exist
// (the leg cannot pass on empty gold) and both cursors sit at end.
func runHandoverScenario(ctx context.Context, t *testing.T, w handoverWindow, xDSN, yDSN string, xPool, yPool *pgxpool.Pool) {
	t.Helper()

	ownedIDs := []string{w.PoolContract, w.OracleContract}

	// Y: cold one-pass from the pin.
	if err := runRelayReplay(ctx, replayRun{
		Versions: cvtest.Allowlist(),
		DSN:      yDSN, NetworkPassphrase: networkPassphrase(), CursorName: "relay_blend_i4",
		ContractIDs: ownedIDs, StartLedger: w.Floor, EndLedger: w.End,
	}); err != nil {
		t.Fatalf("one-pass relay [%d..%d]: %v", w.Floor, w.End, err)
	}

	// X: fold to K, retire, and let a fresh instance resume from the cursor.
	if err := runRelayReplay(ctx, replayRun{
		Versions: cvtest.Allowlist(),
		DSN:      xDSN, NetworkPassphrase: networkPassphrase(), CursorName: "relay_blend_i4",
		ContractIDs: ownedIDs, StartLedger: w.Floor, EndLedger: w.K,
	}); err != nil {
		t.Fatalf("relay 1 [%d..%d]: %v", w.Floor, w.K, err)
	}
	var checkpointJSON []byte
	if err := xPool.QueryRow(ctx, `
		SELECT state_json
		FROM relay_fold_checkpoints
		WHERE cursor_name = 'relay_blend_i4' AND adapter_id = 'blend' AND ledger = $1
	`, w.K).Scan(&checkpointJSON); err != nil {
		t.Fatalf("read handover fold checkpoint at K=%d: %v", w.K, err)
	}
	var checkpointShape map[string]json.RawMessage
	if err := json.Unmarshal(checkpointJSON, &checkpointShape); err != nil {
		t.Fatalf("decode handover fold checkpoint: %v", err)
	}
	for _, field := range []string{"Pools", "Users", "Backstops", "PendingUserPositions", "Oracles", "PriceFeeds", "OracleAggregators", "Assets"} {
		if _, ok := checkpointShape[field]; !ok {
			t.Fatalf("handover fold checkpoint omitted complete-state field %s", field)
		}
	}
	if err := runRelayReplay(ctx, replayRun{
		Versions: cvtest.Allowlist(),
		DSN:      xDSN, NetworkPassphrase: networkPassphrase(), CursorName: "relay_blend_i4",
		ContractIDs: ownedIDs, StartLedger: 0 /* RESUME FROM CURSOR — the real path */, EndLedger: w.End,
	}); err != nil {
		t.Fatalf("relay 2 resume [cursor..%d]: %v", w.End, err)
	}

	// Bite guard: the window must produce valued gold AFTER the handover point,
	// and that gold must depend on carried state (its valuation has no same-ledger
	// price source). Without this the equivalence could pass vacuously.
	var postKPositions, postKSummaries int
	if err := yPool.QueryRow(ctx, `SELECT count(*) FROM blend_position_snapshots WHERE ledger > $1`, w.K).Scan(&postKPositions); err != nil {
		t.Fatalf("count post-K positions: %v", err)
	}
	if err := yPool.QueryRow(ctx, `SELECT count(*) FROM position_summary_snapshots WHERE ledger > $1 AND health_factor IS NOT NULL`, w.K).Scan(&postKSummaries); err != nil {
		t.Fatalf("count post-K summaries: %v", err)
	}
	if postKPositions == 0 || postKSummaries == 0 {
		t.Fatalf("bite guard: the one-pass run wrote no valued gold after K=%d (positions=%d, valued summaries=%d) — the handover leg would be vacuous",
			w.K, postKPositions, postKSummaries)
	}

	for label, pool := range map[string]*pgxpool.Pool{"one-pass": yPool, "handover": xPool} {
		var cursor int64
		if err := pool.QueryRow(ctx, `SELECT ledger FROM cursors WHERE name = 'relay_blend_i4'`).Scan(&cursor); err != nil {
			t.Fatalf("read %s cursor: %v", label, err)
		}
		if cursor != w.End {
			t.Fatalf("%s cursor at %d, want %d", label, cursor, w.End)
		}
	}

	// The property: gold X ≡ gold Y, byte-identical per entity.
	ySnap, err := captureGold(ctx, yPool, w.Floor, w.End)
	if err != nil {
		t.Fatalf("capture one-pass gold: %v", err)
	}
	xSnap, err := captureGold(ctx, xPool, w.Floor, w.End)
	if err != nil {
		t.Fatalf("capture handover gold: %v", err)
	}
	if err := assertByteIdentical(ySnap, xSnap); err != nil {
		t.Fatalf("cold-from-pin ≢ fold-with-handover: %v", err)
	}
	t.Logf("handover equivalence held: floor=%d K=%d end=%d, %d post-K position rows, %d post-K valued summaries",
		w.Floor, w.K, w.End, postKPositions, postKSummaries)
}

// TestI4_HandoverEquivalence is the docker-harness leg: two shared-nothing
// containerized nodes, one-pass vs fold-with-handover, compared with the
// harness's own comparator. Runs under the standard RELAY_I4_DOCKER=1
// invocation (make test-i4).
func TestI4_HandoverEquivalence(t *testing.T) {
	if os.Getenv("RELAY_I4_DOCKER") == "" {
		t.Skip("RELAY_I4_DOCKER not set; skipping the I4 docker harness (operator/make test-i4 invoked, no CI — D-02)")
	}
	if !dockerAvailable() {
		t.Skip("docker not available; skipping the I4 harness")
	}

	w := withHandoverPoolInstance(t, buildHandoverBronze(t))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	h, err := NewHarness(ctx, HarnessConfig{
		Versions:          cvtest.Allowlist(),
		Image:             TimescaleImage,
		Replicas:          1,
		StartLedger:       w.Floor,
		EndLedger:         w.End,
		NetworkPassphrase: networkPassphrase(),
		PoolContractIDs:   []string{w.PoolContract, w.OracleContract},
		Bronze:            w.Bronze,
	})
	if err != nil {
		t.Fatalf("stand up handover harness: %v", err)
	}
	t.Cleanup(h.Teardown)

	runHandoverScenario(ctx, t, w, h.ReplicaDSNs()[0], h.ReferenceDSN(), h.ReplicaPools()[0], h.ReferencePool())
}

// TestHandoverEquivalence_DBTier is the lighter, non-docker leg of the same
// property: it provisions two private databases on the operator's test server
// (RELAY_TEST_DATABASE_URL — the standard DB-backed tier) and runs the exact
// same scenario, so the guarantee is pinned even where docker is unavailable.
func TestHandoverEquivalence_DBTier(t *testing.T) {
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed handover test")
	}

	w := withHandoverPoolInstance(t, buildHandoverBronze(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	xDSN, xPool := provisionHandoverDB(ctx, t, dsn, "i4_handover_x", w.Bronze)
	yDSN, yPool := provisionHandoverDB(ctx, t, dsn, "i4_handover_y", w.Bronze)

	runHandoverScenario(ctx, t, w, xDSN, yDSN, xPool, yPool)
}

// provisionHandoverDB drops and recreates a private database on the test server
// (isolated from the store tests' database — parallel packages migrating one
// database race on the type catalog) and prepares it exactly like a harness
// node: bronze schema, gold migrations, seeded fixture.
func provisionHandoverDB(ctx context.Context, t *testing.T, adminDSN, name string, bronze []BronzeLedger) (string, *pgxpool.Pool) {
	t.Helper()

	admin, err := pgxpool.New(ctx, adminDSN)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+name); err != nil {
		t.Fatalf("drop %s: %v", name, err)
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+name); err != nil {
		t.Fatalf("create %s: %v", name, err)
	}

	cfg, err := pgxpool.ParseConfig(adminDSN)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open %s pool: %v", name, err)
	}
	t.Cleanup(pool.Close)

	if err := prepareDatabase(ctx, pool, bronze); err != nil {
		t.Fatalf("prepare %s: %v", name, err)
	}
	return handoverDSN(adminDSN, name), pool
}

// handoverDSN swaps the database name in a postgres URL DSN.
func handoverDSN(adminDSN, database string) string {
	cfg, err := pgxpool.ParseConfig(adminDSN)
	if err != nil {
		return adminDSN
	}
	cfg.ConnConfig.Database = database
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
		cfg.ConnConfig.User, cfg.ConnConfig.Password, cfg.ConnConfig.Host, cfg.ConnConfig.Port, database)
}

// withHandoverPoolInstance adds the pool's instance write to the window's
// floor ledger (see withPoolInstance), leaving the builder — and the event
// fixture derived from it — unchanged.
func withHandoverPoolInstance(t *testing.T, w handoverWindow) handoverWindow {
	t.Helper()
	out := w
	out.Bronze = append([]BronzeLedger(nil), w.Bronze...)
	for i, l := range out.Bronze {
		if l.LedgerSeq != w.Floor {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(l.RawMetaB64)
		if err != nil {
			t.Fatal(err)
		}
		out.Bronze[i].RawMetaB64 = base64.StdEncoding.EncodeToString(withPoolInstance(t, raw, w.PoolContract, cvtest.FixtureBuild))
	}
	return out
}

package i4

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestI4_DeterminismAndConformance is the determinism/conformance harness: over the
// frozen synthetic bronze ledger it (1) runs a reference relay in mode:replay TWICE
// and (2) runs N shared-nothing replicas, asserting byte-identical / union-equal
// gold — proving the live replay binary ingests and folds the fixture without
// diverging — and then (3) turns the correctness leg green.
//
// The synthetic bronze is state-only (contract_data changes, no contract events),
// and the live processBundle only runs the adapter Transform for an adapter that has
// routed events this ledger, so the replay legs above advance state but emit no gold
// for this fixture. The correctness leg therefore drives the projector + Transform
// path directly (the exact fold Plan I proved reproduces gold from the synthetic
// bronze), persists the folded gold into the reference DB, re-checks determinism over
// that POPULATED gold (a re-fold must be byte-identical), and asserts the gold
// reproduces the per-wallet ground truth within tolerance.
//
// The whole test is gated on docker + a bronze fixture and skips cleanly when
// absent, so the default `go test ./...` / `make test` stay fast and DB-free; it
// runs for real only when an operator provisions the env (no new CI).
func TestI4_DeterminismAndConformance(t *testing.T) {
	settings := requireI4Harness(t)

	gt, err := LoadGroundTruth()
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	h, err := NewHarness(ctx, HarnessConfig{
		Versions:          cvtest.Allowlist(),
		Image:             TimescaleImage,
		Replicas:          settings.replicas,
		StartLedger:       settings.start,
		EndLedger:         settings.end,
		NetworkPassphrase: networkPassphrase(),
		PoolContractIDs:   []string{gt.Meta.PoolContract},
		Bronze:            settings.bronze,
	})
	if err != nil {
		t.Fatalf("stand up I4 harness: %v", err)
	}
	t.Cleanup(h.Teardown)

	// Leg 1: reference run twice into the same gold DB -> byte-identical.
	if err := h.RunReference(ctx); err != nil {
		t.Fatalf("reference replay run 1: %v", err)
	}
	afterRun1, err := captureGold(ctx, h.ReferencePool(), settings.start, settings.end)
	if err != nil {
		t.Fatalf("capture reference gold after run 1: %v", err)
	}
	if err := h.RunReference(ctx); err != nil {
		t.Fatalf("reference replay run 2: %v", err)
	}
	afterRun2, err := captureGold(ctx, h.ReferencePool(), settings.start, settings.end)
	if err != nil {
		t.Fatalf("capture reference gold after run 2: %v", err)
	}
	if err := assertByteIdentical(afterRun1, afterRun2); err != nil {
		t.Fatalf("reference run-twice not byte-identical (idempotency/sweep leg): %v", err)
	}

	// Leg 2: N replicas each replay the same range -> union == reference.
	if err := h.RunReplicas(ctx); err != nil {
		t.Fatalf("replica replays: %v", err)
	}
	replicaPools := h.ReplicaPools()
	testSnaps := make([]*goldSnapshot, 0, len(replicaPools))
	for i, pool := range replicaPools {
		snap, err := captureGold(ctx, pool, settings.start, settings.end)
		if err != nil {
			t.Fatalf("capture replica %d gold: %v", i, err)
		}
		testSnaps = append(testSnaps, snap)
	}
	if err := assertUnionEqualsReference(testSnaps, afterRun2); err != nil {
		t.Fatalf("N-way union != reference: %v", err)
	}

	// Leg 3: the correctness leg.
	if settings.determinismOnly {
		t.Log("RELAY_I4_DETERMINISM_ONLY set: validated the determinism + union legs " +
			"only; the correctness leg folds the bronze fixture to gold and is skipped")
		return
	}

	// The state-only fixture emits no gold through the event-routed replay, so fold
	// it through the projector + Transform path directly and persist into the
	// reference gold DB.
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble synthetic bronze: %v", err)
	}
	if err := foldAndPersist(ctx, h.ReferencePool(), bronze); err != nil {
		t.Fatalf("fold synthetic bronze to gold (run 1): %v", err)
	}
	goldRun1, err := captureGold(ctx, h.ReferencePool(), settings.start, settings.end)
	if err != nil {
		t.Fatalf("capture folded gold after run 1: %v", err)
	}
	// Re-folding the same ledger must be byte-identical: the change-only writer
	// overwrites in place via ON CONFLICT and the scoped orphan-sweep only touches
	// this ledger, so a re-fold reproduces exactly the same gold. This is the real
	// determinism check over POPULATED gold (the replay legs above are byte-identical
	// over the empty gold a state-only fixture yields).
	if err := foldAndPersist(ctx, h.ReferencePool(), bronze); err != nil {
		t.Fatalf("fold synthetic bronze to gold (run 2): %v", err)
	}
	goldRun2, err := captureGold(ctx, h.ReferencePool(), settings.start, settings.end)
	if err != nil {
		t.Fatalf("capture folded gold after run 2: %v", err)
	}
	if err := assertByteIdentical(goldRun1, goldRun2); err != nil {
		t.Fatalf("re-folding the synthetic bronze was not byte-identical (idempotency/sweep): %v", err)
	}

	// Correctness: the folded gold reproduces the per-wallet ground truth (raw state
	// plus the valuation/health metrics within tolerance, including the cross-asset
	// wallet). Log the per-wallet health-factor parity first so a -v run shows the
	// correctness leg executed and by how much each wallet matched.
	logWalletHealthParity(ctx, t, h.ReferencePool(), gt)
	if err := assertOracleMatchesGold(ctx, h.ReferencePool(), gt); err != nil {
		t.Fatalf("reference gold diverged from the ground truth: %v", err)
	}
}

// logWalletHealthParity prints the folded-vs-expected health factor per wallet from
// the current summary view. It is purely informational (the assertion is
// assertOracleMatchesGold) but makes a -v run show the correctness leg ran and which
// wallets — including the cross-asset one — reproduced the ground truth.
func logWalletHealthParity(ctx context.Context, t *testing.T, pool *pgxpool.Pool, gt *groundTruthFile) {
	t.Helper()
	t.Logf("correctness leg @ ledger %d — %-7s %-8s %-24s %-24s", gt.Meta.LedgerSeq, "wallet", "x-asset", "folded_hf", "expected_hf")
	for _, w := range gt.Wallets {
		var hf string
		err := pool.QueryRow(ctx, `
			SELECT COALESCE(health_factor::text, '<null>')
			FROM position_summary_snapshots_current
			WHERE protocol = 'blend' AND address = $1
		`, w.Address).Scan(&hf)
		if err != nil {
			hf = "<no row: " + err.Error() + ">"
		}
		t.Logf("  %-7s %-8v %-24s %-24s", w.Name, w.CrossAsset, hf, w.ExpectedHealthFactor)
	}
}

// foldAndPersist folds the synthetic bronze through the exact relay path — project
// the contract_data changes to typed Blend state, then Transform that state to gold —
// and persists the result into one gold DB through the same store the live relay
// writes with. The pool and oracle are both registered as owned so the oracle's
// price entries reach the decoder, which is what the live registry does once it
// discovers the pool's oracle binding. Driving Transform directly is required
// because the fixture carries no contract events, so the event-routed replay path
// never calls Transform for it.
func foldAndPersist(ctx context.Context, pool *pgxpool.Pool, bronze *SyntheticBronze) error {
	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	if err != nil {
		return fmt.Errorf("new blend adapter: %w", err)
	}
	adapter.RegisterContracts(bronze.PoolContract, bronze.OracleContract)

	projector := mustProjector(adapter, networkPassphrase())
	ledgerState, configRecords, err := projector.ProjectWithConfig(seededFixturePool(bronze.PoolContract), bronze.RawMeta, bronze.LedgerSeq)
	if err != nil {
		return fmt.Errorf("project synthetic bronze: %w", err)
	}
	output, err := adapter.Transform(bindings.TransformInput{
		LedgerSeq: bronze.LedgerSeq,
		State:     ledgerState,
	})
	if err != nil {
		return fmt.Errorf("transform folded state: %w", err)
	}

	var schemas []bindings.ConfigTableSchema
	if cs, ok := projector.ConfigStateful(); ok {
		schemas = cs.ConfigSchema()
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: pool, Mode: orion.WriteReprojectWithSweep, ConfigSchemas: schemas})
	if err != nil {
		return fmt.Errorf("build gold writer: %w", err)
	}
	closeTime := time.Unix(bronze.CloseTimeUnix, 0).UTC()
	write := orion.AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Version:   "v1",
		Output:    output,
	}
	return store.PersistLedger(ctx, "relay_blend_i4", "event_backfill", bronze.LedgerSeq, closeTime, []orion.AdapterLedgerWrite{write}, nil, configRecords)
}

type i4Settings struct {
	replicas        int
	start           int64
	end             int64
	bronze          []BronzeLedger
	determinismOnly bool
}

// requireI4Harness gates the harness: it needs docker AND a bronze fixture. The
// fixture defaults to the committed synthetic bronze (a deterministic in-repo
// reconstruction of the pinned Blend ledger) and stays a single config knob so it
// can be overridden without a code change. Without docker or the fixture the test
// skips cleanly rather than fabricating data.
func requireI4Harness(t *testing.T) i4Settings {
	t.Helper()
	if os.Getenv("RELAY_I4_DOCKER") == "" {
		t.Skip("RELAY_I4_DOCKER not set; skipping the I4 docker harness (operator/make test-i4 invoked, no CI — D-02)")
	}
	if !dockerAvailable() {
		t.Skip("docker not available; skipping the I4 harness")
	}

	bronzePath := os.Getenv("RELAY_I4_BRONZE")
	if bronzePath == "" {
		bronzePath = filepath.Join("testdata", "bronze_synthetic_v2.json")
	}
	bronze, ok := loadBronzeFixture(t, bronzePath)
	if !ok || len(bronze) == 0 {
		t.Skipf("no bronze fixture at %s; the committed synthetic bronze is the default "+
			"replay range — skipping", bronzePath)
	}

	start, end := bronzeRange(bronze)
	if v := os.Getenv("RELAY_I4_START"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			start = n
		}
	}
	if v := os.Getenv("RELAY_I4_END"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			end = n
		}
	}

	replicas := 2
	if v := os.Getenv("RELAY_I4_REPLICAS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			replicas = n
		}
	}

	return i4Settings{
		replicas:        replicas,
		start:           start,
		end:             end,
		bronze:          bronze,
		determinismOnly: os.Getenv("RELAY_I4_DETERMINISM_ONLY") != "",
	}
}

func dockerAvailable() bool {
	return exec.Command("docker", "info").Run() == nil
}

type bronzeFixtureEntry struct {
	LedgerSeq     int64                `json:"ledger_seq"`
	LedgerHash    string               `json:"ledger_hash"`
	CloseTimeUnix int64                `json:"close_time_unix"`
	RawMetaB64    string               `json:"raw_meta_b64"`
	Events        []bronzeFixtureEvent `json:"events,omitempty"`
}

// bronzeFixtureEvent is one routed contract event in a fixture ledger: the raw
// event bytes travel base64-encoded (encoding/json's []byte form).
type bronzeFixtureEvent struct {
	TxHash     string `json:"tx_hash"`
	EventIndex int    `json:"event_index"`
	ContractID string `json:"contract_id"`
	Topic      string `json:"topic"`
	Raw        []byte `json:"raw_b64"`
}

func (e bronzeFixtureEntry) toBronzeLedger() BronzeLedger {
	led := BronzeLedger{
		LedgerSeq:  e.LedgerSeq,
		LedgerHash: e.LedgerHash,
		RawMetaB64: e.RawMetaB64,
	}
	if e.CloseTimeUnix > 0 {
		led.CloseTime = time.Unix(e.CloseTimeUnix, 0).UTC()
	}
	for _, evt := range e.Events {
		led.Events = append(led.Events, BronzeEvent{
			TxHash:     evt.TxHash,
			EventIndex: evt.EventIndex,
			ContractID: evt.ContractID,
			Topic:      evt.Topic,
			Raw:        evt.Raw,
		})
	}
	return led
}

func loadBronzeFixture(t *testing.T, path string) ([]BronzeLedger, bool) {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, false
	}
	var entries []bronzeFixtureEntry
	if err := json.Unmarshal(b, &entries); err != nil {
		t.Fatalf("parse bronze fixture %s: %v", path, err)
	}
	out := make([]BronzeLedger, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.toBronzeLedger())
	}
	return out, true
}

func bronzeRange(bronze []BronzeLedger) (start, end int64) {
	for i, led := range bronze {
		if i == 0 || led.LedgerSeq < start {
			start = led.LedgerSeq
		}
		if i == 0 || led.LedgerSeq > end {
			end = led.LedgerSeq
		}
	}
	return start, end
}

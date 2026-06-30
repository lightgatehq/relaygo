package i4

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// TestI4_DeterminismAndConformance is the determinism/conformance harness: over a
// fixed bronze range it (1) runs a reference relay in mode:replay TWICE into the
// same gold DB and asserts byte-identical (folding in the idempotency /
// already-stored-guard / orphan-sweep checks, with no separate middle tier),
// (2) runs N shared-nothing replicas and asserts union(replicas) == reference per
// entity (counts + decimal sums + content hash), and (3) asserts the reference
// gold equals the frozen oracle on raw state (no derived valuation — that is
// deferred).
//
// The whole test is gated on docker + a bronze fixture and skips cleanly when
// absent, so the default `go test ./...` / `make test` stay fast and DB-free; it
// runs for real only when an operator provisions the env (no new CI).
func TestI4_DeterminismAndConformance(t *testing.T) {
	settings := requireI4Harness(t)

	oracle, err := LoadOracle()
	if err != nil {
		t.Fatalf("load frozen oracle: %v", err)
	}
	passphrase := oracle.Meta.NetworkPassphrase
	if passphrase == "" {
		t.Fatal("frozen oracle missing network_passphrase")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	h, err := NewHarness(ctx, HarnessConfig{
		Image:             TimescaleImage,
		Replicas:          settings.replicas,
		StartLedger:       settings.start,
		EndLedger:         settings.end,
		NetworkPassphrase: passphrase,
		PoolContractIDs:   []string{oracle.Meta.PoolID},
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

	// Leg 3: reference gold matches the frozen oracle raw state.
	if settings.determinismOnly {
		t.Log("RELAY_I4_DETERMINISM_ONLY set: validated the determinism + union legs " +
			"only; the correctness leg folds the bronze fixture to gold and is skipped")
		return
	}
	gt, err := LoadGroundTruth()
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}
	if err := assertOracleMatchesGold(ctx, h.ReferencePool(), gt); err != nil {
		t.Fatalf("reference gold diverged from the ground truth: %v", err)
	}
}

type i4Settings struct {
	replicas        int
	start           int64
	end             int64
	bronze          []BronzeLedger
	determinismOnly bool
}

// requireI4Harness gates the harness: it needs docker AND a bronze fixture. The
// bronze fixture is operator-provided (a real testnet capture of the frozen
// oracle's range, kept a single config knob so it can be re-pinned without a code
// change), so without it there is nothing to replay and the test skips cleanly
// rather than fabricating data.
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
		bronzePath = filepath.Join("testdata", "bronze_oracle_testnet_v2.json")
	}
	bronze, ok := loadBronzeFixture(t, bronzePath)
	if !ok || len(bronze) == 0 {
		t.Skipf("no bronze fixture at %s; the I4 replay range is operator-provided "+
			"(real testnet capture of the frozen oracle's range) — skipping", bronzePath)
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
	LedgerSeq     int64  `json:"ledger_seq"`
	LedgerHash    string `json:"ledger_hash"`
	CloseTimeUnix int64  `json:"close_time_unix"`
	RawMetaB64    string `json:"raw_meta_b64"`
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
		led := BronzeLedger{
			LedgerSeq:  e.LedgerSeq,
			LedgerHash: e.LedgerHash,
			RawMetaB64: e.RawMetaB64,
		}
		if e.CloseTimeUnix > 0 {
			led.CloseTime = time.Unix(e.CloseTimeUnix, 0).UTC()
		}
		out = append(out, led)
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

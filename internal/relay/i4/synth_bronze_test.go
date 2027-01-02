package i4

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/shopspring/decimal"
	"github.com/stellar/go-stellar-sdk/xdr"

	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
)

// The two frozen inputs the synthetic bronze is assembled from. Paths are
// relative to this package directory.
const (
	groundTruthPath  = "../../../testdata/testnet_ground_truth.json"
	syntheticOutPath = "testdata/bronze_synthetic_v2.json"
)

// oracleLayoutPath is the captured oracle storage layout the synthetic bronze is
// assembled from. It is the embedded fixture exported by the blend adapter module
// (blend.OracleStoredLayoutFixture) — the single source — materialized to a temp
// file in TestMain so the file-based assembler reads it with no cross-repo path.
var oracleLayoutPath string

// TestMain writes the module's embedded oracle-layout fixture to a temp file and
// points oracleLayoutPath at it, so every i4 test folds from the same in-module
// bytes without reaching across repos.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "i4-oracle-layout")
	if err != nil {
		fmt.Fprintf(os.Stderr, "i4: temp dir for oracle layout fixture: %v\n", err)
		os.Exit(1)
	}
	oracleLayoutPath = filepath.Join(dir, "oracle_stored_layout.json")
	if err := os.WriteFile(oracleLayoutPath, blend.OracleStoredLayoutFixture(), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "i4: write oracle layout fixture: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// jasonAddress is the cross-asset wallet (XLM collateral, USDC borrow) whose
// folded health factor is the primary gate for this fixture.
const jasonAddress = "GD45E4REEFNE5IHWQM7ZNQV4DSFYOBWTFKCVXZNEXPXUHV3QLEKMK7RY"

func TestSynthBronzeDeterministic(t *testing.T) {
	first, err := AssembleSyntheticBronze(oracleLayoutPath, groundTruthPath, "")
	if err != nil {
		t.Fatalf("assemble run 1: %v", err)
	}
	second, err := AssembleSyntheticBronze(oracleLayoutPath, groundTruthPath, "")
	if err != nil {
		t.Fatalf("assemble run 2: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("synthetic bronze is not byte-identical across two runs")
	}
}

// TestSynthBronzeRoundTrip proves the assembled raw_meta decodes back to a close
// meta whose extracted contract_data changes carry the oracle, at least one
// reserve and at least one position — the three shapes the fold consumes.
func TestSynthBronzeRoundTrip(t *testing.T) {
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	var lcm xdr.LedgerCloseMeta
	if err := lcm.UnmarshalBinary(bronze.RawMeta); err != nil {
		t.Fatalf("raw_meta does not decode to a close meta: %v", err)
	}
	if got := int64(lcm.LedgerSequence()); got != bronze.LedgerSeq {
		t.Fatalf("close meta ledger seq = %d, want %d", got, bronze.LedgerSeq)
	}

	changes, _, err := relaystate.ExtractContractDataChanges(networkPassphrase(), bronze.RawMeta)
	if err != nil {
		t.Fatalf("extract contract_data changes: %v", err)
	}

	var oracleEntries, reserveEntries, positionEntries int
	for _, c := range changes {
		key, ok := decodeKey(c.KeyXDR)
		if !ok {
			continue
		}
		switch {
		case key.Type == xdr.ScValTypeScvU128:
			oracleEntries++ // a price entry keyed by asset index
		case isVariant(key, symResConfig), isVariant(key, symResData):
			reserveEntries++
		case isVariant(key, symPositions):
			positionEntries++
		}
	}
	if oracleEntries == 0 {
		t.Error("no oracle price entries in extracted changes")
	}
	if reserveEntries == 0 {
		t.Error("no reserve entries in extracted changes")
	}
	if positionEntries == 0 {
		t.Error("no position entries in extracted changes")
	}
	t.Logf("extracted changes: %d total, %d oracle price, %d reserve, %d position",
		len(changes), oracleEntries, reserveEntries, positionEntries)
}

// TestSynthBronzeFoldReproducesGroundTruth is the gating spike: it folds the
// synthetic bronze through the relay projector + transform and checks the folded
// summaries against the frozen ground truth within 0.001 per wallet, with the
// cross-asset JASON wallet as the primary assertion.
func TestSynthBronzeFoldReproducesGroundTruth(t *testing.T) {
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}

	summaries, err := FoldBronzeToSummaries(bronze.RawMeta, bronze.PoolContract, bronze.OracleContract, bronze.LedgerSeq)
	if err != nil {
		t.Fatalf("fold synthetic bronze: %v", err)
	}
	byAddr := map[string]struct {
		hf, borrowUSD, borrowLimit string
	}{}
	for _, s := range summaries {
		byAddr[s.Address] = struct{ hf, borrowUSD, borrowLimit string }{s.HealthFactor, s.BorrowedUSD, s.BorrowLimitPct}
	}

	tol := decimal.RequireFromString("0.001")
	sawJason := false
	jasonOK := false
	t.Logf("%-8s %-22s %-22s %-12s", "wallet", "folded_hf", "expected_hf", "within_tol")
	for _, w := range gt.Wallets {
		got, ok := byAddr[w.Address]
		if !ok {
			t.Errorf("%s: no folded summary produced", w.Name)
			continue
		}
		within := withinTol(t, w.ExpectedHealthFactor, got.hf, tol)
		t.Logf("%-8s %-22s %-22s %-12v", w.Name, got.hf, w.ExpectedHealthFactor, within)

		if w.Address == jasonAddress {
			sawJason = true
			jasonOK = within
			if !within {
				t.Errorf("JASON folded health factor %s diverged from expected %s by more than %s",
					got.hf, w.ExpectedHealthFactor, tol)
			}
			// usd_value and borrow_limit are price-derived; check them too.
			if !withinTol(t, w.ExpectedBorrowUSD, got.borrowUSD, tol) {
				t.Errorf("JASON folded borrow usd %s diverged from expected %s", got.borrowUSD, w.ExpectedBorrowUSD)
			}
			if !withinTol(t, w.ExpectedBorrowLimit, got.borrowLimit, tol) {
				t.Errorf("JASON folded borrow limit %s diverged from expected %s", got.borrowLimit, w.ExpectedBorrowLimit)
			}
		} else if !within {
			// Non-JASON wallets are not the primary gate; surface a miss loudly so a
			// partial result is documented rather than hidden.
			t.Errorf("%s folded health factor %s diverged from expected %s", w.Name, got.hf, w.ExpectedHealthFactor)
		}
	}
	if !sawJason {
		t.Fatal("JASON cross-asset wallet absent from ground truth")
	}
	if !jasonOK {
		t.Fatal("JASON cross-asset fold did not reproduce the ground truth health factor")
	}
}

func withinTol(t *testing.T, expected, actual string, tol decimal.Decimal) bool {
	t.Helper()
	if actual == "" {
		return false
	}
	exp, err := decimal.NewFromString(expected)
	if err != nil {
		t.Fatalf("invalid expected decimal %q: %v", expected, err)
	}
	got, err := decimal.NewFromString(actual)
	if err != nil {
		t.Fatalf("invalid actual decimal %q: %v", actual, err)
	}
	return !exp.Sub(got).Abs().GreaterThan(tol)
}

// TestWriteSyntheticBronzeArtifact writes the committed fixture as a side effect
// of assembling it, so the data file stays in lockstep with the assembler.
func TestWriteSyntheticBronzeArtifact(t *testing.T) {
	out := filepath.Clean(syntheticOutPath)
	if _, err := AssembleSyntheticBronze(oracleLayoutPath, groundTruthPath, out); err != nil {
		t.Fatalf("write synthetic bronze artifact: %v", err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read written artifact: %v", err)
	}
	var entries []syntheticBronzeEntry
	if err := json.Unmarshal(b, &entries); err != nil {
		t.Fatalf("written artifact is not a bronze array: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected one bronze entry, got %d", len(entries))
	}
	if entries[0].LedgerSeq != syntheticLedgerSeq {
		t.Fatalf("artifact ledger seq = %d, want %d", entries[0].LedgerSeq, syntheticLedgerSeq)
	}
	if entries[0].RawMetaB64 == "" {
		t.Fatal("artifact raw_meta_b64 is empty")
	}
}

// TestSynthBronzeSeedsIntoTimescale confirms the committed fixture loads through
// the harness seed path: it stands up a migrated Postgres, runs seedBronze, and
// checks the row landed in raw_ledgers with its raw_meta intact. Docker-gated so
// the default test run stays DB-free.
func TestSynthBronzeSeedsIntoTimescale(t *testing.T) {
	if os.Getenv("RELAY_I4_DOCKER") == "" {
		t.Skip("RELAY_I4_DOCKER not set; skipping the docker seed check")
	}
	if !dockerAvailable() {
		t.Skip("docker not available; skipping the seed check")
	}

	bronze, ok := loadBronzeFixture(t, syntheticOutPath)
	if !ok || len(bronze) != 1 {
		t.Fatalf("could not load committed fixture %s", syntheticOutPath)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	node, err := startNode(ctx, TimescaleImage, 0)
	if node != nil {
		t.Cleanup(func() {
			if node.admin != nil {
				node.admin.Close()
			}
			_ = exec.Command("docker", "rm", "-f", node.name).Run()
		})
	}
	if err != nil {
		t.Fatalf("start timescale node: %v", err)
	}
	if err := prepareNode(ctx, node, bronze); err != nil {
		t.Fatalf("prepare node (ddl + migrations + seed): %v", err)
	}

	var seq int64
	var rawLen int
	if err := node.admin.QueryRow(ctx,
		`SELECT ledger_seq, octet_length(raw_meta) FROM raw_ledgers WHERE ledger_seq = $1`,
		int64(syntheticLedgerSeq)).Scan(&seq, &rawLen); err != nil {
		t.Fatalf("query seeded raw_ledgers row: %v", err)
	}
	if seq != syntheticLedgerSeq {
		t.Fatalf("seeded ledger_seq = %d, want %d", seq, syntheticLedgerSeq)
	}
	if rawLen == 0 {
		t.Fatal("seeded raw_meta is empty")
	}
	t.Logf("seedBronze loaded ledger %d with %d bytes of raw_meta", seq, rawLen)
}

func decodeKey(keyXDR string) (xdr.ScVal, bool) {
	var sv xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(keyXDR, &sv); err != nil {
		return xdr.ScVal{}, false
	}
	return sv, true
}

func isVariant(key xdr.ScVal, name string) bool {
	if key.Type != xdr.ScValTypeScvVec || key.Vec == nil || *key.Vec == nil {
		return false
	}
	items := **key.Vec
	if len(items) == 0 || items[0].Type != xdr.ScValTypeScvSymbol || items[0].Sym == nil {
		return false
	}
	return string(*items[0].Sym) == name
}

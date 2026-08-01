package i4

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestSoroswapCrossEngineGold and TestFxdaoCrossEngineGold are the
// cross-engine gates for the Soroswap and FXDAO folds — the same contract as
// TestAquariusCrossEngineGold: this engine's gold and the reference engine's
// gold, both folded over the SAME mainnet window, must carry identical
// per-protocol row sets (grouped counts, exact-decimal sums, content hashes;
// no tolerances). Gated on the two DSNs plus the window bounds:
//
//	I4_<PROTOCOL>_GOLD_DSN      — this engine's gold (folded here)
//	I4_<PROTOCOL>_REFERENCE_DSN — the reference engine's gold (read-only)
//	I4_<PROTOCOL>_WINDOW        — "<start>..<end>" ledger bounds
//
// On divergence the failure names every diverging entity with both
// signatures (count|sums|hash) — the localize starting point. Adjudication
// of a genuine disagreement goes to the chain, never to either engine.

func TestSoroswapCrossEngineGold(t *testing.T) {
	runProtocolCrossEngineGate(t, "soroswap", "I4_SOROSWAP", soroswapGoldEntities())
}

func TestFxdaoCrossEngineGold(t *testing.T) {
	runProtocolCrossEngineGate(t, "fxdao", "I4_FXDAO", fxdaoGoldEntities())
}

func runProtocolCrossEngineGate(t *testing.T, protocol, envPrefix string, entities []goldEntity) {
	t.Helper()
	dsnA := strings.TrimSpace(os.Getenv(envPrefix + "_GOLD_DSN"))
	dsnB := strings.TrimSpace(os.Getenv(envPrefix + "_REFERENCE_DSN"))
	window := strings.TrimSpace(os.Getenv(envPrefix + "_WINDOW"))
	if dsnA == "" || dsnB == "" || window == "" {
		t.Skipf("set %s_GOLD_DSN, %s_REFERENCE_DSN and %s_WINDOW to run the cross-engine gate", envPrefix, envPrefix, envPrefix)
	}
	bounds := strings.SplitN(window, "..", 2)
	if len(bounds) != 2 {
		t.Fatalf("%s_WINDOW must be <start>..<end>, got %q", envPrefix, window)
	}
	start, err := strconv.ParseInt(bounds[0], 10, 64)
	if err != nil {
		t.Fatalf("window start: %v", err)
	}
	end, err := strconv.ParseInt(bounds[1], 10, 64)
	if err != nil {
		t.Fatalf("window end: %v", err)
	}

	ctx := context.Background()
	poolA, err := pgxpool.New(ctx, dsnA)
	if err != nil {
		t.Fatalf("connect gold: %v", err)
	}
	defer poolA.Close()
	poolB, err := pgxpool.New(ctx, dsnB)
	if err != nil {
		t.Fatalf("connect reference: %v", err)
	}
	defer poolB.Close()

	snapA := &goldSnapshot{counts: map[string]int64{}, sums: map[string]string{}, hashes: map[string]string{}}
	snapB := &goldSnapshot{counts: map[string]int64{}, sums: map[string]string{}, hashes: map[string]string{}}
	for _, e := range entities {
		if err := captureEntity(ctx, poolA, e, start, end, snapA); err != nil {
			t.Fatalf("capture %s (gold): %v", e.table, err)
		}
		if err := captureEntity(ctx, poolB, e, start, end, snapB); err != nil {
			t.Fatalf("capture %s (reference): %v", e.table, err)
		}
	}

	ids := unionEntityIDs([]*goldSnapshot{snapA, snapB})
	perTable := map[string]bool{}
	for _, e := range entities {
		perTable[e.table] = true
	}
	var failures []string
	for _, id := range ids {
		table := strings.SplitN(id, "\x1f", 2)[0]
		a := signature(snapA, id)
		b := signature(snapB, id)
		if a != b {
			perTable[table] = false
			failures = append(failures, fmt.Sprintf("%s:\n  this engine: %s\n  reference:   %s",
				strings.ReplaceAll(id, "\x1f", " | "), a, b))
		}
	}

	tables := make([]string, 0, len(perTable))
	for table := range perTable {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	for _, table := range tables {
		verdict := "Identical"
		if !perTable[table] {
			verdict = "DIVERGED"
		}
		t.Logf("i4 %s %s [%d..%d]: %s", protocol, table, start, end, verdict)
	}
	if len(failures) > 0 {
		t.Fatalf("%s cross-engine divergence on %d entities:\n%s", protocol, len(failures), strings.Join(failures, "\n"))
	}
}

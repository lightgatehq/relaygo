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

// TestAquariusCrossEngineGold is the cross-engine gate for the Aquarius fold:
// this engine's gold and the reference engine's gold, both folded over the
// SAME mainnet window, must carry identical aquarius_* row sets — grouped
// counts, summed values, and content hashes over the chain-derived columns
// (see aquariusGoldEntities for the exact column scope and its rationale).
//
// Gated on the two DSNs plus the window bounds:
//
//	I4_AQUARIUS_GOLD_DSN      — this engine's gold (folded here)
//	I4_AQUARIUS_REFERENCE_DSN — the reference engine's gold (read-only)
//	I4_AQUARIUS_WINDOW        — "<start>..<end>" ledger bounds
//
// On divergence the failure names every diverging entity with both
// signatures (count|sums|hash) — the localize starting point. Adjudication
// of a genuine disagreement goes to the chain, never to either engine.
func TestAquariusCrossEngineGold(t *testing.T) {
	dsnA := strings.TrimSpace(os.Getenv("I4_AQUARIUS_GOLD_DSN"))
	dsnB := strings.TrimSpace(os.Getenv("I4_AQUARIUS_REFERENCE_DSN"))
	window := strings.TrimSpace(os.Getenv("I4_AQUARIUS_WINDOW"))
	if dsnA == "" || dsnB == "" || window == "" {
		t.Skip("set I4_AQUARIUS_GOLD_DSN, I4_AQUARIUS_REFERENCE_DSN and I4_AQUARIUS_WINDOW to run the cross-engine gate")
	}
	bounds := strings.SplitN(window, "..", 2)
	if len(bounds) != 2 {
		t.Fatalf("I4_AQUARIUS_WINDOW must be <start>..<end>, got %q", window)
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

	entities := aquariusGoldEntities()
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
		t.Logf("i4 aquarius %s [%d..%d]: %s", table, start, end, verdict)
	}
	if len(failures) > 0 {
		t.Fatalf("aquarius cross-engine divergence on %d entities:\n%s", len(failures), strings.Join(failures, "\n"))
	}
}

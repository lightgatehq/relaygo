package orion

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// These tests pin the reviewed data-fix artifacts (migrations/data-fixes/)
// against hand-edits: the eviction-window retraction SQL must stay exactly in
// step with its per-row audit CSV and its row-count guard, and the phantom-
// close SQL must target exactly the one adjudicated row. They also pin the
// placement invariant: nothing under data-fixes/ is ever matched by the
// relay's glob migration runner (migrations/*.sql).

const dataFixDir = "../../../migrations/data-fixes"

var deleteRe = regexp.MustCompile(
	`DELETE FROM blend_position_snapshots\s*\n` +
		`\s*WHERE address = '([A-Z0-9]+)' AND protocol = 'blend'\s*\n` +
		`\s*AND contract = '([A-Z0-9]+)'\s*\n` +
		`\s*AND asset_id = '([A-Z0-9]+)'\s*\n` +
		`\s*AND position_type = '([a-z]+)'\s*\n` +
		`\s*AND ledger = (\d+);`)

func TestEvictedWindowRetractionMatchesAuditCSV(t *testing.T) {
	t.Parallel()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, "2026-07-retract-evicted-window-rows.sql"))
	if err != nil {
		t.Fatalf("read retraction sql: %v", err)
	}
	sql := string(sqlBytes)

	matches := deleteRe.FindAllStringSubmatch(sql, -1)
	if len(matches) != 58 {
		t.Fatalf("retraction must carry exactly the 58 verified class-A DELETEs, got %d", len(matches))
	}
	if !strings.Contains(sql, "IF total <> 58 THEN") {
		t.Fatalf("row-count guard must require exactly 58 deleted rows")
	}
	if !strings.Contains(sql, "BEGIN;") || !strings.Contains(sql, "RAISE EXCEPTION") {
		t.Fatalf("retraction must run in a transaction with a raising guard")
	}

	f, err := os.Open(filepath.Join(dataFixDir, "retract-evicted-window-rows.csv"))
	if err != nil {
		t.Fatalf("open audit csv: %v", err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read audit csv: %v", err)
	}
	if len(records) != 59 { // header + 58 rows
		t.Fatalf("audit csv must carry header + 58 rows, got %d lines", len(records))
	}

	type key = [5]string
	sqlKeys := map[key]int{}
	for _, m := range matches {
		sqlKeys[key{m[1], m[2], m[3], m[4], m[5]}]++
	}
	for _, rec := range records[1:] {
		k := key{rec[0], rec[2], rec[3], rec[4], rec[5]}
		if sqlKeys[k] != 1 {
			t.Fatalf("audit csv row %v must map to exactly one DELETE, got %d", k, sqlKeys[k])
		}
		delete(sqlKeys, k)
	}
	if len(sqlKeys) != 0 {
		t.Fatalf("DELETEs without an audit csv row: %v", sqlKeys)
	}
}

func TestPhantomCloseRetractionTargetsExactlyOneRow(t *testing.T) {
	t.Parallel()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, "2026-07-retract-phantom-close-63508966.sql"))
	if err != nil {
		t.Fatalf("read phantom-close sql: %v", err)
	}
	sql := string(sqlBytes)
	for _, want := range []string{
		"GD2OKD73SK7OHBSJNOMJ3TFZ6HVSXSEQCZGA5NCWGWDOO6QCB277PQ2Q",
		"CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS",
		"CCCRWH6Q3FNP3I2I57BDLM5AFAT7O6OF6GKQOC6SSJNDAVRZ57SPHGU2",
		"position_type = 'collateral'",
		"ledger = 63508966",
		"share_amount = 0",
		"IF deleted <> 1 THEN",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("phantom-close sql missing %q", want)
		}
	}
	if got := strings.Count(sql, "DELETE FROM"); got != 1 {
		t.Fatalf("phantom-close sql must carry exactly one DELETE, got %d", got)
	}
}

func TestDataFixesInvisibleToMigrationRunner(t *testing.T) {
	t.Parallel()
	// Same pattern the runner uses (cmd/lightgate-relay/main.go).
	matches, err := filepath.Glob(filepath.Join(dataFixDir, "..", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("expected schema migrations to exist")
	}
	for _, m := range matches {
		if strings.Contains(m, "data-fixes") {
			t.Fatalf("migration runner glob must never match data-fixes files: %s", m)
		}
	}
}

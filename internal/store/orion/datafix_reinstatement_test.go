package orion

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// Pins for the V1-01 P2.2 repair artifacts (issue #101, sprint V1-01):
//
//  1. reinstatement-full-rows.csv — the D-13 approved pre-delete export
//     candidate (52 VALID_RESTORE rows, all 12 blend_position_snapshots
//     columns), pinned byte-for-byte by SHA-256.
//  2. 2026-07-reinstate-valid-restore-rows.sql — parsed for the single
//     transaction, every guard (input count, duplicate identity, conflict
//     refusal, pinned content digest, insert count, post-insert digest), and
//     the blend_position_snapshots-only surface (D-07/D-09).
//  3. 2026-07-verify-residual-eviction-ghosts.sql — parsed for the six
//     manifest GHOST identities, the absence assertion, and the absence of
//     any DELETE (D-08).
//
// Mutating any guard, dropping a CSV row, altering a column, or adding a
// delete to the ghost artifact fails this suite. The negative-control runs
// (scratch DB abort cases) are recorded in the sprint's REHEARSAL-P3.2.md.

const (
	reinstatementCSV    = "reinstatement-full-rows.csv"
	reinstatementSQL    = "2026-07-reinstate-valid-restore-rows.sql"
	rollbackSQL         = "2026-07-rollback-valid-restore-rows.sql"
	ghostAbsenceSQL     = "2026-07-verify-residual-eviction-ghosts.sql"
	reinstatementSHA    = "98db142c93da9d550fa6eee124d174ddeafde33a5cc23baac98ce1200a7bd158"
	reinstatementDigest = "3479f72a87120d7cee780d935d051526"
)

var snapshotColumns = []string{
	"time", "address", "protocol", "contract", "asset_id", "position_type",
	"share_amount", "asset_amount", "usd_value", "apy", "ledger", "metadata",
}

// stripSQLComments removes -- line comments and /* */ block comments so
// guard-structure checks cannot be fooled by prose.
func stripSQLComments(sql string) string {
	block := regexp.MustCompile(`(?s)/\*.*?\*/`)
	line := regexp.MustCompile(`--[^\n]*`)
	return line.ReplaceAllString(block.ReplaceAllString(sql, " "), " ")
}

func TestReinstatementCSVPinned(t *testing.T) {
	t.Parallel()
	if got := sha256File(t, filepath.Join(dataFixDir, reinstatementCSV)); got != reinstatementSHA {
		t.Fatalf("reinstatement CSV changed: sha256 %s, want %s (D-13 approved candidate)", got, reinstatementSHA)
	}

	f, err := os.Open(filepath.Join(dataFixDir, reinstatementCSV))
	if err != nil {
		t.Fatalf("open reinstatement csv: %v", err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read reinstatement csv: %v", err)
	}
	if len(records) != 53 { // header + 52 rows
		t.Fatalf("reinstatement csv must carry header + 52 rows, got %d lines", len(records))
	}
	header := strings.Join(records[0], ",")
	if header != strings.Join(snapshotColumns, ",") {
		t.Fatalf("reinstatement csv header must be the exact 12-column schema %v, got %v", snapshotColumns, records[0])
	}
	seen := map[[6]string]bool{}
	for _, rec := range records[1:] {
		if len(rec) != 12 {
			t.Fatalf("every row must carry 12 columns, got %d: %v", len(rec), rec)
		}
		k := [6]string{rec[1], rec[2], rec[3], rec[4], rec[5], rec[10]}
		if seen[k] {
			t.Fatalf("duplicate 6-coordinate identity in csv: %v", k)
		}
		seen[k] = true
	}
}

func TestReinstatementSQLStructure(t *testing.T) {
	t.Parallel()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, reinstatementSQL))
	if err != nil {
		t.Fatalf("read reinstatement sql: %v", err)
	}
	sql := string(sqlBytes)
	code := stripSQLComments(sql)

	// Single transaction: exactly one top-level BEGIN; and one COMMIT;.
	if got := len(regexp.MustCompile(`(?m)^BEGIN;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("repair must open exactly one transaction, got %d BEGIN;", got)
	}
	if got := len(regexp.MustCompile(`(?m)^COMMIT;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("repair must close exactly one transaction, got %d COMMIT;", got)
	}

	// Temp-table load of exactly the pinned CSV with the 12-column schema.
	copyRe := regexp.MustCompile(`\\copy reinstatement_rows \(([^)]*)\) FROM 'reinstatement-full-rows\.csv' WITH \(FORMAT csv, HEADER true\)`)
	m := copyRe.FindStringSubmatch(code)
	if m == nil {
		t.Fatalf("repair must \\copy reinstatement-full-rows.csv into the temp table with csv/header options")
	}
	var gotCols []string
	for _, c := range strings.Split(m[1], ",") {
		gotCols = append(gotCols, strings.TrimSpace(c))
	}
	if strings.Join(gotCols, ",") != strings.Join(snapshotColumns, ",") {
		t.Fatalf("\\copy column list must be the exact 12-column schema, got %v", gotCols)
	}

	// Guards, in order: input count, duplicate identity, conflict refusal,
	// input content digest, insert count, post-insert digest.
	guards := []string{
		"RAISE EXCEPTION 'reinstatement input must carry exactly 52 rows, got %', n;",
		"RAISE EXCEPTION 'duplicate identities in reinstatement input: %', offenders;",
		"RAISE EXCEPTION 'pre-existing target identities conflict (aborting, no overwrite): %', offenders;",
		"RAISE EXCEPTION 'input content digest % does not match approved candidate digest %', digest_input, expected_digest;",
		"RAISE EXCEPTION 'expected exactly 52 rows inserted, got %', n;",
		"RAISE EXCEPTION 'post-insert target digest % does not match approved candidate digest %', digest_target, expected_digest;",
	}
	prev := -1
	for _, g := range guards {
		i := strings.Index(code, g)
		if i < 0 {
			t.Fatalf("repair missing guard %q", g)
		}
		if i < prev {
			t.Fatalf("guard %q out of order", g)
		}
		prev = i
	}
	for _, want := range []string{
		"IF n <> 52 THEN",
		"HAVING count(*) > 1",
		"expected_digest constant text := '" + reinstatementDigest + "';",
		"GET DIAGNOSTICS n = ROW_COUNT;",
		"ON COMMIT DROP;",
	} {
		if !strings.Contains(code, want) {
			t.Fatalf("repair missing %q", want)
		}
	}

	// The INSERT must be explicit all-12-column into blend_position_snapshots
	// and must sit between the input-digest guard and the insert-count guard.
	insertRe := regexp.MustCompile(`INSERT INTO blend_position_snapshots\s*\n\s*\(([^)]*)\)`)
	im := insertRe.FindStringSubmatch(code)
	if im == nil {
		t.Fatalf("repair must carry an explicit-column INSERT INTO blend_position_snapshots")
	}
	var insCols []string
	for _, c := range strings.Split(im[1], ",") {
		insCols = append(insCols, strings.TrimSpace(c))
	}
	if strings.Join(insCols, ",") != strings.Join(snapshotColumns, ",") {
		t.Fatalf("INSERT column list must be the exact 12-column schema, got %v", insCols)
	}
	if strings.Count(code, "INSERT INTO") != 1 {
		t.Fatalf("repair must carry exactly one INSERT, got %d", strings.Count(code, "INSERT INTO"))
	}

	// D-07: historical-only. Beyond the temp table, the only relation the
	// repair may touch is blend_position_snapshots; no current/summary/
	// cursor/checkpoint relation and no DELETE/UPDATE/TRUNCATE anywhere.
	for _, forbidden := range []string{
		"DELETE", "UPDATE", "TRUNCATE",
		"blend_position_snapshots_current", "_summary", "summary_",
		"cursor", "checkpoint", "watermark",
	} {
		if strings.Contains(code, forbidden) {
			t.Fatalf("repair references forbidden surface %q (D-07: snapshots-only, insert-only)", forbidden)
		}
	}
}

func TestRollbackSQLStructure(t *testing.T) {
	t.Parallel()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, rollbackSQL))
	if err != nil {
		t.Fatalf("read rollback sql: %v", err)
	}
	code := stripSQLComments(string(sqlBytes))

	// Single transaction, same as the forward repair.
	if got := len(regexp.MustCompile(`(?m)^BEGIN;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("rollback must open exactly one transaction, got %d BEGIN;", got)
	}
	if got := len(regexp.MustCompile(`(?m)^COMMIT;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("rollback must close exactly one transaction, got %d COMMIT;", got)
	}

	// Temp-table load of exactly the pinned CSV with the 12-column schema.
	copyRe := regexp.MustCompile(`\\copy rollback_rows \(([^)]*)\) FROM 'reinstatement-full-rows\.csv' WITH \(FORMAT csv, HEADER true\)`)
	m := copyRe.FindStringSubmatch(code)
	if m == nil {
		t.Fatalf("rollback must \\copy reinstatement-full-rows.csv into the temp table with csv/header options")
	}
	var gotCols []string
	for _, c := range strings.Split(m[1], ",") {
		gotCols = append(gotCols, strings.TrimSpace(c))
	}
	if strings.Join(gotCols, ",") != strings.Join(snapshotColumns, ",") {
		t.Fatalf("\\copy column list must be the exact 12-column schema, got %v", gotCols)
	}

	// Guards, in order: input count, missing-row refusal, full-row content
	// gate, exact delete count.
	guards := []string{
		"RAISE EXCEPTION 'rollback input must carry exactly 52 rows, got %', n;",
		"RAISE EXCEPTION 'rollback abort: % of the 52 reinstated rows are missing; investigate before deleting', 52 - matched;",
		"RAISE EXCEPTION 'rollback abort: % reinstated rows differ from the repair manifest content; investigate before deleting', mismatched;",
		"RAISE EXCEPTION 'rollback expected exactly 52 rows deleted, got %', deleted;",
	}
	prev := -1
	for _, g := range guards {
		i := strings.Index(code, g)
		if i < 0 {
			t.Fatalf("rollback missing guard %q", g)
		}
		if i < prev {
			t.Fatalf("rollback guard %q out of order", g)
		}
		prev = i
	}

	// The content gate must compare all 12 columns with IS NOT DISTINCT FROM.
	for _, col := range []string{"time", "share_amount", "asset_amount", "usd_value", "apy", "metadata"} {
		if !strings.Contains(code, "s."+col+" IS NOT DISTINCT FROM r."+col) {
			t.Fatalf("rollback content gate must compare %q with IS NOT DISTINCT FROM", col)
		}
	}

	// Exactly one DELETE, driven by the temp table, and no other mutating
	// statement or foreign surface (D-07: snapshots-only).
	if strings.Count(code, "DELETE FROM") != 1 {
		t.Fatalf("rollback must carry exactly one DELETE FROM, got %d", strings.Count(code, "DELETE FROM"))
	}
	for _, forbidden := range []string{
		"INSERT", "UPDATE", "TRUNCATE",
		"blend_position_snapshots_current", "_summary", "summary_",
		"cursor", "checkpoint", "watermark",
	} {
		if strings.Contains(code, forbidden) {
			t.Fatalf("rollback references forbidden surface %q (D-07: snapshots-only)", forbidden)
		}
	}
}

var ghostValuesRe = regexp.MustCompile(
	`\('([A-Z0-9]+)'(?:::(?:text|varchar))?,\s*'([a-z]+)'(?:::(?:text|varchar))?,\s*\n?\s*` +
		`'([A-Z0-9]+)'(?:::(?:text|varchar))?,\s*\n?\s*` +
		`'([A-Z0-9]+)'(?:::(?:text|varchar))?,\s*'([a-z]+)'(?:::(?:text|varchar|position_type))?,\s*(\d+)(?:::(?:bigint|int8))?\)`)

func TestGhostAbsenceSQLStructure(t *testing.T) {
	t.Parallel()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, ghostAbsenceSQL))
	if err != nil {
		t.Fatalf("read ghost-absence sql: %v", err)
	}
	sql := string(sqlBytes)
	code := stripSQLComments(sql)

	if got := len(regexp.MustCompile(`(?m)^BEGIN;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("ghost check must open exactly one transaction, got %d BEGIN;", got)
	}
	if got := len(regexp.MustCompile(`(?m)^COMMIT;$`).FindAllString(code, -1)); got != 1 {
		t.Fatalf("ghost check must close exactly one transaction, got %d COMMIT;", got)
	}

	// D-08: assertion only — never a delete.
	for _, forbidden := range []string{"DELETE", "UPDATE", "TRUNCATE", "INSERT"} {
		if strings.Contains(code, forbidden) {
			t.Fatalf("ghost-absence artifact must never mutate; found %q (D-08)", forbidden)
		}
	}
	if !strings.Contains(code, "RAISE EXCEPTION 'residual eviction ghost(s) present") {
		t.Fatalf("ghost check must raise when any ghost identity is present")
	}

	// The six identities in the artifact must be exactly the manifest's GHOST
	// rows — no missing, no extra, no altered coordinate.
	matches := ghostValuesRe.FindAllStringSubmatch(code, -1)
	if len(matches) != 6 {
		t.Fatalf("ghost check must carry exactly 6 ghost identities, got %d", len(matches))
	}
	sqlGhosts := map[[6]string]bool{}
	for _, gm := range matches {
		sqlGhosts[[6]string{gm[1], gm[2], gm[3], gm[4], gm[5], gm[6]}] = true
	}

	mBytes, err := os.ReadFile(filepath.Join(dataFixDir, "adjudication-v2.manifest.json"))
	if err != nil {
		t.Fatalf("read v2 manifest: %v", err)
	}
	var manifest v2Manifest
	if err := json.Unmarshal(mBytes, &manifest); err != nil {
		t.Fatalf("parse v2 manifest: %v", err)
	}
	manifestGhosts := 0
	for _, r := range manifest.Rows {
		if r.Class != "GHOST" {
			continue
		}
		manifestGhosts++
		k := [6]string{
			r.Identity.Address, r.Identity.Protocol, r.Identity.Contract,
			r.Identity.AssetID, r.Identity.PositionType, strconv.FormatInt(r.Identity.Ledger, 10),
		}
		if !sqlGhosts[k] {
			t.Fatalf("manifest GHOST %v missing from ghost-absence sql", k)
		}
		delete(sqlGhosts, k)
	}
	if manifestGhosts != 6 {
		t.Fatalf("manifest must carry exactly 6 GHOST rows, got %d", manifestGhosts)
	}
	if len(sqlGhosts) != 0 {
		t.Fatalf("ghost-absence sql carries identities not in the manifest GHOST set: %v", sqlGhosts)
	}
}

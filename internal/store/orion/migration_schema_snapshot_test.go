package orion

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/schemadrift"
)

// snapshotPath is the committed reference this package's schema is compared
// against. Updating it is meant to be a deliberate, reviewed act: it lands in
// the diff next to whatever migration changed it.
const snapshotPath = "../../../migrations/schema.snapshot.txt"

const snapshotHeader = `# Schema reference for the migrations in this directory.
#
# Regenerate deliberately, never casually:
#   RELAY_TEST_DATABASE_URL=... UPDATE_SCHEMA_SNAPSHOT=1 go test ./internal/store/orion/ -run MigrationSchemaSnapshot
#
# It replaced a hardcoded list of expected migration FILENAMES, which could not
# see inside the files it was listing and so could not notice a table or an enum
# value appearing, moving, or disappearing.
#
# What this can and cannot catch: it pins what the migrations in this repo
# BUILD. It cannot tell you what any deployed database actually contains — a
# production database can still drift from this by having a migration applied by
# hand, or never applied at all. Checking that is an operational comparison
# against a real database, not something a repo test can stand in for.
`

// TestMigrationSchemaSnapshot applies every migration to a scratch database and
// compares the resulting schema against the committed snapshot.
//
// It runs in two modes so that it is not dead weight on a database-free CI. The
// migration-manifest section is recomputed from the files on disk and checked on
// every run, with or without a database, so a migration that is added, edited,
// renumbered or deleted without the snapshot being regenerated fails the build.
// The enum and column sections need a database and are skipped without one, the
// same way the rest of this package's DB-backed tests are.
func TestMigrationSchemaSnapshot(t *testing.T) {
	manifest := migrationManifest(t)

	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		// No database: still hold the manifest to the snapshot.
		want := strings.Join(schemadrift.Section(readSnapshot(t), "migrations"), "\n") + "\n"
		if manifest != want {
			t.Fatalf("migration manifest does not match %s.\n%s\nRegenerate the snapshot (see its header) if this change is intended.",
				snapshotPath, diffLines(want, manifest))
		}
		t.Skip("RELAY_TEST_DATABASE_URL not set; manifest checked, schema comparison skipped")
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)

	schemaDB := freshSchemaDatabase(t, dsn, pool)
	applyMigrationsTo(t, schemaDB)

	got := snapshotHeader +
		"\n## migrations\n" + manifest +
		"\n## enums\n" + queryLines(t, schemaDB, enumQuery) +
		"\n## columns\n" + queryLines(t, schemaDB, columnQuery) +
		"\n## indexes\n" + queryLines(t, schemaDB, schemadrift.IndexQuery) +
		"\n## constraints\n" + queryLines(t, schemaDB, schemadrift.ConstraintQuery)

	if os.Getenv("UPDATE_SCHEMA_SNAPSHOT") == "1" {
		if err := os.WriteFile(snapshotPath, []byte(got), 0o644); err != nil {
			t.Fatalf("write snapshot: %v", err)
		}
		t.Logf("snapshot regenerated at %s; review the diff before committing", snapshotPath)
		return
	}

	if want := readSnapshot(t); got != want {
		t.Fatalf("schema built by the migrations does not match %s.\n%s\nIf this change is intended, regenerate the snapshot (see its header) so the schema change is reviewed alongside the migration.",
			snapshotPath, diffLines(want, got))
	}
}

// The queries live in internal/schemadrift so this snapshot and the live
// drift check (cmd/schema-drift) compare the same schema facts. Generating the
// reference with one definition and checking deployments against another is
// exactly the kind of gap this pair of checks exists to close.
const enumQuery = schemadrift.EnumQuery

const columnQuery = schemadrift.ColumnQuery

// migrationManifest lists every migration with a digest of its contents, so an
// edit to an already-numbered file is as visible as a new file.
//
// Migration 010 is deliberately used twice (blend_backstop_snapshots and
// reserve_emission_snapshots). Both were deployed under that number and
// renumbering applied migrations is what caused an earlier incident, so the
// collision stays. Ordering is unambiguous regardless: the runner sorts by full
// filename, not by number.
func migrationManifest(t *testing.T) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("no migrations found")
	}
	sort.Strings(paths)
	var b strings.Builder
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		sum := sha256.Sum256(data)
		fmt.Fprintf(&b, "%s %s\n", filepath.Base(path), hex.EncodeToString(sum[:])[:16])
	}
	return b.String()
}

func applyMigrationsTo(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(paths)
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if _, err := pool.Exec(context.Background(), string(data)); err != nil {
			t.Fatalf("apply %s: %v", filepath.Base(path), err)
		}
	}
}

// freshSchemaDatabase builds the migrations in a database of their own. The
// schema comparison must see exactly what the migrations create and nothing
// else, so it cannot share the database the other DB-backed tests migrate and
// truncate.
func freshSchemaDatabase(t *testing.T, dsn string, admin *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	const dbName = "relay_schema_snapshot_test"
	ctx := context.Background()
	if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+dbName); err != nil {
		t.Fatalf("drop %s: %v", dbName, err)
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+dbName); err != nil {
		t.Fatalf("create %s: %v", dbName, err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.Database = dbName
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open %s: %v", dbName, err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func queryLines(t *testing.T, pool *pgxpool.Pool, query string) string {
	t.Helper()
	rows, err := pool.Query(context.Background(), query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan: %v", err)
		}
		b.WriteString(line)
		b.WriteString("\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return b.String()
}

func readSnapshot(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatalf("read %s: %v (regenerate it; see the test's header comment)", snapshotPath, err)
	}
	return string(data)
}

// diffLines reports the lines that differ, rather than dumping both files.
func diffLines(want, got string) string {
	inWant := map[string]bool{}
	for _, l := range strings.Split(want, "\n") {
		inWant[l] = true
	}
	inGot := map[string]bool{}
	for _, l := range strings.Split(got, "\n") {
		inGot[l] = true
	}
	var b strings.Builder
	for _, l := range strings.Split(got, "\n") {
		if l != "" && !inWant[l] {
			fmt.Fprintf(&b, "  + %s\n", l)
		}
	}
	for _, l := range strings.Split(want, "\n") {
		if l != "" && !inGot[l] {
			fmt.Fprintf(&b, "  - %s\n", l)
		}
	}
	if b.Len() == 0 {
		return "  (ordering differs)"
	}
	return b.String()
}

// TestEveryCreatedRelationIsAccountedFor reconciles the tables the migrations
// CREATE against the tables that actually exist once they have all run.
//
// The snapshot alone cannot catch a relation going missing, because it is
// generated from the final schema — whatever is there is, by definition, what it
// records. So a table that is created and then disappears for a reason nobody
// wrote down produces a perfectly self-consistent snapshot. This is the check
// that makes the snapshot's coverage verifiable rather than assumed.
//
// The reconciliation deliberately allows for two legitimate ways a created table
// is absent at the end: a later migration RENAMEs it, or a later migration DROPs
// it. Both are normal, both are recorded in the migration that did it, and a
// naive "every created table must appear in the snapshot" assertion would fail
// on all of them — discovered_contracts (renamed from relay_blend_discovered_
// contracts in 008), blend_activities, blend_position_snapshots and
// blend_reserve_snapshots (renamed in the same migration), the typed-state
// tables (dropped in 016), the state-sync tables (dropped in 027). A guard that
// fires on correct behaviour is a guard that gets switched off, so what is
// asserted is that every created relation is accounted for by exactly one of
// three outcomes: present, renamed away, or dropped.
func TestEveryCreatedRelationIsAccountedFor(t *testing.T) {
	created, renamed, dropped := migrationRelationEvents(t)

	present := map[string]bool{}
	for _, line := range schemadrift.Section(readSnapshot(t), "columns") {
		table, _, found := strings.Cut(line, ".")
		if found {
			present[table] = true
		}
	}
	if len(present) == 0 {
		t.Fatal("snapshot lists no columns; regenerate it before relying on this check")
	}

	var unaccounted []string
	for _, table := range created {
		switch {
		case present[table], renamed[table], dropped[table]:
		default:
			unaccounted = append(unaccounted, table)
		}
	}
	if len(unaccounted) > 0 {
		sort.Strings(unaccounted)
		t.Fatalf("these relations are created by a migration but are absent from the final schema, "+
			"with no later migration renaming or dropping them: %v\n"+
			"Either a migration removed them without saying so, or the snapshot is stale. "+
			"A relation in this state is invisible to the drift check in both directions.", unaccounted)
	}
}

// migrationRelationEvents extracts the relation lifecycle from the migration SQL:
// what gets created, what gets renamed away, and what gets dropped.
func migrationRelationEvents(t *testing.T) (created []string, renamed, dropped map[string]bool) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(paths)

	createRE := regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z_][a-z0-9_]*)`)
	renameRE := regexp.MustCompile(`(?i)ALTER\s+TABLE\s+([a-z_][a-z0-9_]*)\s+RENAME\s+TO`)
	dropRE := regexp.MustCompile(`(?i)DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?([a-z_][a-z0-9_]*)`)

	renamed, dropped = map[string]bool{}, map[string]bool{}
	seen := map[string]bool{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		// Strip line comments first. These migrations carry long explanatory
		// headers, and prose such as "the columns in CREATE TABLE above"
		// otherwise reads as a relation named "above".
		sql := stripSQLLineComments(string(data))
		for _, m := range createRE.FindAllStringSubmatch(sql, -1) {
			if !seen[m[1]] {
				seen[m[1]] = true
				created = append(created, m[1])
			}
		}
		for _, m := range renameRE.FindAllStringSubmatch(sql, -1) {
			renamed[m[1]] = true
		}
		for _, m := range dropRE.FindAllStringSubmatch(sql, -1) {
			dropped[m[1]] = true
		}
	}
	if len(created) == 0 {
		t.Fatal("no CREATE TABLE found across the migrations; the extraction is broken")
	}
	return created, renamed, dropped
}

func stripSQLLineComments(sql string) string {
	lines := strings.Split(sql, "\n")
	for i, line := range lines {
		if idx := strings.Index(line, "--"); idx >= 0 {
			lines[i] = line[:idx]
		}
	}
	return strings.Join(lines, "\n")
}

// filenameMigrationNumber pulls the leading three-digit number off a filename.
var filenameMigrationNumber = regexp.MustCompile(`^(\d{3})_`)

// headerMigrationNumber matches a migration's opening self-reference: a line
// comment beginning with a three-digit number, as in "-- 028 ...", "-- 013: ..."
// or "-- 029_name.sql ...". It stops at the first non-digit (an underscore is a
// word character, so a \b boundary would miss the "029_" form), and refuses to
// read a four-digit number as three. Headers that open with prose carry no
// number to check and do not match.
var headerMigrationNumber = regexp.MustCompile(`^--\s*(\d{3})(?:[^0-9]|$)`)

// goldDDLHeaderOrigin records the migrations whose header number is, by design,
// not their filename number. 021/022/023 are kept byte-identical to relay.rs
// docs/gold-ddl/019–021 — a sha256 identity the schema-apply proof pins — so
// their first-line comments still name the relay.rs origin number. These are the
// only files allowed to disagree, and they must disagree by exactly this map, so
// an accidental edit to one of them is caught too.
var goldDDLHeaderOrigin = map[string]string{
	"021_aquarius_gold.sql": "019",
	"022_soroswap_gold.sql": "020",
	"023_fxdao_gold.sql":    "021",
}

// TestMigrationHeaderSelfReference asserts that when a migration's opening
// comment names a migration number, that number matches the file's own number.
//
// PR #163 renumbered two migrations (019->028, 020->029) across filenames, the
// DB tests and the schema snapshot, but left each file's first-line header
// naming the old number. Nothing caught it: every other check keys off the
// filename and cannot see inside the header it is listing. This holds the in-file
// self-reference to the filename as well, so a future renumber cannot silently
// leave a stale header behind.
//
// It is DB-free, like the manifest section above, so it runs on every build.
func TestMigrationHeaderSelfReference(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	if len(paths) == 0 {
		t.Fatal("no migrations found")
	}
	sort.Strings(paths)

	for _, path := range paths {
		name := filepath.Base(path)
		t.Run(name, func(t *testing.T) {
			fileMatch := filenameMigrationNumber.FindStringSubmatch(name)
			if fileMatch == nil {
				t.Fatalf("migration filename %q does not start with a three-digit number", name)
			}

			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			header, _, _ := strings.Cut(string(data), "\n")

			headerMatch := headerMigrationNumber.FindStringSubmatch(header)
			if headerMatch == nil {
				// Prose header (001, 002, 003, 012): no self-reference to check.
				return
			}

			want := fileMatch[1]
			if origin, ok := goldDDLHeaderOrigin[name]; ok {
				want = origin
			}
			if headerMatch[1] != want {
				t.Fatalf("migration %s opens with number %s but its self-reference should be %s.\n"+
					"  header: %s\n"+
					"A renumber moved the filename but left the header behind; update the first-line comment to match.",
					name, headerMatch[1], want, header)
			}
		})
	}
}

package orion

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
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
		"\n## columns\n" + queryLines(t, schemaDB, columnQuery)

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

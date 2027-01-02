// Command schema-drift reports whether a live database has the schema this
// repo's migrations build.
//
// The repo's own snapshot test proves the migrations produce the reference; it
// cannot see any deployed database. This does the other half, and it is the half
// that has bitten: a gold database was found in production missing two tables
// that migration 025 creates, while application code queried them at runtime.
//
// Read-only. It runs two catalog queries and writes nothing.
//
//	schema-drift -dsn "$LIGHTGATE_GOLD_DSN"
//	schema-drift -dsn "$DSN" -strict     # also fail on unexpected extras
//
// Exit codes: 0 clean, 1 drift, 2 could not check. A database missing something
// the migrations build always fails. Extra objects the migrations do not build
// are reported but tolerated unless -strict, because a shared gold database
// legitimately carries another engine's tables and operator views.
//
// Two design decisions are worth knowing before changing this tool, because
// both look like defects until you hit the case that motivated them.
//
// The directions are asymmetric on purpose. Missing and extra are not two halves
// of one diff: missing means code can query something that is not there, while
// extra is the normal condition of a database more than one system writes to.
// Run against mainnet gold, the legitimate extras (another engine's registry and
// checkpoint tables, operator analysis views) outnumber everything else. Failing
// on both would have buried the real signal on the very first run, and a check
// that cries wolf on day one is muted by the end of the week.
//
// There is deliberately NO ignore list. The obvious response to a noisy run is a
// file of exceptions, and the first thing that would have been added to it is
// this tool's first true finding: five tables the migrations built that no
// deployment had and no code referenced. An ignore list makes the tool green by
// teaching it to look away, and the entries are never revisited. When output is
// noisy, fix the schema or narrow what the snapshot records — do not add a way
// to silence findings.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/schemadrift"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("SCHEMA_DRIFT_DSN"), "database to check (defaults to $SCHEMA_DRIFT_DSN)")
	snapshot := flag.String("snapshot", "migrations/schema.snapshot.txt", "committed schema reference")
	strict := flag.Bool("strict", false, "also fail when the database has objects the migrations do not build")
	timeout := flag.Duration("timeout", 30*time.Second, "connect and query timeout")
	flag.Parse()

	if err := run(*dsn, *snapshot, *strict, *timeout); err != nil {
		fmt.Fprintf(os.Stderr, "schema-drift: %v\n", err)
		if err == errDrift {
			os.Exit(1)
		}
		os.Exit(2)
	}
}

var errDrift = fmt.Errorf("schema drift detected")

func run(dsn, snapshotPath string, strict bool, timeout time.Duration) error {
	if dsn == "" {
		return fmt.Errorf("no database given; pass -dsn or set SCHEMA_DRIFT_DSN")
	}
	reference, err := schemadrift.ParseSnapshot(snapshotPath)
	if err != nil {
		return err
	}
	if len(reference.Columns) == 0 {
		return fmt.Errorf("%s describes no columns; is it the right file?", snapshotPath)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	pool, err := db.OpenPool(ctx, dsn, db.AppSchemaDrift)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()

	live, err := schemadrift.Capture(ctx, schemadrift.Pool{Pool: pool})
	if err != nil {
		return err
	}

	drift := schemadrift.Compare(reference, live)
	fmt.Print(drift.Report())

	if drift.HasMissing() {
		return errDrift
	}
	if strict && drift.HasExtra() {
		return errDrift
	}
	return nil
}

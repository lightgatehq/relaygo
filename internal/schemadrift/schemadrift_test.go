package schemadrift

import (
	"strings"
	"testing"
)

const snapshot = `# header comment
## migrations
001_init.sql abc123
## enums
price_source = dex_ratio,pegged,pool_oracle
## columns
cursors.ledger bigint NOT NULL
cursors.name text NOT NULL
`

func TestSectionReadsOnlyItsOwnSection(t *testing.T) {
	if got := Section(snapshot, "enums"); len(got) != 1 || got[0] != "price_source = dex_ratio,pegged,pool_oracle" {
		t.Fatalf("enums = %v", got)
	}
	if got := Section(snapshot, "columns"); len(got) != 2 {
		t.Fatalf("columns = %v", got)
	}
	if got := Section(snapshot, "nope"); len(got) != 0 {
		t.Fatalf("unknown section = %v", got)
	}
}

// The direction of a difference is the whole point: something the migrations
// build and the database lacks is a failure, because code may query it. The
// reverse is routine in a shared database.
func TestCompareSeparatesMissingFromExtra(t *testing.T) {
	reference := Schema{
		Enums:   []string{"price_source = a,b"},
		Columns: []string{"cursors.ledger bigint", "activity_recovery_runs.run_id text"},
	}
	live := Schema{
		Enums:   []string{"price_source = a,b"},
		Columns: []string{"cursors.ledger bigint", "pool_versions.contract text"},
	}

	d := Compare(reference, live)

	if len(d.MissingColumns) != 1 || d.MissingColumns[0] != "activity_recovery_runs.run_id text" {
		t.Fatalf("missing = %v, want the table the database lacks", d.MissingColumns)
	}
	if len(d.ExtraColumns) != 1 || d.ExtraColumns[0] != "pool_versions.contract text" {
		t.Fatalf("extra = %v, want the table the migrations do not build", d.ExtraColumns)
	}
	if !d.HasMissing() || !d.HasExtra() {
		t.Fatal("both directions should be reported")
	}
}

func TestCompareCleanWhenIdentical(t *testing.T) {
	s := Schema{Enums: []string{"e = x"}, Columns: []string{"t.c text"}}
	d := Compare(s, s)
	if d.HasMissing() || d.HasExtra() {
		t.Fatalf("identical schemas drifted: %+v", d)
	}
	if !strings.Contains(d.Report(), "matches the reference exactly") {
		t.Fatalf("report = %q", d.Report())
	}
}

// An enum that lost a label is missing, even though the enum still exists — the
// 'pegged' case, where a value present in one database and absent in another
// aborted the transaction that first wrote it.
func TestCompareDetectsALostEnumLabel(t *testing.T) {
	reference := Schema{Enums: []string{"price_source = dex_ratio,pegged,pool_oracle"}}
	live := Schema{Enums: []string{"price_source = dex_ratio,pool_oracle"}}

	d := Compare(reference, live)

	if len(d.MissingEnums) != 1 {
		t.Fatalf("missing enums = %v", d.MissingEnums)
	}
	if !strings.Contains(d.Report(), "pegged") {
		t.Fatalf("report should name the label: %s", d.Report())
	}
}

// Extra columns are summarised by relation so a shared database's many extra
// tables stay readable.
func TestReportSummarisesExtrasByRelation(t *testing.T) {
	d := Compare(
		Schema{Columns: []string{"t.c text"}},
		Schema{Columns: []string{"t.c text", "pool_versions.a text", "pool_versions.b text", "calib.x text"}},
	)
	report := d.Report()
	if strings.Count(report, "pool_versions") != 1 {
		t.Fatalf("expected one line per relation:\n%s", report)
	}
	if !strings.Contains(report, "calib") {
		t.Fatalf("missing relation in report:\n%s", report)
	}
}

// A database can match on every column and still be missing a uniqueness rule
// or an index the application depends on. Columns and enums alone could not see
// that, which made it a blind spot in both directions.
func TestCompareSeesIndexesAndConstraints(t *testing.T) {
	reference := Schema{
		Columns:     []string{"discovered_contracts.contract_id text"},
		Indexes:     []string{"discovered_contracts idx_protocol_live :: CREATE INDEX ..."},
		Constraints: []string{"discovered_contracts pkey :: PRIMARY KEY (contract_id)"},
	}
	live := Schema{
		Columns: []string{"discovered_contracts.contract_id text"},
	}

	d := Compare(reference, live)

	if !d.HasMissing() {
		t.Fatal("a database with no indexes or constraints must not read as clean")
	}
	if len(d.MissingIndexes) != 1 || len(d.MissingConstraints) != 1 {
		t.Fatalf("missing indexes=%v constraints=%v", d.MissingIndexes, d.MissingConstraints)
	}
	report := d.Report()
	if !strings.Contains(report, "idx_protocol_live") || !strings.Contains(report, "PRIMARY KEY") {
		t.Fatalf("report must name what is missing:\n%s", report)
	}
}

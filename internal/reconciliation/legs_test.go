package reconciliation

import "testing"

func leg(address, contract, asset, kind, amount string, active bool) Leg {
	return Leg{
		Identity: Identity{Address: address, Contract: contract, Asset: asset, PositionType: kind},
		Amount:   amount, Active: active, Boundary: 123,
	}
}

func TestCensusRejectsMissingAndMismatchedRowBoundaries(t *testing.T) {
	t.Parallel()
	for _, boundary := range []int64{0, 122, 124} {
		row := leg("A", "C", "X", "supply", "10", true)
		row.Boundary = boundary
		report, err := Census(input(row), input())
		if err != nil {
			t.Fatal(err)
		}
		if report.Summary.Unresolved != 1 || report.Summary.Missing != 0 {
			t.Fatalf("boundary %d was admitted: %+v", boundary, report.Summary)
		}
	}
}

func input(rows ...Leg) Input {
	return Input{Boundary: 123, Provenance: "sha256:test", Rows: rows}
}

func TestCensusFullTupleClassification(t *testing.T) {
	t.Parallel()
	on := input(
		leg("A", "C", "X", "supply", "10.0", true),
		leg("A", "C", "Y", "borrow", "2", true),
		leg("B", "C", "X", "supply", "3", true),
	)
	gold := input(
		leg("A", "C", "X", "supply", "10", true),
		leg("A", "C", "Y", "borrow", "4", true),
		leg("D", "C", "X", "supply", "8", true),
	)
	report, err := Census(on, gold)
	if err != nil {
		t.Fatal(err)
	}
	want := Summary{Matched: 1, Missing: 1, Stale: 1, AmountMismatch: 1}
	if report.Summary != want {
		t.Fatalf("summary=%+v want=%+v", report.Summary, want)
	}
	if !report.HasResidual() {
		t.Fatal("nonzero census must be fail-capable")
	}
}

func TestCensusNegativeControlsPreserveEveryIdentityDimension(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		gold Leg
	}{
		{"unrelated address", leg("OTHER", "C", "X", "supply", "10", true)},
		{"unrelated contract", leg("A", "OTHER", "X", "supply", "10", true)},
		{"unrelated asset", leg("A", "C", "OTHER", "supply", "10", true)},
		{"unrelated type", leg("A", "C", "X", "borrow", "10", true)},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			report, err := Census(input(leg("A", "C", "X", "supply", "10", true)), input(tt.gold))
			if err != nil {
				t.Fatal(err)
			}
			if report.Summary.Missing != 1 || report.Summary.Stale != 1 || report.Summary.Matched != 0 {
				t.Fatalf("unrelated leg collapsed into presence: %+v", report.Summary)
			}
		})
	}
}

func TestCensusClosedGoldNotExpectedOnChain(t *testing.T) {
	t.Parallel()
	report, err := Census(input(), input(leg("A", "C", "X", "supply", "10", false)))
	if err != nil {
		t.Fatal(err)
	}
	if report.HasResidual() || report.Summary.Matched != 0 {
		t.Fatalf("inactive history became an active residual: %+v", report)
	}
}

func TestCensusRefusesBoundaryProvenanceAndDuplicateAmbiguity(t *testing.T) {
	t.Parallel()
	on := input(leg("A", "C", "X", "supply", "10", true))
	gold := input(leg("A", "C", "X", "supply", "10", true))
	gold.Boundary++
	if _, err := Census(on, gold); err == nil {
		t.Fatal("expected common-boundary failure")
	}
	gold = input(leg("A", "C", "X", "supply", "10", true))
	gold.Provenance = ""
	if _, err := Census(on, gold); err == nil {
		t.Fatal("expected provenance failure")
	}
	on = input(
		leg("A", "C", "X", "supply", "10", true),
		leg("A", "C", "X", "supply", "10", true),
	)
	report, err := Census(on, input())
	if err != nil {
		t.Fatal(err)
	}
	if report.Summary.Unresolved != 1 {
		t.Fatalf("duplicate did not classify unresolved: %+v", report.Summary)
	}
}

func TestCensusDeterministicOrdering(t *testing.T) {
	t.Parallel()
	report, err := Census(
		input(
			leg("Z", "C", "X", "supply", "1", true),
			leg("A", "C", "X", "supply", "1", true),
		),
		input(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if report.Classifications[0].Identity.Address != "A" {
		t.Fatalf("report is not identity-sorted: %+v", report.Classifications)
	}
}

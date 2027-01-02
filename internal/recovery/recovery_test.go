package recovery

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

func fixtureManifest() Manifest {
	return Manifest{
		Version:           1,
		RunID:             "v1-06-test",
		Source:            "bronze",
		CodeSHA:           strings.Repeat("a", 40),
		ConfigFingerprint: strings.Repeat("c", 64),
		SeedCheckpoint:    99,
		SeedCursor:        "relay_blend_live",
		Range:             Range{Start: 100, End: 110},
		FamilyPolicy: []string{
			"fill_auction", "supply",
		},
		Activities: []Activity{{
			Address: "GUSER", Protocol: "blend", ActivityType: "fill_auction",
			Contract: "CPOOL", AssetID: "CASSET", Amount: "10",
			Metadata: json.RawMessage(`{"z":2,"a":1}`), TxHash: "abc",
			Ledger: 105, EventIndex: 2, Timestamp: time.Unix(1_700_000_000, 0),
		}},
	}
}

func TestManifestValidateSafety(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*Manifest)
		want   string
	}{
		{"live cursor", func(_ *Manifest) {}, "cursor name"},
		{"missing lower bound", func(m *Manifest) { m.Range.Start = 0 }, "positive exact"},
		{"outside range", func(m *Manifest) { m.Activities[0].Ledger = 111 }, "outside"},
		{"unknown family", func(m *Manifest) { m.Activities[0].ActivityType = "deposit" }, "family_policy"},
		{"duplicate identity", func(m *Manifest) { m.Activities = append(m.Activities, m.Activities[0]) }, "duplicate"},
		{"recovery seed cursor", func(m *Manifest) { m.SeedCursor = "activity_recovery_v1_06" }, "seed_cursor"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			m := fixtureManifest()
			tt.mutate(&m)
			cursor := "activity_recovery_v1_06"
			if tt.name == "live cursor" {
				cursor = "relay_blend"
			}
			if err := m.Validate(cursor); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Validate() error=%v, want substring %q", err, tt.want)
			}
		})
	}
}

func TestApplyOptionsBounds(t *testing.T) {
	t.Parallel()
	if got, err := (ApplyOptions{}).validate(); err != nil || got.BatchSize != 500 {
		t.Fatalf("default options=%+v error=%v", got, err)
	}
	for _, options := range []ApplyOptions{
		{BatchSize: -1}, {BatchSize: 10_001}, {BatchSize: 1, MaxBatches: -1}, {BatchSize: 1, MaxInserted: -1},
	} {
		if _, err := options.validate(); err == nil {
			t.Fatalf("invalid options accepted: %+v", options)
		}
	}
}

func TestRowHashCanonicalizesMetadataAndTime(t *testing.T) {
	t.Parallel()
	a := fixtureManifest().Activities[0]
	b := a
	b.Metadata = json.RawMessage(`{"a":1, "z":2}`)
	b.Timestamp = b.Timestamp.In(time.FixedZone("offset", 3600))
	ha, err := rowHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := rowHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if ha != hb {
		t.Fatalf("canonical-equivalent rows hashed differently: %s != %s", ha, hb)
	}
}

func TestManifestValidationSortsDeterministically(t *testing.T) {
	t.Parallel()
	m := fixtureManifest()
	second := m.Activities[0]
	second.TxHash = "000"
	second.EventIndex = 1
	second.ActivityType = "supply"
	m.Activities = append(m.Activities, second)
	if err := m.Validate("activity_recovery_v1_06"); err != nil {
		t.Fatal(err)
	}
	if m.Activities[0].TxHash != "000" {
		t.Fatalf("activities not sorted by full identity: %#v", m.Activities)
	}
	if strings.Join(m.FamilyPolicy, ",") != "fill_auction,supply" {
		t.Fatalf("family policy not sorted: %v", m.FamilyPolicy)
	}
}

func TestBuilderCountsFamiliesAndRejectsDuplicatesAndUnknowns(t *testing.T) {
	t.Parallel()
	builder, err := NewBuilder(
		"builder-test", "bronze", strings.Repeat("b", 40), strings.Repeat("c", 64),
		Range{Start: 100, End: 110}, 99, "relay_blend_live", []string{"supply", "fill_auction"},
	)
	if err != nil {
		t.Fatal(err)
	}
	activity := bindings.Activity{
		Address: "GUSER", ActivityType: contracts.ActivityType("supply"),
		ContractID: "CPOOL", TxHash: "tx", LedgerSeq: 105, EventIndex: 1,
		Timestamp: time.Unix(1_700_000_000, 0).UTC(),
	}
	if err := builder.AddBinding("blend", activity); err != nil {
		t.Fatal(err)
	}
	if err := builder.AddBinding("blend", activity); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate error=%v", err)
	}
	activity.TxHash = "other"
	activity.ActivityType = contracts.ActivityType("deposit")
	if err := builder.AddBinding("blend", activity); err == nil || !strings.Contains(err.Error(), "family") {
		t.Fatalf("unknown-family error=%v", err)
	}
	manifest, err := builder.Manifest("activity_recovery_builder")
	if err != nil {
		t.Fatal(err)
	}
	if manifest.FamilyCounts["supply"] != 1 || manifest.FamilyCounts["fill_auction"] != 0 {
		t.Fatalf("family counts=%v", manifest.FamilyCounts)
	}
}

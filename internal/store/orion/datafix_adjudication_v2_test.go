package orion

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Pins for the V1-01 v2 re-adjudication (issue #101). Two things are pinned
// here:
//
//  1. The SUPERSEDED 2026-07 artifacts (old CSV, transcript, both SQLs, old
//     generator) — preserved byte-for-byte as the record of what executed
//     (D-04); any silent historical rewrite fails this test.
//  2. The v2 adjudication artifacts (manifest + committed evidence) —
//     any hand-edit fails this test; the Python classifier suite
//     (migrations/data-fixes/test_adjudicate_v2.py) covers the boundary
//     semantics.
//
// The manifest's D-03 gate status is asserted explicitly: with all 58 rows
// resolved (Route B / A-01 leg 4 history-archive hot-archive fingerprint
// closed the final 2) the manifest must be RESOLVED and the adjudication CSV
// must exist.

// oldArtifactDigests pins the superseded artifacts byte-for-byte (D-04).
var oldArtifactDigests = map[string]string{
	"retract-evicted-window-rows.csv":            "02767021e3c15f9336cfb9aa674c066dae782edebf97bb4fbc557dd2a52f8d00",
	"retract-evicted-window-rows.transcript.txt": "8473c2b0c5e0193a1948745638cb9627eec0dea75b5506ec4db3f12f49bbf87b",
	"2026-07-retract-evicted-window-rows.sql":    "e0396c8cd50566a30a1acf84623f6c9bfd2d099f57592fc133bb8c8d4c8cab8a",
	"2026-07-retract-phantom-close-63508966.sql": "2f1d7bb699524425bed38a4e65ed6a80fa1571fbb345a03e46969152a99c3a95",
	"generate-evicted-window-retraction.py":      "0071d6021e5e42c16a09deb432d207856d75b7c553b6fd4e268c5081b7f455c3",
}

// v2ArtifactDigests pins the v2 adjudication outputs.
var v2ArtifactDigests = map[string]string{
	"adjudication-v2.manifest.json":          "cd004f11ce9fb7df8eb69231088e688ea75bed2abb5154972d8c3192c2f116c8",
	"adjudication-v2.csv":                    "8686846cd88199288de0b26ea838d39bae5f3167d5fa7ef56eec4f6f8ebad5b4",
	"testdata/adjudication-v2.evidence.json": "2b176b61f7099f816b972df865ce0e7cbcfa6bd3eb6fb4256f0b87795d6428c9",
}

func sha256File(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestOldDataFixArtifactsPreservedByteForByte(t *testing.T) {
	t.Parallel()
	for name, want := range oldArtifactDigests {
		if got := sha256File(t, filepath.Join(dataFixDir, name)); got != want {
			t.Fatalf("superseded artifact %s changed: sha256 %s, want %s (D-04: preserve byte-for-byte)", name, got, want)
		}
	}
}

func TestV2AdjudicationArtifactsPinned(t *testing.T) {
	t.Parallel()
	for name, want := range v2ArtifactDigests {
		if got := sha256File(t, filepath.Join(dataFixDir, name)); got != want {
			t.Fatalf("v2 artifact %s changed: sha256 %s, want %s", name, got, want)
		}
	}
}

type v2Identity struct {
	Address      string `json:"address"`
	Protocol     string `json:"protocol"`
	Contract     string `json:"contract"`
	AssetID      string `json:"asset_id"`
	PositionType string `json:"position_type"`
	Ledger       int64  `json:"ledger"`
}

type v2Row struct {
	Identity         v2Identity `json:"identity"`
	Class            string     `json:"class"`
	ProofLeg         string     `json:"proof_leg"`
	FinalBucketShare string     `json:"final_bucket_share"`
}

type v2Manifest struct {
	Schema string         `json:"schema"`
	Status string         `json:"status"`
	Counts map[string]int `json:"counts"`
	Rows   []v2Row        `json:"rows"`
}

func TestV2ManifestGateAndKnownRows(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile(filepath.Join(dataFixDir, "adjudication-v2.manifest.json"))
	if err != nil {
		t.Fatalf("read v2 manifest: %v", err)
	}
	var m v2Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("parse v2 manifest: %v", err)
	}
	if m.Schema != "v1-01-adjudication/1" {
		t.Fatalf("unexpected manifest schema %q", m.Schema)
	}
	if len(m.Rows) != 58 {
		t.Fatalf("manifest must cover exactly 58 rows, got %d", len(m.Rows))
	}
	seen := map[v2Identity]bool{}
	for _, r := range m.Rows {
		if seen[r.Identity] {
			t.Fatalf("duplicate identity in manifest: %+v", r.Identity)
		}
		seen[r.Identity] = true
		if _, ok := m.Counts[r.Class]; !ok {
			t.Fatalf("row class %q missing from counts", r.Class)
		}
	}
	sum := 0
	for _, c := range m.Counts {
		sum += c
	}
	if sum != 58 {
		t.Fatalf("class counts must sum to 58, got %d (%v)", sum, m.Counts)
	}

	// The three previously proven rows must classify VALID_RESTORE with
	// their exact shares (cross-check against issues #101/P0.2).
	known := map[[2]interface{}]string{
		{"GA7UQ5XCAELHS5UOSW7UEEJVS36FJ6I47YTKENYJKRTBW7YRKYK2NNL6", int64(62957936)}: "17999621615",
		{"GACVXJR24H4OTVWSD5QJHPF7AS4OD2KCZI434YSUE2OYEM3UBAEWXYCI", int64(62978223)}: "69998552",
		{"GCBDC5AVPZEOSO3IAASQZSVRJMHX3UCCZH5O7S53FPZ636LQ5RHEW65H", int64(62971287)}: "174600882",
	}
	for _, r := range m.Rows {
		k := [2]interface{}{r.Identity.Address, r.Identity.Ledger}
		want, ok := known[k]
		if !ok {
			continue
		}
		if r.Class != "VALID_RESTORE" || r.FinalBucketShare != want {
			t.Fatalf("known row %v: class=%s share=%s, want VALID_RESTORE %s",
				k, r.Class, r.FinalBucketShare, want)
		}
		delete(known, k)
	}
	if len(known) != 0 {
		t.Fatalf("known rows missing from manifest: %v", known)
	}

	// All 6 GHOST rows must be proven by A-01 leg 4 (the chain-pinned,
	// TTL-assumption-free hot-archive fingerprint): the four rows initially
	// proven by legs 1+2 were re-proven on review because those legs cannot
	// exclude a pure TTL extension in (W, L).
	ghosts := map[string]bool{
		"GACMBVFG56MWHDW7FRWA6MYIVKQ77SUT3C4J24MI5UBBKVU2RAD2DFE2/CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75": false,
		"GACMBVFG56MWHDW7FRWA6MYIVKQ77SUT3C4J24MI5UBBKVU2RAD2DFE2/CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV": false,
		"GBOMDHO2SCHUGZD5ZNMOYB5JYCXGH7Y4AJOGJQK4KR5LBZ64RBDGKFDP/CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA": false,
		"GBVWJ5KBWJCFUCIKGIXBRXQURRNZVRSMDGTTRCO7GUUXIHUMFT5KLNWZ/CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK": false,
		"GCG7DFGUFGDOPG74T77MS5SVWKVCQFKDX6KP4HN2QWHMJYBSUWBFBYOV/CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA": false,
		"GD4BMPMTXZQZ24UNBYSYNX3KV5B5XVS37JKE3FZKUEOUNG36F6BS4R7L/CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK": false,
	}
	for _, r := range m.Rows {
		if r.Class != "GHOST" {
			continue
		}
		k := r.Identity.Address + "/" + r.Identity.AssetID
		if _, ok := ghosts[k]; !ok {
			t.Fatalf("unexpected GHOST identity %s", k)
		}
		if !strings.HasPrefix(r.ProofLeg, "A01-leg4") {
			t.Fatalf("GHOST row %s: proof_leg=%q, want A-01 leg 4", k, r.ProofLeg)
		}
		ghosts[k] = true
	}
	for k, seen := range ghosts {
		if !seen {
			t.Fatalf("GHOST identity %s missing from manifest", k)
		}
	}

	// D-03 gate: with all 58 rows resolved (Route B / A-01 leg 4 closed the
	// final 2 via the history-archive hot-archive fingerprint) the gate is
	// green and the adjudication CSV exists. Current adjudication:
	// 52 VALID_RESTORE, 6 GHOST, 0 UNRESOLVED.
	if m.Counts["UNRESOLVED"] != 0 || m.Counts["VALID_RESTORE"] != 52 || m.Counts["GHOST"] != 6 {
		t.Fatalf("unexpected class counts: %v", m.Counts)
	}
	if m.Status != "RESOLVED" {
		t.Fatalf("manifest status must be RESOLVED with the D-03 gate green, got %q", m.Status)
	}
	csvBytes, err := os.ReadFile(filepath.Join(dataFixDir, "adjudication-v2.csv"))
	if err != nil {
		t.Fatalf("adjudication-v2.csv must exist with the D-03 gate green: %v", err)
	}
	if got := len(strings.Split(strings.TrimRight(string(csvBytes), "\n"), "\n")); got != 59 {
		t.Fatalf("adjudication-v2.csv must carry a header + 58 rows, got %d lines", got)
	}
}

func TestV2EvidenceStructure(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile(filepath.Join(dataFixDir, "testdata", "adjudication-v2.evidence.json"))
	if err != nil {
		t.Fatalf("read v2 evidence: %v", err)
	}
	var e struct {
		Schema          string `json:"schema"`
		IntegritySHA256 string `json:"integrity_sha256"`
		ByteIdentity    struct {
			Runs      int  `json:"runs"`
			Identical bool `json:"identical"`
		} `json:"byte_identity"`
		Ledgers    map[string]json.RawMessage `json:"ledgers"`
		Identities []json.RawMessage          `json:"identities"`
	}
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatalf("parse v2 evidence: %v", err)
	}
	if e.Schema != "v1-01-evidence/1" {
		t.Fatalf("unexpected evidence schema %q", e.Schema)
	}
	if len(e.Identities) != 58 {
		t.Fatalf("evidence must carry 58 identities, got %d", len(e.Identities))
	}
	if len(e.Ledgers) != 104 {
		t.Fatalf("evidence must pin 104 CDP ledgers, got %d", len(e.Ledgers))
	}
	if e.ByteIdentity.Runs < 2 || !e.ByteIdentity.Identical {
		t.Fatalf("evidence requires two byte-identical fetch runs")
	}
	if len(e.IntegritySHA256) != 64 {
		t.Fatalf("evidence must carry an integrity root")
	}
}

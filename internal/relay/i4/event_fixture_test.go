package i4

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// This file owns the D7 seam: a committed, event-bearing bronze fixture and the
// dedicated non-empty N-replica svc.Run assertion that consumes it.
//
// The committed state-only fixture (testdata/bronze_synthetic_v2.json) carries no
// contract events, so the event-routed replay never calls Transform and folds to
// EMPTY gold — the I4 union/byte-identical legs pass trivially over that empty
// gold, which is precisely the gap D7 closes. testdata/bronze_event_v2.json is
// the event-bearing counterpart: every state-bearing ledger routes one owned
// contract event, so svc.Run materializes valuation gold (positions, reserves,
// summaries with health factors) on every node.
//
// The fixture is generated deterministically from the same frozen inputs as the
// handover window (buildHandoverBronze); TestEventFixtureMatchesBuilder pins the
// committed bytes to that builder so the fixture cannot silently drift.
// Regenerate after intentionally changing the window with:
//
//	RELAY_I4_WRITE_EVENT_FIXTURE=1 go test ./internal/relay/i4/ -run TestEventFixtureMatchesBuilder
//
// Warden arms D7 through RELAY_I4_EVENT_FIXTURE — the variable THIS test reads
// (the warden plan maps its operator-facing WARDEN_EVENT_FIXTURE onto it) — and
// grades only the dedicated I4_D7_MARKER line plus this test's own PASS, never a
// generic TestI4 pass.

// eventFixturePath is the committed default the D7 test folds when
// RELAY_I4_EVENT_FIXTURE does not select another fixture.
const eventFixturePath = "testdata/bronze_event_v2.json"

// eventFixtureFile is the on-disk shape of an event-bearing fixture: the owned
// contract set the replay registers (pool + oracle) and the fixture ledgers.
type eventFixtureFile struct {
	Fixture        string               `json:"fixture"`
	OwnedContracts []string             `json:"owned_contracts"`
	Ledgers        []bronzeFixtureEntry `json:"ledgers"`
}

// eventFixture is a validated, loadable event-bearing fixture.
type eventFixture struct {
	OwnedContracts []string
	Bronze         []BronzeLedger
}

// loadEventFixture reads and VALIDATES an event-bearing fixture. Every defect —
// missing file, malformed JSON, undecodable close meta, no owned contracts, no
// routed events, an event routing outside the owned set — is an error, so an
// armed D7 run fails loudly instead of skipping or folding to empty gold.
func loadEventFixture(path string) (*eventFixture, error) {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("read event fixture %s: %w", path, err)
	}
	var raw eventFixtureFile
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("parse event fixture %s: %w", path, err)
	}
	if len(raw.Ledgers) == 0 {
		return nil, fmt.Errorf("event fixture %s carries no ledgers", path)
	}
	if len(raw.OwnedContracts) == 0 {
		return nil, fmt.Errorf("event fixture %s names no owned contracts", path)
	}
	owned := map[string]struct{}{}
	for _, id := range raw.OwnedContracts {
		owned[id] = struct{}{}
	}
	fx := &eventFixture{OwnedContracts: raw.OwnedContracts}
	events := 0
	for _, e := range raw.Ledgers {
		if _, err := base64.StdEncoding.DecodeString(e.RawMetaB64); err != nil {
			return nil, fmt.Errorf("event fixture %s ledger %d: undecodable raw_meta_b64: %w", path, e.LedgerSeq, err)
		}
		for _, evt := range e.Events {
			if _, ok := owned[evt.ContractID]; !ok {
				return nil, fmt.Errorf("event fixture %s ledger %d: event for contract %s routes outside the owned contract set", path, e.LedgerSeq, evt.ContractID)
			}
			events++
		}
		fx.Bronze = append(fx.Bronze, e.toBronzeLedger())
	}
	if events == 0 {
		return nil, fmt.Errorf("event fixture %s is eventless: svc.Run would fold it to EMPTY gold (the state-only gap D7 exists to close)", path)
	}
	return fx, nil
}

// eventFixtureFromHandover renders the deterministic handover window as the
// committed fixture shape. The window already routes one owned event per
// state-bearing ledger; the owned set is the pool plus its oracle.
func eventFixtureFromHandover(w handoverWindow) *eventFixtureFile {
	fx := &eventFixtureFile{
		Fixture:        "bronze_event_v2",
		OwnedContracts: []string{w.PoolContract, w.OracleContract},
	}
	for _, led := range w.Bronze {
		entry := bronzeFixtureEntry{
			LedgerSeq:     led.LedgerSeq,
			LedgerHash:    led.LedgerHash,
			CloseTimeUnix: led.CloseTime.Unix(),
			RawMetaB64:    led.RawMetaB64,
		}
		for _, evt := range led.Events {
			entry.Events = append(entry.Events, bronzeFixtureEvent{
				TxHash:     evt.TxHash,
				EventIndex: evt.EventIndex,
				ContractID: evt.ContractID,
				Topic:      evt.Topic,
				Raw:        evt.Raw,
			})
		}
		fx.Ledgers = append(fx.Ledgers, entry)
	}
	return fx
}

// marshalEventFixture serializes a fixture deterministically (struct field
// order, indented, trailing newline) so the committed bytes are a pure function
// of the builder output.
func marshalEventFixture(fx *eventFixtureFile) ([]byte, error) {
	b, err := json.MarshalIndent(fx, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// goldRowTotal is the total captured gold rows across every compared entity.
func goldRowTotal(snap *goldSnapshot) int64 {
	var total int64
	for _, c := range snap.counts {
		total += c
	}
	return total
}

// summaryRowTotal counts rows of the per-ledger valuation summary — the entity
// that carries health factors — so "non-empty gold" means non-empty VALUATION
// gold, not just config/config-snapshot rows.
func summaryRowTotal(snap *goldSnapshot) int64 {
	var total int64
	for id, c := range snap.counts {
		if strings.HasPrefix(id, "position_summary_snapshots\x1f") {
			total += c
		}
	}
	return total
}

// requireNonemptyGold is the D7 empty-gold gate: a node whose replay produced no
// gold rows, or no valuation-summary rows, fails the run — union equality over
// empty gold is exactly the trivial pass D7 forbids.
func requireNonemptyGold(t *testing.T, label string, snap *goldSnapshot) {
	t.Helper()
	if rows := goldRowTotal(snap); rows == 0 {
		t.Fatalf("D7 empty-gold gate: %s captured ZERO gold rows — the event-routed replay folded to empty", label)
	}
	if rows := summaryRowTotal(snap); rows == 0 {
		t.Fatalf("D7 empty-gold gate: %s captured ZERO valuation summary rows — gold is not valuation gold", label)
	}
}

func validateD7ReplicaCount(replicas int) error {
	if replicas < 2 {
		return fmt.Errorf("D7 requires >= 2 shared-nothing replicas (got %d)", replicas)
	}
	return nil
}

// TestI4_EventRoutedNonemptyReplicas is the dedicated D7 assertion: the LIVE
// event-routed svc.Run path folds the event-bearing fixture on at least two
// shared-nothing replicas, every node captures NON-EMPTY valuation gold, and
// the replica union equals the reference — multi-relay consistency over
// non-empty gold, which the state-only fixture cannot express.
//
// Gating: without RELAY_I4_DOCKER (or docker) the test skips, keeping ordinary
// `go test ./...` DB-free. Once armed it must FAIL — never skip — when the
// fixture is absent, malformed, or eventless, when fewer than two replicas are
// requested, or when any node produces empty gold. On success it emits the
// dedicated marker warden grades:
//
//	I4_D7_MARKER fixture=<name> range=<start>-<end> replicas=<n> gold_rows=<n> summary_rows=<n> digest=<sha256>
func TestI4_EventRoutedNonemptyReplicas(t *testing.T) {
	if os.Getenv("RELAY_I4_DOCKER") == "" {
		t.Skip("RELAY_I4_DOCKER not set; skipping the I4 docker harness (operator/make test-i4 invoked, no CI — D-02)")
	}
	if !dockerAvailable() {
		t.Skip("docker not available; skipping the I4 harness")
	}

	// Armed from here on: a defect is a FAILURE, not a skip.
	fixturePath := os.Getenv("RELAY_I4_EVENT_FIXTURE")
	if fixturePath == "" {
		fixturePath = eventFixturePath
	}
	fx, err := loadEventFixture(fixturePath)
	if err != nil {
		t.Fatalf("D7 event fixture unusable: %v", err)
	}

	replicas := 2
	if v := os.Getenv("RELAY_I4_REPLICAS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			replicas = n
		}
	}
	if err := validateD7ReplicaCount(replicas); err != nil {
		t.Fatalf("%v — refusing to grade a single-path run as multi-relay consistency", err)
	}

	start, end := bronzeRange(fx.Bronze)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	h, err := NewHarness(ctx, HarnessConfig{
		Versions:          cvtest.Allowlist(),
		Image:             TimescaleImage,
		Replicas:          replicas,
		StartLedger:       start,
		EndLedger:         end,
		NetworkPassphrase: networkPassphrase(),
		PoolContractIDs:   fx.OwnedContracts,
		Bronze:            withFloorPoolInstance(t, fx.Bronze, fx.OwnedContracts[0]),
	})
	if err != nil {
		t.Fatalf("stand up D7 harness: %v", err)
	}
	t.Cleanup(h.Teardown)

	// Reference: one event-routed replay into the reference gold DB.
	if err := h.RunReference(ctx); err != nil {
		t.Fatalf("D7 reference replay: %v", err)
	}
	ref, err := captureGold(ctx, h.ReferencePool(), start, end)
	if err != nil {
		t.Fatalf("capture D7 reference gold: %v", err)
	}
	requireNonemptyGold(t, "reference", ref)

	// N shared-nothing replicas fold the same range through svc.Run.
	if err := h.RunReplicas(ctx); err != nil {
		t.Fatalf("D7 replica replays: %v", err)
	}
	replicaPools := h.ReplicaPools()
	snaps := make([]*goldSnapshot, 0, len(replicaPools))
	for i, pool := range replicaPools {
		snap, err := captureGold(ctx, pool, start, end)
		if err != nil {
			t.Fatalf("capture D7 replica %d gold: %v", i, err)
		}
		requireNonemptyGold(t, fmt.Sprintf("replica %d", i), snap)
		snaps = append(snaps, snap)
	}

	if err := assertUnionEqualsReference(snaps, ref); err != nil {
		t.Fatalf("D7 union != reference over non-empty gold: %v", err)
	}

	t.Logf("I4_D7_MARKER fixture=%s range=%d-%d replicas=%d gold_rows=%d summary_rows=%d digest=%s",
		filepath.Base(fixturePath), start, end, replicas, goldRowTotal(ref), summaryRowTotal(ref), ref.digest)
}

func TestD7EventlessAndSingleReplicaControlsFail(t *testing.T) {
	t.Parallel()
	w := buildHandoverBronze(t)
	raw := eventFixtureFromHandover(w)
	for i := range raw.Ledgers {
		raw.Ledgers[i].Events = nil
	}
	encoded, err := marshalEventFixture(raw)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "eventless.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadEventFixture(path); err == nil || !strings.Contains(err.Error(), "eventless") {
		t.Fatalf("eventless control error=%v", err)
	}
	if err := validateD7ReplicaCount(1); err == nil {
		t.Fatal("single-replica control did not fail")
	}
	if err := validateD7ReplicaCount(2); err != nil {
		t.Fatalf("healthy replica count rejected: %v", err)
	}
}

// TestEventFixtureMatchesBuilder pins the committed event fixture to the
// deterministic handover-window builder: the committed bytes must equal a fresh
// serialization, and the fixture must pass the same validation the armed D7 run
// applies. DB-free — it runs in ordinary `go test ./...`. Set
// RELAY_I4_WRITE_EVENT_FIXTURE=1 to regenerate the committed fixture after an
// intentional window change.
func TestEventFixtureMatchesBuilder(t *testing.T) {
	w := buildHandoverBronze(t)
	want, err := marshalEventFixture(eventFixtureFromHandover(w))
	if err != nil {
		t.Fatalf("serialize event fixture from builder: %v", err)
	}

	if os.Getenv("RELAY_I4_WRITE_EVENT_FIXTURE") != "" {
		if err := os.WriteFile(eventFixturePath, want, 0o644); err != nil {
			t.Fatalf("regenerate %s: %v", eventFixturePath, err)
		}
		t.Logf("regenerated %s from the handover-window builder", eventFixturePath)
		return
	}

	got, err := os.ReadFile(eventFixturePath)
	if err != nil {
		t.Fatalf("committed event fixture missing: %v (generate it with RELAY_I4_WRITE_EVENT_FIXTURE=1 go test ./internal/relay/i4/ -run TestEventFixtureMatchesBuilder)", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("committed event fixture %s drifted from the deterministic builder — regenerate with RELAY_I4_WRITE_EVENT_FIXTURE=1 go test ./internal/relay/i4/ -run TestEventFixtureMatchesBuilder", eventFixturePath)
	}

	fx, err := loadEventFixture(eventFixturePath)
	if err != nil {
		t.Fatalf("committed event fixture fails D7 validation: %v", err)
	}
	if len(fx.OwnedContracts) != 2 || fx.OwnedContracts[0] != w.PoolContract || fx.OwnedContracts[1] != w.OracleContract {
		t.Fatalf("committed event fixture owned contracts %v, want [%s %s]", fx.OwnedContracts, w.PoolContract, w.OracleContract)
	}
}

// withFloorPoolInstance adds the pool's instance write to the first ledger of
// the window (see withPoolInstance); the committed fixture is unchanged.
func withFloorPoolInstance(t *testing.T, bronze []BronzeLedger, pool string) []BronzeLedger {
	t.Helper()
	out := append([]BronzeLedger(nil), bronze...)
	if len(out) == 0 {
		return out
	}
	raw, err := base64.StdEncoding.DecodeString(out[0].RawMetaB64)
	if err != nil {
		t.Fatal(err)
	}
	out[0].RawMetaB64 = base64.StdEncoding.EncodeToString(withPoolInstance(t, raw, pool, cvtest.FixtureBuild))
	return out
}

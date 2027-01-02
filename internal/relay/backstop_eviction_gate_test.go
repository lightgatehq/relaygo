package relay

import (
	"encoding/json"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// Release gate (eviction is not deletion, backstop side). Every backstop
// contract_data key the network evicted on the mainnet v1/v2 Blend backstops,
// 65,934,119..66,151,049 (testdata/backstop-evictions, from the close meta's
// evicted-key set, with each entry's archived value from RPC
// getLedgerEntries). The holders still own those shares. A build that folds
// these ledgers through the projector (the persistent-archival filter: an
// entry whose TTL lapsed is archival, not removed) and emits dirty
// backstops must write NO closed backstop row, warm or cold. A real
// on-chain delete of the same keys must still close.

const (
	gateBackstopV1 = "CAO3AGAMZVRMHITL36EJ2VZQWKYRPWMQAPDQD5YEOF3GIF7T44U4JAL3"
	gateBackstopV2 = "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7"
)

type gateEvictionRow struct {
	Ledger   int64  `json:"ledger"`
	Contract string `json:"contract"`
	Kind     string `json:"kind"`
	KeyXDR   string `json:"key_xdr"`
	EntryXDR string `json:"entry_xdr"`
}

func loadGateEvictions(t *testing.T) (map[int64][]gateEvictionRow, []int64) {
	t.Helper()
	raw, err := os.ReadFile("testdata/backstop-evictions/backstop_evictions_mainnet.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Evictions []gateEvictionRow `json:"evictions"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	by := map[int64][]gateEvictionRow{}
	for _, r := range f.Evictions {
		by[r.Ledger] = append(by[r.Ledger], r)
	}
	var ledgers []int64
	for l := range by {
		ledgers = append(ledgers, l)
	}
	sort.Slice(ledgers, func(i, j int) bool { return ledgers[i] < ledgers[j] })
	return by, ledgers
}

func gateLiveWrite(t *testing.T, r gateEvictionRow) bindings.ContractDataChange {
	t.Helper()
	var data xdr.LedgerEntryData
	if err := xdr.SafeUnmarshalBase64(r.EntryXDR, &data); err != nil {
		t.Fatal(err)
	}
	v, err := xdr.MarshalBase64(data.MustContractData().Val)
	if err != nil {
		t.Fatal(err)
	}
	return bindings.ContractDataChange{ContractID: r.Contract, KeyXDR: r.KeyXDR, ValueXDR: &v,
		Durability: xdr.ContractDataDurabilityPersistent.String(), ChangeType: xdr.LedgerEntryChangeTypeLedgerEntryUpdated.String(), Live: true}
}

// gateEvicted is the change the extractor synthesizes for an evicted key
// (internal/relay/state/extract.go): not live, no value, ChangeType "evicted".
func gateEvicted(r gateEvictionRow) bindings.ContractDataChange {
	return bindings.ContractDataChange{ContractID: r.Contract, KeyXDR: r.KeyXDR,
		Durability: xdr.ContractDataDurabilityPersistent.String(), ChangeType: "evicted", Live: false}
}

func gateRig(t *testing.T) (*blend.Adapter, *state.Projector, *bindings.LedgerState) {
	t.Helper()
	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	if err != nil {
		t.Fatal(err)
	}
	adapter.RegisterContracts(gateBackstopV1, gateBackstopV2)
	if !adapterSupportsDirtyBackstopEmission(adapter) {
		t.Fatal("blend adapter lacks the dirty-backstop seam: this gate would pass vacuously")
	}
	p, err := state.NewProjector(adapter, cvtest.Gate(adapter.Protocol()), network.PublicNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	// Both backstops' builds verified, as a hydrated restart carries them, so
	// the gate folds the ledgers instead of refusing them.
	seed := &bindings.LedgerState{Builds: versions.Builds{
		gateBackstopV1: {Executable: cvtest.FixtureBuild, Ledger: 1},
		gateBackstopV2: {Executable: cvtest.FixtureBuild, Ledger: 1},
	}}
	return adapter, p, seed
}

func closedBackstopRows(positions []bindings.Position) []bindings.Position {
	var out []bindings.Position
	for _, p := range positions {
		if p.Metadata["status"] == positionStatusClosed {
			out = append(out, p)
		}
	}
	return out
}

// foldGate folds the pre-eviction writes at ledger-1 (warm only), then the
// given ledger changes through the projector, and returns the backstop rows
// the relay would write for that ledger.
func foldGate(t *testing.T, rows []gateEvictionRow, ledger int64, warm bool, change func(gateEvictionRow) bindings.ContractDataChange) []bindings.Position {
	t.Helper()
	adapter, p, prior := gateRig(t)
	closeTime := time.Unix(1_766_000_000, 0).UTC()
	if warm {
		var writes []bindings.ContractDataChange
		for _, r := range rows {
			writes = append(writes, gateLiveWrite(t, r))
		}
		next, _, err := p.ProjectExtractedWithConfig(prior, writes, closeTime, ledger-1)
		if err != nil {
			t.Fatalf("seed %d: %v", ledger, err)
		}
		if len(next.Backstops) == 0 {
			t.Fatalf("seed %d decoded no backstop holder", ledger)
		}
		prior = next
	}
	var changes []bindings.ContractDataChange
	for _, r := range rows {
		changes = append(changes, change(r))
	}
	next, _, err := p.ProjectExtractedWithConfig(prior, changes, closeTime, ledger)
	if err != nil {
		t.Fatalf("project %d: %v", ledger, err)
	}
	positions, ok, err := emitDirtyBackstops(adapter, next, ledger, closeTime, "blend")
	if err != nil || !ok {
		t.Fatalf("emit backstops %d: ok=%v err=%v", ledger, ok, err)
	}
	return positions
}

func TestGateRealBackstopEvictionsWriteNoClosedRow(t *testing.T) {
	by, ledgers := loadGateEvictions(t)
	if len(ledgers) == 0 {
		t.Fatal("empty fixture")
	}
	total := 0
	for _, ledger := range ledgers {
		for _, warm := range []bool{true, false} {
			closed := closedBackstopRows(foldGate(t, by[ledger], ledger, warm, gateEvicted))
			if len(closed) != 0 {
				t.Errorf("ledger %d (warm=%v): %d closed backstop rows for holders that still hold: %+v", ledger, warm, len(closed), closed)
			}
		}
		total += len(by[ledger])
	}
	t.Logf("%d evicted keys over %d ledgers folded; closed backstop rows: 0 expected", total, len(ledgers))
}

func TestGateRealBackstopDeleteStillCloses(t *testing.T) {
	by, _ := loadGateEvictions(t)
	removed := func(r gateEvictionRow) bindings.ContractDataChange {
		c := gateEvicted(r)
		c.ChangeType = xdr.LedgerEntryChangeTypeLedgerEntryRemoved.String()
		return c
	}
	for ledger, want := range map[int64]int{65934119: 8, 66119695: 1} {
		closed := closedBackstopRows(foldGate(t, by[ledger], ledger, true, removed))
		if len(closed) != want {
			t.Errorf("ledger %d: real delete wrote %d closed rows, want %d", ledger, len(closed), want)
		}
	}
}

// Control: the same evictions handed to the adapter WITHOUT the projector's
// archival filter. With lidapters 9c994fa this closes holders; with the
// lidapters fix it closes none. Logged, not asserted, so the gate holds for
// either lidapters; it shows what the filter is withholding.
func TestGateControlUnfilteredEvictions(t *testing.T) {
	by, ledgers := loadGateEvictions(t)
	total := 0
	for _, ledger := range ledgers {
		adapter, _, _ := gateRig(t)
		var writes, evictions []bindings.ContractDataChange
		for _, r := range by[ledger] {
			writes = append(writes, gateLiveWrite(t, r))
			evictions = append(evictions, gateEvicted(r))
		}
		prior, err := adapter.DecodeState(nil, writes, ledger-1)
		if err != nil {
			t.Fatal(err)
		}
		next, err := adapter.DecodeState(prior, evictions, ledger)
		if err != nil {
			t.Fatal(err)
		}
		positions, _, err := emitDirtyBackstops(adapter, next, ledger, time.Unix(1_766_000_000, 0).UTC(), "blend")
		if err != nil {
			t.Fatal(err)
		}
		total += len(closedBackstopRows(positions))
	}
	t.Logf("UNFILTERED control: %d closed backstop rows across %d eviction ledgers", total, len(ledgers))
}

package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

func snapshotTestStates() map[string]*bindings.LedgerState {
	return map[string]*bindings.LedgerState{
		"blend": {
			Pools: []contracts.PoolState{{
				ContractID:     "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD",
				OracleContract: "CCVTVW2CVA7JLH4ROQGP3CU4T3EXVCK66AZGSM4MUQPXAI4QHCZPOATS",
				PoolStatus:     "active",
				Reserves: []contracts.ReserveState{{
					AssetID:        "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA",
					OraclePriceRaw: "1744710",
					OracleDecimals: 7,
				}},
			}},
		},
	}
}

// TestDumpSilverSnapshot_FileHashMatchesRemarshal pins the dump's verification
// contract: the header's state_sha256 is the sha256 of the exact states JSON
// embedded in the file, and re-marshaling the same states reproduces it.
func TestDumpSilverSnapshot_FileHashMatchesRemarshal(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "silver-snapshot.json")
	states := snapshotTestStates()
	if err := dumpSilverSnapshot(path, 63415287, states); err != nil {
		t.Fatalf("dump: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	var doc struct {
		Header silverSnapshotHeader `json:"header"`
		States json.RawMessage      `json:"states"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse snapshot: %v", err)
	}

	if doc.Header.Ledger != 63415287 {
		t.Errorf("header ledger = %d, want 63415287", doc.Header.Ledger)
	}
	if doc.Header.LidaptersVersion == "" {
		t.Error("header lidapters_version is empty")
	}
	if doc.Header.Schema != silverSnapshotSchema {
		t.Errorf("header schema = %q, want %q", doc.Header.Schema, silverSnapshotSchema)
	}

	// The embedded payload hashes to the header value...
	embedded := sha256.Sum256([]byte(doc.States))
	if got := hex.EncodeToString(embedded[:]); got != doc.Header.StateSHA256 {
		t.Errorf("sha256(embedded states) = %s, header says %s", got, doc.Header.StateSHA256)
	}
	// ...and an independent re-marshal of the same states reproduces it.
	remarshal, err := marshalSnapshotStates(states)
	if err != nil {
		t.Fatalf("re-marshal: %v", err)
	}
	again := sha256.Sum256(remarshal)
	if got := hex.EncodeToString(again[:]); got != doc.Header.StateSHA256 {
		t.Errorf("sha256(re-marshal) = %s, header says %s", got, doc.Header.StateSHA256)
	}

	// The states round-trip to the same LedgerState.
	var decoded map[string]*bindings.LedgerState
	if err := json.Unmarshal(doc.States, &decoded); err != nil {
		t.Fatalf("decode states: %v", err)
	}
	price := decoded["blend"].Pools[0].Reserves[0].OraclePriceRaw
	if price != "1744710" {
		t.Errorf("round-tripped reserve price = %q, want 1744710", price)
	}
}

// TestMaybeDumpSilverSnapshot_FiresOnlyAtPin drives the service-level trigger:
// no file before the pinned ledger, the file exists after it, and a disabled
// config never writes.
func TestMaybeDumpSilverSnapshot_FiresOnlyAtPin(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "silver-snapshot.json")
	svc := &Service{
		Config: &config.RelayConfig{
			Snapshot: config.RelaySnapshotConfig{DumpAtLedger: 500, Path: path},
		},
		Registry: &Registry{all: []*AdapterRegistration{{
			AdapterID:  "blend",
			priorState: snapshotTestStates()["blend"],
		}}},
		Logger: slog.New(slog.DiscardHandler),
	}

	if err := svc.maybeDumpSilverSnapshot(499); err != nil {
		t.Fatalf("pre-pin ledger: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("dump fired before the pinned ledger")
	}

	if err := svc.maybeDumpSilverSnapshot(500); err != nil {
		t.Fatalf("pin ledger: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("dump did not fire at the pinned ledger: %v", err)
	}

	disabled := filepath.Join(t.TempDir(), "never.json")
	svc.Config.Snapshot = config.RelaySnapshotConfig{DumpAtLedger: 0, Path: disabled}
	if err := svc.maybeDumpSilverSnapshot(500); err != nil {
		t.Fatalf("disabled config: %v", err)
	}
	if _, err := os.Stat(disabled); !os.IsNotExist(err) {
		t.Fatal("dump fired with a zero dump_at_ledger")
	}
}

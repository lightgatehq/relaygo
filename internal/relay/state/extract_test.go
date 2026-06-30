package state

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"flag"
	"os"
	"testing"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// updateFixtures regenerates the committed close-meta golden fixture. Run once with
// `go test ./internal/relay/state/ -run TestExtract_EvictionTTLRestore -update` to
// rebuild testdata/eviction_ttl_restore_closemeta.json from the builders below; the
// committed JSON is the frozen regression artifact (D-10) the normal test reads.
var updateFixtures = flag.Bool("update", false, "regenerate the close-meta golden fixture")

const closeMetaFixturePath = "testdata/eviction_ttl_restore_closemeta.json"

type closeMetaFixtures struct {
	Scenarios []closeMetaScenario `json:"scenarios"`
}

type closeMetaScenario struct {
	Scenario   string         `json:"scenario"`
	Network    string         `json:"network"`
	LedgerSeq  int64          `json:"ledger_seq"`
	RawMetaB64 string         `json:"raw_meta_b64"`
	Expect     scenarioExpect `json:"expect"`
}

type scenarioExpect struct {
	ContractID string  `json:"contract_id"`
	ChangeType string  `json:"change_type"`
	Live       bool    `json:"live"`
	HasValue   bool    `json:"has_value"`
	LiveUntil  *uint32 `json:"live_until"`
}

// TestExtract_EvictionTTLRestore is the mandated D-09 gate: synthetic close-meta
// fixtures that explicitly carry an evicted key, a TTL expiry, and a RESTORE,
// asserting the extracted liveness — zero DB, zero network. The evict case is the
// regression for the latent bug (without the EvictedLedgerKeys() read the entry
// stays Live=true forever); TTL-expiry proves the TtlEntry fold; RESTORE guards the
// already-correct path.
func TestExtract_EvictionTTLRestore(t *testing.T) {
	if *updateFixtures {
		writeCloseMetaFixtures(t)
	}

	fx := readCloseMetaFixtures(t)
	if len(fx.Scenarios) != 3 {
		t.Fatalf("expected 3 close-meta scenarios, got %d", len(fx.Scenarios))
	}

	for _, sc := range fx.Scenarios {
		sc := sc
		t.Run(sc.Scenario, func(t *testing.T) {
			t.Parallel()

			raw, err := base64.StdEncoding.DecodeString(sc.RawMetaB64)
			if err != nil {
				t.Fatalf("decode raw meta: %v", err)
			}

			got, err := ExtractContractDataChanges(sc.Network, raw)
			if err != nil {
				t.Fatalf("extract changes: %v", err)
			}

			change, ok := findChange(got, sc.Expect.ContractID)
			if !ok {
				t.Fatalf("scenario %s: no change emitted for contract %s (got %d changes)", sc.Scenario, sc.Expect.ContractID, len(got))
			}
			if change.Live != sc.Expect.Live {
				t.Fatalf("scenario %s: Live=%t, want %t", sc.Scenario, change.Live, sc.Expect.Live)
			}
			if (change.ValueXDR != nil) != sc.Expect.HasValue {
				t.Fatalf("scenario %s: value present=%t, want %t", sc.Scenario, change.ValueXDR != nil, sc.Expect.HasValue)
			}
			if change.ChangeType != sc.Expect.ChangeType {
				t.Fatalf("scenario %s: ChangeType=%q, want %q", sc.Scenario, change.ChangeType, sc.Expect.ChangeType)
			}
			if !equalLiveUntil(change.LiveUntilLedgerSeq, sc.Expect.LiveUntil) {
				t.Fatalf("scenario %s: LiveUntilLedgerSeq=%v, want %v", sc.Scenario, change.LiveUntilLedgerSeq, sc.Expect.LiveUntil)
			}
		})
	}
}

func findChange(changes []contractsv1.ContractDataChange, contractID string) (contractsv1.ContractDataChange, bool) {
	for _, c := range changes {
		if c.ContractID == contractID {
			return c, true
		}
	}
	return contractsv1.ContractDataChange{}, false
}

func equalLiveUntil(got, want *uint32) bool {
	if got == nil || want == nil {
		return got == nil && want == nil
	}
	return *got == *want
}

func readCloseMetaFixtures(t *testing.T) closeMetaFixtures {
	t.Helper()
	data, err := os.ReadFile(closeMetaFixturePath)
	if err != nil {
		t.Fatalf("read fixture %s: %v", closeMetaFixturePath, err)
	}
	var fx closeMetaFixtures
	if err := json.Unmarshal(data, &fx); err != nil {
		t.Fatalf("unmarshal fixture: %v", err)
	}
	return fx
}

func scenarioByName(t *testing.T, name string) closeMetaScenario {
	t.Helper()
	for _, sc := range readCloseMetaFixtures(t).Scenarios {
		if sc.Scenario == name {
			return sc
		}
	}
	t.Fatalf("scenario %q not found in fixture", name)
	return closeMetaScenario{}
}

func writeCloseMetaFixtures(t *testing.T) {
	t.Helper()
	fx := closeMetaFixtures{Scenarios: buildCloseMetaScenarios(t)}
	data, err := json.MarshalIndent(fx, "", "  ")
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	if err := os.MkdirAll("testdata", 0o755); err != nil {
		t.Fatalf("mkdir testdata: %v", err)
	}
	if err := os.WriteFile(closeMetaFixturePath, append(data, '\n'), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
}

// buildCloseMetaScenarios constructs the three synthetic LedgerCloseMeta fixtures.
// Expectations are the intended D-09 spec; the read-back test asserts extract
// matches them, so a regression in the fold fails here.
func buildCloseMetaScenarios(t *testing.T) []closeMetaScenario {
	t.Helper()
	pass := network.TestNetworkPassphrase

	// (1) evict — a persistent contract_data evicted at the network level. It is NOT
	// in the change stream (empty txset); extract must read EvictedLedgerKeys() and
	// synthesize a dead change. This is the latent-bug regression.
	evHash := xdr.Hash{0xe1}
	evEntry := contractDataLedgerEntry(t, evHash, "Config", "evicted")
	evKey, err := evEntry.LedgerKey()
	if err != nil {
		t.Fatalf("evicted ledger key: %v", err)
	}
	evRaw := closeMetaV1Evicted(t, 100, []xdr.LedgerKey{evKey})

	// (2) ttl_expiry — a live contract_data change plus a TtlEntry whose
	// LiveUntilLedgerSeq (150) is below the ledger seq (200): expired -> Live=false.
	ttlHash := xdr.Hash{0x72}
	ttlEntry := contractDataLedgerEntry(t, ttlHash, "Config", "ttl")
	ttlRaw := closeMetaV0WithChanges(t, pass, 200, xdr.LedgerEntryChanges{
		createChange(t, ttlEntry),
		ttlEntryChange(t, ledgerKeyHashForEntry(t, ttlEntry), 150),
	})

	// (3) restore — a LEDGER_ENTRY_RESTORE with a fresh TTL (400 > 300): Live=true.
	reHash := xdr.Hash{0x4e}
	reEntry := contractDataLedgerEntry(t, reHash, "Config", "restored")
	reRaw := closeMetaV0WithChanges(t, pass, 300, xdr.LedgerEntryChanges{
		entryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryRestored, reEntry),
		ttlEntryChange(t, ledgerKeyHashForEntry(t, reEntry), 400),
	})

	lu150 := uint32(150)
	lu400 := uint32(400)
	return []closeMetaScenario{
		{
			Scenario:   "evict",
			Network:    pass,
			LedgerSeq:  100,
			RawMetaB64: base64.StdEncoding.EncodeToString(evRaw),
			Expect:     scenarioExpect{ContractID: contractIDString(t, evHash), ChangeType: "evicted", Live: false, HasValue: false, LiveUntil: nil},
		},
		{
			Scenario:   "ttl_expiry",
			Network:    pass,
			LedgerSeq:  200,
			RawMetaB64: base64.StdEncoding.EncodeToString(ttlRaw),
			Expect:     scenarioExpect{ContractID: contractIDString(t, ttlHash), ChangeType: xdr.LedgerEntryChangeTypeLedgerEntryCreated.String(), Live: false, HasValue: true, LiveUntil: &lu150},
		},
		{
			Scenario:   "restore",
			Network:    pass,
			LedgerSeq:  300,
			RawMetaB64: base64.StdEncoding.EncodeToString(reRaw),
			Expect:     scenarioExpect{ContractID: contractIDString(t, reHash), ChangeType: xdr.LedgerEntryChangeTypeLedgerEntryRestored.String(), Live: true, HasValue: true, LiveUntil: &lu400},
		},
	}
}

func entryChange(t *testing.T, changeType xdr.LedgerEntryChangeType, entry xdr.LedgerEntry) xdr.LedgerEntryChange {
	t.Helper()
	change, err := xdr.NewLedgerEntryChange(changeType, entry)
	if err != nil {
		t.Fatalf("ledger entry change: %v", err)
	}
	return change
}

func ttlEntryChange(t *testing.T, keyHash xdr.Hash, liveUntil uint32) xdr.LedgerEntryChange {
	t.Helper()
	entry := xdr.LedgerEntry{
		Data: xdr.LedgerEntryData{
			Type: xdr.LedgerEntryTypeTtl,
			Ttl:  &xdr.TtlEntry{KeyHash: keyHash, LiveUntilLedgerSeq: xdr.Uint32(liveUntil)},
		},
	}
	return entryChange(t, xdr.LedgerEntryChangeTypeLedgerEntryCreated, entry)
}

// ledgerKeyHashForEntry hashes a contract_data entry's full ledger key the same way
// the protocol derives a TtlEntry.KeyHash (sha256 of the marshaled LedgerKey), so a
// synthetic TtlEntry can be matched to its data entry by the extract fold.
func ledgerKeyHashForEntry(t *testing.T, entry xdr.LedgerEntry) xdr.Hash {
	t.Helper()
	key, err := entry.LedgerKey()
	if err != nil {
		t.Fatalf("ledger key: %v", err)
	}
	b, err := key.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal ledger key: %v", err)
	}
	return sha256.Sum256(b)
}

// closeMetaV1Evicted marshals a V1 LedgerCloseMeta with an empty transaction set and
// the given evicted keys, so EvictedLedgerKeys() returns them (V0 cannot carry
// evicted keys — they are a P23 field). The change stream is empty by design: an
// evicted entry is network-level, not a LedgerEntryChange.
func closeMetaV1Evicted(t *testing.T, ledgerSeq uint32, evictedKeys []xdr.LedgerKey) []byte {
	t.Helper()
	lcm := xdr.LedgerCloseMeta{
		V: 1,
		V1: &xdr.LedgerCloseMetaV1{
			Ext: xdr.LedgerCloseMetaExt{V: 0},
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{LedgerVersion: 23, LedgerSeq: xdr.Uint32(ledgerSeq)},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V:       1,
				V1TxSet: &xdr.TransactionSetV1{Phases: []xdr.TransactionPhase{}},
			},
			EvictedKeys: evictedKeys,
		},
	}
	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal v1 lcm: %v", err)
	}
	return raw
}

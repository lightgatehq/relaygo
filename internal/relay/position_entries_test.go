package relay

import (
	"encoding/json"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"os"
	"path/filepath"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

func pendingEntry(address, pool string, archived bool, archivedAt int64) contracts.PendingUserPosition {
	return contracts.PendingUserPosition{
		Address:           address,
		PoolContractID:    pool,
		Archived:          archived,
		ArchivedLedgerSeq: archivedAt,
	}
}

// TestPositionEntryWritesAdjudication pins the status machine against the
// folded state: present -> live, present-but-archived -> archived (TTL lapse /
// eviction — retained, not closed), absent -> removed. The entry basis is
// PendingUserPositions, NOT Users: an empty-map holder has an entry but zero
// legs, and must still adjudicate live.
func TestPositionEntryWritesAdjudication(t *testing.T) {
	t.Parallel()
	const pool = "CPOOL"
	// Sorted by (Address, PoolContractID), as blend's build() emits.
	next := &bindings.LedgerState{
		PendingUserPositions: []contracts.PendingUserPosition{
			pendingEntry("CEMPTY", pool, false, 0),
			pendingEntry("GEVICTED", pool, true, 42),
		},
	}
	dirty := []bindings.DirtyPosition{
		{Address: "GEVICTED", PoolContractID: pool, Kind: bindings.DirtyUpsert},
		{Address: "CEMPTY", PoolContractID: pool, Kind: bindings.DirtyUpsert},
		{Address: "GCLOSED", PoolContractID: pool, Kind: bindings.DirtyRemoval},
	}

	got := positionEntryWrites(dirty, next, "blend", 100)
	if len(got) != 3 {
		t.Fatalf("expected 3 entry writes, got %d: %+v", len(got), got)
	}
	// Output sorted by (address, contract) regardless of dirty order.
	expect := []struct{ address, status string }{
		{"CEMPTY", "live"},
		{"GCLOSED", "removed"},
		{"GEVICTED", "archived"},
	}
	for i, want := range expect {
		if got[i].Address != want.address || got[i].Status != want.status {
			t.Fatalf("entry %d: got %s/%s, want %s/%s", i, got[i].Address, got[i].Status, want.address, want.status)
		}
		if got[i].Protocol != "blend" || got[i].Contract != pool || got[i].LedgerSeq != 100 {
			t.Fatalf("entry %d carries wrong identity: %+v", i, got[i])
		}
	}

	if got := positionEntryWrites(nil, next, "blend", 100); got != nil {
		t.Fatalf("empty dirty set must produce no writes, got %+v", got)
	}
	if got := positionEntryWrites(dirty, nil, "blend", 100); len(got) != 3 {
		t.Fatalf("nil state must still adjudicate (all removed), got %+v", got)
	} else {
		for _, e := range got {
			if e.Status != "removed" {
				t.Fatalf("nil state: expected removed, got %+v", e)
			}
		}
	}
}

// TestPositionEntryStatusFromChange pins the backfill's per-change status
// machine to lidapters' disposition rules (blend/state.go apply/applyDelete).
func TestPositionEntryStatusFromChange(t *testing.T) {
	t.Parallel()
	value := "AAAA"
	ttlLapsed := uint32(99)
	ttlLive := uint32(200)
	cases := []struct {
		name   string
		change bindings.ContractDataChange
		want   string
	}{
		{"created live", bindings.ContractDataChange{ChangeType: "LedgerEntryChangeTypeLedgerEntryCreated", Live: true, ValueXDR: &value}, "live"},
		{"updated live with ttl headroom", bindings.ContractDataChange{ChangeType: "LedgerEntryChangeTypeLedgerEntryUpdated", Live: true, ValueXDR: &value, LiveUntilLedgerSeq: &ttlLive}, "live"},
		{"ttl lapsed write", bindings.ContractDataChange{ChangeType: "LedgerEntryChangeTypeLedgerEntryUpdated", Live: true, ValueXDR: &value, LiveUntilLedgerSeq: &ttlLapsed}, "archived"},
		{"network eviction", bindings.ContractDataChange{ChangeType: "evicted", Live: false}, "archived"},
		{"explicit removal", bindings.ContractDataChange{ChangeType: "LedgerEntryChangeTypeLedgerEntryRemoved", Live: false}, "removed"},
		{"short removal form", bindings.ContractDataChange{ChangeType: "Removed", Live: false}, "removed"},
	}
	for _, tc := range cases {
		if got := PositionEntryStatusFromChange(tc.change, 100); got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

type entryFixtureChange struct {
	LedgerSeq int64                       `json:"ledger_seq"`
	Address   string                      `json:"address"`
	Change    bindings.ContractDataChange `json:"change"`
}

// TestPositionEntryEnrollmentGoldenFixture replays the frozen bronze evidence
// behind the enrollment gap end-to-end: real extracted contract-data changes
// (mainnet ledgers 58640795, 59148759 and 61232730) folded through the real
// blend adapter, then adjudicated by positionEntryWrites.
//
//   - CA4DRXJSNICC… Created at 58640795 with EMPTY collateral/liabilities/
//     supply maps: the fold carries the entry but emits ZERO Users legs, so
//     every leg-driven gold table skips the holder — the exact class the
//     census found 19 of. The entry surface must adjudicate it 'live'.
//   - GCBY2WMY… Created at 59148759 (same empty-map class), then network-
//     evicted at 61232730 — a synthesized eviction change from the CAP-0062
//     side channel, absent from the change stream. Archived-but-owned, never
//     'removed'.
func TestPositionEntryEnrollmentGoldenFixture(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("testdata", "position_entry_enrollment_changes.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var fixture []entryFixtureChange
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	if len(fixture) != 3 {
		t.Fatalf("expected 3 fixture changes, got %d", len(fixture))
	}

	const (
		pool     = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
		emptyC   = "CA4DRXJSNICCAFVEN2LP3TO5FX7QL4ZYQ3YUTSCLXCUVUXLTQ4VPZBIS"
		evictedG = "GCBY2WMY6WUBWMG75TM5OBGVJJHABRW44CF4FIQWXG5VBCXNK4L4W2NJ"
	)

	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	adapter.RegisterContracts(pool)

	var state *bindings.LedgerState
	fold := func(fc entryFixtureChange) []bindings.DirtyPosition {
		t.Helper()
		// The key parse must recover the holder from the real key XDR.
		address, ok := PositionsKeyAddress(fc.Change.KeyXDR)
		if !ok || address != fc.Address {
			t.Fatalf("ledger %d: key parse got (%q,%v), want %q", fc.LedgerSeq, address, ok, fc.Address)
		}
		next, err := adapter.DecodeState(state, []bindings.ContractDataChange{fc.Change}, fc.LedgerSeq)
		if err != nil {
			t.Fatalf("decode state ledger %d: %v", fc.LedgerSeq, err)
		}
		state = next
		return adapter.LastDirtyPositions()
	}

	// Ledger 58640795: empty-map Created — entry present, zero legs, 'live'.
	dirty := fold(fixture[0])
	writes := positionEntryWrites(dirty, state, "blend", fixture[0].LedgerSeq)
	if len(writes) != 1 || writes[0].Address != emptyC || writes[0].Status != "live" || writes[0].Contract != pool {
		t.Fatalf("ledger 58640795: expected one live entry for %s, got %+v", emptyC, writes)
	}
	for _, u := range state.Users {
		if u.Address == emptyC {
			t.Fatalf("empty-map holder must have zero Users legs (the #81 class), got %+v", u)
		}
	}
	if PositionEntryStatusFromChange(fixture[0].Change, fixture[0].LedgerSeq) != "live" {
		t.Fatalf("backfill status machine must agree: live")
	}

	// Ledger 59148759: the G-wallet's own empty-map Created — 'live'.
	dirty = fold(fixture[1])
	writes = positionEntryWrites(dirty, state, "blend", fixture[1].LedgerSeq)
	if len(writes) != 1 || writes[0].Address != evictedG || writes[0].Status != "live" {
		t.Fatalf("ledger 59148759: expected one live entry for %s, got %+v", evictedG, writes)
	}

	// Ledger 61232730: network eviction — archived-but-owned, retained.
	dirty = fold(fixture[2])
	writes = positionEntryWrites(dirty, state, "blend", fixture[2].LedgerSeq)
	if len(writes) != 1 || writes[0].Address != evictedG || writes[0].Status != "archived" {
		t.Fatalf("ledger 61232730: expected archived entry for %s, got %+v", evictedG, writes)
	}
	if PositionEntryStatusFromChange(fixture[2].Change, fixture[2].LedgerSeq) != "archived" {
		t.Fatalf("backfill status machine must agree: archived")
	}
	// The entry survives in the carried state — archived, never purged.
	found := false
	for _, p := range state.PendingUserPositions {
		if p.Address == evictedG && p.PoolContractID == pool {
			found = true
			if !p.Archived || p.ArchivedLedgerSeq != fixture[2].LedgerSeq {
				t.Fatalf("evicted entry must be archived at %d, got %+v", fixture[2].LedgerSeq, p)
			}
		}
	}
	if !found {
		t.Fatalf("evicted entry must be retained in PendingUserPositions")
	}
}

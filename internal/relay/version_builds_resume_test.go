package relay

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/relay/state"
)

// buildRecordAt is the verified-build row an enforcing relay persisted at
// ledger.
func buildRecordAt(c realCase, build string, ledger int64) bindings.ConfigRecord {
	return state.BuildRecords(c.protocol, nil, versions.Builds{c.contract: {Executable: build, Ledger: ledger}}, ledger)[0]
}

// endpointWith serves each real case's instance with the given build, last
// modified at the given ledger.
func endpointWith(t *testing.T, latest uint32, builds map[int]string, modified map[int]uint32) *fakeEntries {
	t.Helper()
	f := &fakeEntries{latest: latest}
	for i, lm := range modified {
		c := realCases[i]
		entry := instanceEntry(t, c.hash(t), builds[i])
		raw, err := xdr.MarshalBase64(entry.Data)
		if err != nil {
			t.Fatal(err)
		}
		f.entries = append(f.entries, protocolEntry(raw, lm))
	}
	return f
}

// Item 2, the gap: gold's cursor is at 20, but an enforcing relay last
// folded through 15 (its builds marker); something without enforcement
// folded 16..20, and Blend's pool was upgraded at 18 to a build the list does
// not approve. The stored build (approved, from ledger 10) is not trusted at
// 20: the instance is read again, and Blend holds at 21 instead of folding on
// the old hash. Without an endpoint to read it, the start fails and names the
// migration step.
func TestRealAdaptersStoredBuildsNotTrustedAfterAGap(t *testing.T) {
	t.Parallel()
	blend := realCases[0]
	recs := []bindings.ConfigRecord{buildRecordAt(blend, blend.build, 10)}
	for _, withEndpoint := range []bool{true, false} {
		withEndpoint := withEndpoint
		name := "endpoint"
		if !withEndpoint {
			name = "no_endpoint"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRealRun(t, map[int64][]ledgerChange{21: {blend.write(t)}}, 20, 21)
			r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return recs, nil }
			r.svc.buildsMarkerReader = func(context.Context, string) (int64, bool, error) { return 15, true, nil }
			if withEndpoint {
				r.svc.BuildSeeder = NewLedgerEntryBuildSeeder(endpointWith(t, 40,
					map[int]string{0: buildUnknown}, map[int]uint32{0: 18}))
			}
			err := r.svc.seedConfigState(context.Background(), 20)
			if !withEndpoint {
				// RULE.md A6: no endpoint is an endpoint that is down. The
				// start holds the protocol (not the relay), and the run
				// names the seed step at its end.
				if err != nil || len(r.svc.needSeed) == 0 {
					t.Fatalf("start without an endpoint after a gap: err = %v need seed = %v, want a start that holds and names the seed step", err, r.svc.needSeed)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r.fold(t, 21, 21)
			requireHeld(t, r, blend.protocol, versions.ReasonUnknown, 21)
			if got := r.adapterWrites(blend.protocol); len(got) != 0 {
				t.Fatalf("blend folded on the old hash: gold at %v", got)
			}
		})
	}
}

// Item 2, the resume point: stored builds are restored as of the resume
// point, never as of the last ledger gold folded. Resuming at 15, Blend's
// build is the one recorded at 10, not the later record at 18.
func TestRealAdaptersStoredBuildsRestoredAsOfTheResumePoint(t *testing.T) {
	t.Parallel()
	blend := realCases[0]
	recs := []bindings.ConfigRecord{buildRecordAt(blend, blend.build, 10), buildRecordAt(blend, buildUnknown, 18)}
	r := newRealRun(t, map[int64][]ledgerChange{16: {blend.write(t)}}, 15, 16)
	r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return recs, nil }
	if err := r.svc.seedConfigState(context.Background(), 15); err != nil {
		t.Fatal(err)
	}
	reg, _ := r.svc.Registry.Get(blend.protocol)
	if reg.hold != nil {
		t.Fatalf("held on a build recorded after the resume point: %v", reg.hold.Refusal)
	}
	if got := reg.priorState.Builds[blend.contract]; got.Executable != blend.build || got.Ledger != 10 {
		t.Fatalf("restored build = %+v, want the one recorded at 10", got)
	}
	r.fold(t, 16, 16)
	requireFolding(t, r, blend.protocol)
}

// Item 3: the first start on existing gold. The builds table is empty and
// there is no builds marker. Every watched contract's build is read before
// anything folds and persisted with the first folded ledger; no healthy
// protocol holds. Without an endpoint the start fails and names the
// migration step, instead of holding every protocol at its first write.
func TestRealAdaptersFirstStartOnExistingGold(t *testing.T) {
	t.Parallel()
	var writes []ledgerChange
	builds, modified := map[int]string{}, map[int]uint32{}
	for i, c := range realCases {
		writes = append(writes, c.write(t))
		builds[i], modified[i] = c.build, 5
	}
	for _, withEndpoint := range []bool{true, false} {
		withEndpoint := withEndpoint
		t.Run(map[bool]string{true: "endpoint", false: "no_endpoint"}[withEndpoint], func(t *testing.T) {
			t.Parallel()
			r := newRealRun(t, map[int64][]ledgerChange{21: writes}, 20, 21)
			r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) { return nil, nil }
			r.svc.buildsMarkerReader = func(context.Context, string) (int64, bool, error) { return 0, false, nil }
			if withEndpoint {
				r.svc.BuildSeeder = NewLedgerEntryBuildSeeder(endpointWith(t, 40, builds, modified))
			}
			err := r.svc.seedConfigState(context.Background(), 20)
			if !withEndpoint {
				// RULE.md A6, as above.
				if err != nil || len(r.svc.needSeed) == 0 {
					t.Fatalf("first start without an endpoint: err = %v need seed = %v, want a start that holds and names the seed step", err, r.svc.needSeed)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r.fold(t, 21, 21)
			for _, c := range realCases {
				requireFolding(t, r, c.protocol)
				if got := r.buildRows(c.protocol)[21]; len(got) != 1 {
					t.Fatalf("%s: verified build not persisted with the first folded ledger: %v", c.protocol, r.buildRows(c.protocol))
				}
			}
		})
	}
}

func protocolEntry(raw string, lastModified uint32) protocol.LedgerEntryResult {
	return protocol.LedgerEntryResult{DataXDR: raw, LastModifiedLedger: lastModified}
}

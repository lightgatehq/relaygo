package relay

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// fakeEntries is a GetLedgerEntries endpoint at ledger latest, serving the
// instance of each real case it was given, last modified at the given ledger.
type fakeEntries struct {
	latest  uint32
	entries []protocol.LedgerEntryResult
	err     error
	calls   int
}

func newFakeEntries(t *testing.T, latest uint32, modified map[int]uint32) *fakeEntries {
	t.Helper()
	f := &fakeEntries{latest: latest}
	for i, lm := range modified {
		c := realCases[i]
		entry := instanceEntry(t, c.hash(t), c.build)
		raw, err := xdr.MarshalBase64(entry.Data)
		if err != nil {
			t.Fatal(err)
		}
		f.entries = append(f.entries, protocol.LedgerEntryResult{DataXDR: raw, LastModifiedLedger: lm})
	}
	return f
}

func (f *fakeEntries) Close() error { return nil }

func (f *fakeEntries) GetLedgerEntries(_ context.Context, _ protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	f.calls++
	if f.err != nil {
		return protocol.GetLedgerEntriesResponse{}, f.err
	}
	return protocol.GetLedgerEntriesResponse{LatestLedger: f.latest, Entries: f.entries}, nil
}

// An entry is accepted only when it was last modified at or before the
// ledger being folded: a newer one says nothing about that ledger.
func TestSeederAcceptsOnlyEntriesNoNewerThanTheLedger(t *testing.T) {
	t.Parallel()
	f := newFakeEntries(t, 200, map[int]uint32{0: 100, 1: 101})
	got, err := NewLedgerEntryBuildSeeder(f).SeedBuilds(context.Background(), []string{realCases[0].contract, realCases[1].contract}, 100)
	if err != nil {
		t.Fatal(err)
	}
	if b, ok := got[realCases[0].contract]; !ok || b.Executable != realCases[0].build || b.Ledger != 100 {
		t.Fatalf("entry modified at the ledger: %+v %v", b, ok)
	}
	if b, ok := got[realCases[1].contract]; ok {
		t.Fatalf("entry modified after the ledger accepted: %+v", b)
	}
}

// Item 5: an endpoint whose latest ledger is behind the ledger being folded
// cannot vouch for it, even for an entry modified long before.
func TestSeederRefusesAnEndpointBehindTheLedger(t *testing.T) {
	t.Parallel()
	f := newFakeEntries(t, 99, map[int]uint32{0: 50})
	got, err := NewLedgerEntryBuildSeeder(f).SeedBuilds(context.Background(), []string{realCases[0].contract}, 100)
	if err == nil {
		t.Fatalf("seeded %v from an endpoint at 99 for ledger 100", got)
	}
}

// Items 4 and 5 with the real adapters: a write to Aquarius's pool, whose
// instance the relay has not seen, needs a seeded build. When the endpoint
// is down (after retries) or behind, Aquarius alone holds as a missing build;
// Blend, whose instance arrives in the same ledger, folds. An endpoint that
// recovers within the retries seeds the build and nothing holds.
func TestRealAdaptersSeederFailureHoldsOnlyThatProtocol(t *testing.T) {
	blend, aqua := realCases[0], realCases[1]
	script := map[int64][]ledgerChange{10: {blend.instance(t, blend.build), blend.write(t), aqua.write(t)}, 11: {blend.write(t)}}
	saved := seedRetryDelays
	seedRetryDelays = []time.Duration{0, 0}
	t.Cleanup(func() { seedRetryDelays = saved })

	for _, tc := range []struct {
		name     string
		endpoint *fakeEntries
		held     bool
	}{
		{"down", &fakeEntries{err: errors.New("connection refused")}, true},
		{"behind", newFakeEntries(t, 9, map[int]uint32{1: 5}), true},
		{"up", newFakeEntries(t, 50, map[int]uint32{1: 5}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRealRun(t, script, 10, 11)
			r.svc.BuildSeeder = NewLedgerEntryBuildSeeder(tc.endpoint)
			r.fold(t, 10, 11)
			requireFolding(t, r, blend.protocol)
			if got := r.buildRows(blend.protocol)[10]; len(got) != 1 {
				t.Fatalf("blend's verified build not persisted: %v", r.buildRows(blend.protocol))
			}
			if tc.held {
				requireHeld(t, r, aqua.protocol, versions.ReasonMissing, 10)
				if tc.endpoint.err != nil && tc.endpoint.calls != 1+len(seedRetryDelays) {
					t.Fatalf("endpoint called %d times, want %d (retried)", tc.endpoint.calls, 1+len(seedRetryDelays))
				}
				return
			}
			requireFolding(t, r, aqua.protocol)
			if got := r.buildRows(aqua.protocol)[10]; len(got) != 1 {
				t.Fatalf("seeded build not persisted: %v", r.buildRows(aqua.protocol))
			}
		})
	}
}

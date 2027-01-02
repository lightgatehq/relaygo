package relay

import (
	"context"
	"errors"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"

	"github.com/orion/lightgate-relay/internal/db"
)

type fakeLake struct {
	bundles map[int64]*db.RawLedgerBundle
	fail    bool
	reads   int
}

func (f *fakeLake) ReadBundles(_ context.Context, from, to int64) ([]*db.RawLedgerBundle, error) {
	if f.fail {
		return nil, errors.New("lake down")
	}
	var out []*db.RawLedgerBundle
	for seq := from; seq <= to && len(out) < 3; seq++ {
		b, ok := f.bundles[seq]
		if !ok {
			return nil, errors.New("missing ledger")
		}
		f.reads++
		out = append(out, b)
	}
	return out, nil
}
func (f *fakeLake) Close() {}

type fixedSeeder struct {
	builds versions.Builds
	err    error
}

func (s fixedSeeder) SeedBuilds(context.Context, []string, int64) (versions.Builds, error) {
	out := versions.Builds{}
	for id, b := range s.builds {
		out[id] = b
	}
	return out, s.err
}

// A contract the endpoint reports as written after the ledger (a price feed
// rewrites its instance every round) is read from the ledger lake: its last
// instance write at or before the ledger, never a later one, and nothing
// when that write is older than the window.
func TestLakeFallbackSeederReadsTheInstanceInForceAtTheLedger(t *testing.T) {
	feedA, feedB := realCases[0], realCases[1] // two contracts standing in for the two feeds
	const buildA1, buildA2, buildB = "a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e", buildUnknown, "12fca5a7a96577273b6d4184cf9c984036cda0e8f0594747e7b2933dced37ee6"
	script := ledgerScript{
		12: {"x": {feedA.instance(t, buildA1)}},
		13: {"x": {feedB.instance(t, buildB)}},
		14: {"x": {feedA.instance(t, buildA2)}},
	}
	lake := &fakeLake{bundles: map[int64]*db.RawLedgerBundle{}}
	for _, b := range bundlesFor(t, 2, 16, script) {
		lake.bundles[b.LedgerSeq] = b
	}
	open := func(context.Context) (LakeLedgerReader, error) { return lake, nil }
	both := []string{feedA.contract, feedB.contract}

	s := NewLakeFallbackSeeder(fixedSeeder{}, open, network.TestNetworkPassphrase, 100, nil)
	got, err := s.SeedBuilds(context.Background(), both, 13)
	if err != nil {
		t.Fatal(err)
	}
	want := versions.Builds{feedA.contract: {Executable: buildA1, Ledger: 12}, feedB.contract: {Executable: buildB, Ledger: 13}}
	if len(got) != 2 || got[feedA.contract] != want[feedA.contract] || got[feedB.contract] != want[feedB.contract] {
		t.Fatalf("at 13: %v, want %v (the upgrade at 14 is after the ledger)", got, want)
	}
	if got, _ := s.SeedBuilds(context.Background(), both, 15); got[feedA.contract] != (bindings.ContractBuild{Executable: buildA2, Ledger: 14}) {
		t.Fatalf("at 15: feed A %v, want its upgrade at 14", got[feedA.contract])
	}

	// A window that does not reach the last write leaves the contract unverified.
	short := NewLakeFallbackSeeder(fixedSeeder{}, open, network.TestNetworkPassphrase, 2, nil)
	got, err = short.SeedBuilds(context.Background(), both, 15)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got[feedB.contract]; ok || got[feedA.contract].Ledger != 14 {
		t.Fatalf("window (13,15]: %v, want feed A at 14 and feed B unverified (written at 13)", got)
	}

	// The endpoint's own answer is kept and not re-read.
	primary := fixedSeeder{builds: versions.Builds{feedB.contract: {Executable: buildB, Ledger: 9}}}
	got, _ = NewLakeFallbackSeeder(primary, open, network.TestNetworkPassphrase, 100, nil).SeedBuilds(context.Background(), both, 13)
	if got[feedB.contract].Ledger != 9 || got[feedA.contract].Ledger != 12 {
		t.Fatalf("endpoint + lake: %v", got)
	}

	// An endpoint failure is the seeder's failure (nothing says which
	// contracts were last written before the window); a lake failure leaves
	// the lake's contracts unverified.
	if _, err := NewLakeFallbackSeeder(fixedSeeder{err: errors.New("rpc down")}, open, network.TestNetworkPassphrase, 100, nil).SeedBuilds(context.Background(), both, 13); err == nil {
		t.Fatal("rpc down: want the error")
	}
	down := func(context.Context) (LakeLedgerReader, error) { return &fakeLake{fail: true}, nil }
	got, err = NewLakeFallbackSeeder(primary, down, network.TestNetworkPassphrase, 100, nil).SeedBuilds(context.Background(), both, 13)
	if err != nil || len(got) != 1 || got[feedB.contract].Ledger != 9 {
		t.Fatalf("lake down: (%v, %v), want only the endpoint's build", got, err)
	}
}

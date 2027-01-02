package relay

import (
	"context"
	"errors"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/network"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

type rpcDown struct{}

func (rpcDown) SeedBuilds(context.Context, []string, int64) (versions.Builds, error) {
	return nil, errors.New("rpc down")
}

func (e *e2e) lake(maxGap int64) GapVerifier {
	byLedger := map[int64]*db.RawLedgerBundle{}
	for _, b := range e.bundles {
		byLedger[b.LedgerSeq] = b
	}
	open := func(context.Context) (LakeLedgerReader, error) { return &fakeLake{bundles: byLedger}, nil }
	return NewLakeGapVerifier(open, network.TestNetworkPassphrase, maxGap)
}

func (e *e2e) storedBuild(protocol, contract string) string {
	e.t.Helper()
	var exec string
	err := e.pool.QueryRow(context.Background(), `SELECT coalesce((SELECT executable FROM relay_contract_builds
		WHERE protocol = $1 AND contract_id = $2 ORDER BY ledger DESC, removed DESC LIMIT 1), '')`, protocol, contract).Scan(&exec)
	if err != nil {
		e.t.Fatal(err)
	}
	return exec
}

func (e *e2e) latestBuildRemoved(protocol, contract string) bool {
	e.t.Helper()
	var removed bool
	if err := e.pool.QueryRow(context.Background(), `SELECT coalesce((SELECT removed FROM relay_contract_builds
		WHERE protocol = $1 AND contract_id = $2 ORDER BY ledger DESC, removed DESC LIMIT 1), false)`, protocol, contract).Scan(&removed); err != nil {
		e.t.Fatal(err)
	}
	return removed
}

// rollback: an enforcing relay folds 10..13, a relay without enforcement
// (the old image) then folds 14..15 (here: the cursor moves, the builds
// marker does not).
func rolledBack(t *testing.T, upgrades map[int64]string) *e2e {
	e := newE2E(t, 18, upgrades)
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	return e
}

// After a rollback, with the ledger-entry endpoint down, the range the old
// image folded is checked in the ledger lake: nothing is trusted unread and
// nothing blocks the start. An upgrade in the range to an unapproved build
// holds that protocol alone; the others fold on.
func TestRollbackGapIsCheckedInTheLakeWithTheEndpointDown(t *testing.T) {
	e := rolledBack(t, map[int64]string{14: buildUnknown})
	s, err := e.run(e2eOpt{end: 18, seeder: rpcDown{}, gap: e.lake(100)})
	if err != nil {
		t.Fatalf("start after a rollback with the endpoint down failed: %v", err)
	}
	blend, _ := s.Registry.Get("blend")
	if blend.hold == nil {
		t.Fatal("blend folded the unapproved build installed during the rollback")
	}
	for _, id := range []string{"aquarius", "soroswap", "fxdao"} {
		reg, _ := s.Registry.Get(id)
		if reg.hold != nil {
			t.Errorf("%s held after a rollback that changed none of its contracts: %v", id, reg.hold.Refusal)
		}
	}
	if m, _ := e.cursor("main"); m != 18 {
		t.Errorf("main cursor %d, want 18: the other protocols fold on", m)
	}
	if got := e.storedBuild("blend", realCases[0].contract); got != buildUnknown {
		t.Errorf("blend's stored build is %q, want the build the lake shows at 14 (%s)", got, buildUnknown)
	}
}

// The same rollback without an upgrade: the lake shows no instance change
// in the range, so every stored build is verified at the resume point and
// nothing holds.
func TestRollbackGapWithoutUpgradeVerifiesEveryBuild(t *testing.T) {
	e := rolledBack(t, nil)
	s, err := e.run(e2eOpt{end: 18, seeder: rpcDown{}, gap: e.lake(100)})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range realCases {
		reg, _ := s.Registry.Get(c.protocol)
		if reg.hold != nil {
			t.Errorf("%s held: %v", c.protocol, reg.hold.Refusal)
		}
	}
	if m, _ := e.cursor("main"); m != 18 {
		t.Errorf("main cursor %d, want 18", m)
	}
}

// Without the lake (or with a range longer than it reads) and with the
// endpoint down, the start still does not fail, and no stored build is
// trusted unread: each is removed at the resume point, so the first write
// that depends on it refuses and holds its protocol.
func TestRollbackWithNoLakeAndEndpointDownTrustsNothing(t *testing.T) {
	for name, gap := range map[string]func(*e2e) GapVerifier{
		"no lake":      func(*e2e) GapVerifier { return nil },
		"gap too long": func(e *e2e) GapVerifier { return e.lake(1) },
	} {
		t.Run(name, func(t *testing.T) {
			e := rolledBack(t, map[int64]string{14: buildUnknown})
			s, err := e.run(e2eOpt{end: 18, seeder: rpcDown{}, gap: gap(e)})
			if err != nil {
				t.Fatalf("start failed: %v", err)
			}
			blend, _ := s.Registry.Get("blend")
			if blend.hold == nil {
				t.Fatal("blend folded with no verified build")
			}
			if !e.latestBuildRemoved("blend", realCases[0].contract) {
				t.Error("blend's stored build was left in place after it could not be verified")
			}
		})
	}
}

// A pinned start's hold survives the next start: the builds stored before
// the start are removed at start-1, so neither the next start nor the
// catch-up restores the pre-gap build.
func TestPinnedStartHoldSurvivesTheNextStart(t *testing.T) {
	e := newE2E(t, 18, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	seeder := entriesSeeder{}
	for _, c := range realCases {
		seeder[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
	}
	seeder[realCases[0].contract] = bindings.ContractBuild{Executable: buildUnknown, Ledger: 14}
	// A start at 16 with the cursor at 13 skips ledgers: an operator-only
	// replay that binds no trust (RULE.md E6). The unapproved build it meets
	// stops it (A7) with nothing written; the hold belongs to the next
	// normal start, which re-verifies from the cursor.
	before := e.e6TrustState()
	if _, err := e.run(e2eOpt{start: 16, end: 16, seeder: seeder}); !errors.Is(err, orion.ErrBindsNoTrust) {
		t.Fatalf("pinned start past the cursor over an unapproved build: err = %v, want ErrBindsNoTrust", err)
	}
	if after := e.e6TrustState(); after != before {
		t.Fatalf("the stopped pinned start wrote trust:\nbefore %s\nafter  %s", before, after)
	}
	e.requireMain(13)
	for i := 0; i < 2; i++ {
		e.exec(`TRUNCATE relay_fold_checkpoints`)
		s := e.mustRun(e2eOpt{end: 18, seeder: seeder})
		if r, _ := s.Registry.Get("blend"); r.hold == nil {
			t.Fatalf("restart %d after the pinned start cleared the hold", i+1)
		}
	}
}

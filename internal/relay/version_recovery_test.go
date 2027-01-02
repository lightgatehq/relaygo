package relay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// The hold's durability, visibility and recovery, through the fold path.

// heldScript: the protocol's contract is created on an approved build at
// 10, upgraded to an unknown build at 11, and written at 12 and 13.
func heldScript(t *testing.T, pc protocolCase) ledgerScript {
	return ledgerScript{
		10: {pc.protocol: pc.create(t, buildApproved)},
		11: {pc.protocol: append(pc.upgrade(t, buildUnknown), pc.write(t)...)},
		12: {pc.protocol: pc.write(t)},
		13: {pc.protocol: pc.write(t)},
	}
}

func heldNow(r *enforcementRun, protocol string) bool {
	reg, _ := r.svc.Registry.Get(protocol)
	return reg.hold != nil
}

// Item 3: the hold takes effect only once the ledgers before it are
// committed and its frontier is recorded. A transient failure of either
// write leaves the protocol unheld and stops the fold with the error; the
// refused ledger is re-folded and refused again, and the hold is then
// recorded. The lost-hold case this pins: with the protocol marked held
// before the writes, the error dropped the frontier while the held flag
// let the next attempt skip the protocol and commit the main cursor past
// the refusal with no frontier, so the held range was never caught up.
func TestVersionHoldIsDurableBeforeItTakesEffect(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	for _, fail := range []string{"flush", "frontier"} {
		fail := fail
		t.Run(fail, func(t *testing.T) {
			t.Parallel()
			allow := allowFor(enforcementCases, nil)
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allow)}, bundlesFor(t, 10, 13, heldScript(t, pc)))
			// Batch so ledger 10 is still buffered when 11 is refused.
			r.svc.Config.Replay.PersistBatchLedgers = 10
			persist, advance := r.svc.persistBatchFn, r.svc.advanceCursor
			failing := true
			r.svc.persistBatchFn = func(ctx context.Context, cursor int64, batch []orion.LedgerPersist) error {
				if fail == "flush" && failing {
					failing = false
					return errors.New("transient: connection reset")
				}
				return persist(ctx, cursor, batch)
			}
			r.svc.advanceCursor = func(ctx context.Context, name, kind string, ledger int64, closeTime time.Time) error {
				if fail == "frontier" && failing && strings.Contains(name, ":version_hold:") {
					failing = false
					return errors.New("transient: connection reset")
				}
				return advance(ctx, name, kind, ledger, closeTime)
			}
			bundles := r.svc.Repo.(*fakeBronzeRepo).bundles
			if err := r.svc.processBundle(context.Background(), bundles[0]); err != nil {
				t.Fatal(err)
			}
			if err := r.svc.processBundle(context.Background(), bundles[1]); err == nil {
				t.Fatal("refused ledger with a failing hold write must stop the fold")
			}
			if heldNow(r, pc.protocol) {
				t.Fatal("protocol marked held although its hold was not recorded")
			}
			if snap := r.svc.Health.Snapshot(); len(snap.VersionRefusals) != 0 {
				t.Fatalf("health shows a hold that was not recorded: %v", snap.VersionRefusals)
			}
			// The relay restarts from its last committed cursor and re-folds 11.
			if err := r.svc.processBundle(context.Background(), bundles[1]); err != nil {
				t.Fatalf("re-fold of the refused ledger: %v", err)
			}
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 11)
			if got := r.holdWrites(pc.protocol); !equalLedgers(got, []int64{10}) {
				t.Fatalf("hold frontier writes = %v, want [10]", got)
			}
			if got := r.goldLedgers(pc.protocol); !equalLedgers(got, []int64{10}) {
				t.Fatalf("gold ledgers = %v, want [10] committed before the frontier", got)
			}
		})
	}
}

// Item 4: a held protocol is visible without reading logs. The health
// snapshot reads degraded and names the frontier. When every protocol the
// relay folds is held, the main cursor (and the fold freshness the API
// derives the served ledger and its lag from) stays at the last ledger
// anything folded, instead of advancing over ledgers nothing folded.
func TestVersionHeldIsVisible(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	t.Run("only_protocol_held", func(t *testing.T) {
		t.Parallel()
		r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 10, 13, heldScript(t, pc)))
		r.fold(t, 10, 13)
		var maxCursor int64
		for _, c := range *r.cursors {
			if c.name == "batch" && c.ledger > maxCursor {
				maxCursor = c.ledger
			}
		}
		if maxCursor != 10 {
			t.Fatalf("main cursor committed to %d with its only protocol held from 11, want 10", maxCursor)
		}
		snap := r.svc.Health.Snapshot()
		if snap.Status != "degraded" || snap.HeldFrontiers[pc.protocol] != 10 {
			t.Fatalf("health status=%q held_frontiers=%v, want degraded and %s=10", snap.Status, snap.HeldFrontiers, pc.protocol)
		}
	})
	t.Run("one_of_two_held", func(t *testing.T) {
		t.Parallel()
		other := enforcementCases[1]
		script := heldScript(t, pc)
		script[10][other.protocol] = other.create(t, buildApproved)
		for seq := int64(11); seq <= 13; seq++ {
			script[seq][other.protocol] = other.write(t)
		}
		allow := allowFor(enforcementCases, nil)
		r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allow), other.registration(t, allow)}, bundlesFor(t, 10, 13, script))
		r.fold(t, 10, 13)
		snap := r.svc.Health.Snapshot()
		if snap.Status != "degraded" || snap.HeldFrontiers[pc.protocol] != 10 {
			t.Fatalf("health status=%q held_frontiers=%v, want degraded and %s=10", snap.Status, snap.HeldFrontiers, pc.protocol)
		}
		if _, ok := snap.HeldFrontiers[other.protocol]; ok {
			t.Fatal("healthy protocol reported held")
		}
	})
}

// Item 5: a catch-up that fails for a reason other than a refusal holds only
// that protocol; the other held protocol is caught up and rejoins.
func TestVersionCatchUpFailureHoldsOnlyThatProtocol(t *testing.T) {
	t.Parallel()
	a, b := enforcementCases[0], enforcementCases[1]
	script := ledgerScript{10: {a.protocol: a.create(t, buildApproved), b.protocol: b.create(t, buildApproved)}}
	for seq := int64(11); seq <= 13; seq++ {
		script[seq] = map[string][]ledgerChange{a.protocol: a.write(t), b.protocol: b.write(t)}
	}
	allow := allowFor(enforcementCases, nil)
	r := newEnforcementRun(t, []*AdapterRegistration{a.registration(t, allow), b.registration(t, allow)}, bundlesFor(t, 10, 13, script))
	r.svc.holdFrontierReader = func(_ context.Context, name string) (int64, bool, error) {
		if name == holdCursorName("main", a.protocol) || name == holdCursorName("main", b.protocol) {
			return 10, true, nil
		}
		return 0, false, nil
	}
	r.svc.loadConfigFn = func(context.Context) ([]bindings.ConfigRecord, error) {
		return []bindings.ConfigRecord{a.buildRecord(t, buildApproved), b.buildRecord(t, buildApproved)}, nil
	}
	// The catch-up registry cannot build a's registration (a transient
	// failure for this test's purpose).
	r.svc.RegistryFactory = func() (*Registry, error) {
		reg := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
		reg.add(b.registration(t, allow))
		return reg, nil
	}
	var cleared []string
	r.svc.clearCursorFn = func(_ context.Context, name string) error {
		cleared = append(cleared, name)
		return nil
	}
	if err := r.svc.resumeHeldProtocols(context.Background(), 13); err != nil {
		t.Fatalf("a failed catch-up must not stop the relay: %v", err)
	}
	ra, _ := r.svc.Registry.Get(a.protocol)
	if ra.hold == nil || ra.hold.Refusal.Reason != reasonCatchUpFailed || ra.holdFrontier == nil || *ra.holdFrontier != 10 {
		t.Fatalf("failed catch-up: hold=%+v frontier=%v, want held catch_up_failed at frontier 10", ra.hold, ra.holdFrontier)
	}
	if rb, _ := r.svc.Registry.Get(b.protocol); rb.hold != nil {
		t.Fatalf("the other protocol must catch up, held: %v", rb.hold.Refusal)
	}
	if got := r.goldLedgers(b.protocol); !equalLedgers(got, []int64{11, 12, 13}) {
		t.Fatalf("caught-up protocol gold = %v, want [11 12 13]", got)
	}
	if !equalStrings(cleared, []string{holdCursorName("main", b.protocol)}) {
		t.Fatalf("cleared hold rows = %v, want only %s", cleared, b.protocol)
	}
	if snap := r.svc.Health.Snapshot(); snap.VersionRefusals[a.protocol] == "" || snap.VersionRefusals[b.protocol] != "" {
		t.Fatalf("health refusals = %v", snap.VersionRefusals)
	}
}

// Item 5: a rollback to a relay that does not honour the hold folds the held
// protocol past its frontier, leaving a gap or unchecked rows the frontier
// knows nothing about. The next enforcing start sees the protocol's health
// row healthy past the frontier and keeps it held without catching up; the
// held range must be rebuilt with a pinned re-fold. The overrun survives the
// next start too (the degraded row it writes names the reason).
func TestVersionHoldOverrunIsNotCaughtUp(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	for _, row := range []orion.AdapterHealthRow{
		{Status: "healthy", LastSyncLedger: 12},
		{Status: "degraded", LastSyncLedger: 11, Error: "contract version refused: protocol=x reason=" + string(reasonHoldOverrun)},
		// The row an overrun hold itself writes (announceHold at frontier+1,
		// with the hold marker): it looks like a hold's own row, and only its
		// reason keeps the overrun on the next start.
		{Status: "degraded", LastSyncLedger: 11, Error: holdMarker(10) + ": " + (&versions.RefusedError{Protocol: pc.protocol, Ledger: 11, Reason: reasonHoldOverrun}).Error()},
		// A relay without the hold folded past the frontier and failed
		// there: its row is degraded too, but it is not the hold's.
		{Status: "degraded", LastSyncLedger: 12, Error: "project state: rpc timeout"},
		{Status: "degraded", LastSyncLedger: 11, Error: "project state: rpc timeout"},
	} {
		row := row
		t.Run(fmt.Sprintf("%s_%d_%s", row.Status, row.LastSyncLedger, strings.Fields(row.Error + " -")[0]), func(t *testing.T) {
			t.Parallel()
			allow := allowFor(enforcementCases, nil)
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allow)}, bundlesFor(t, 10, 13, heldScript(t, pc)))
			r.svc.holdFrontierReader = func(context.Context, string) (int64, bool, error) { return 10, true, nil }
			r.svc.adapterHealthReader = func(context.Context, string) (orion.AdapterHealthRow, bool, error) { return row, true, nil }
			r.svc.RegistryFactory = func() (*Registry, error) {
				t.Fatal("an overrun hold must not be caught up")
				return nil, nil
			}
			r.svc.clearCursorFn = func(context.Context, string) error {
				t.Fatal("an overrun hold row must not be deleted")
				return nil
			}
			if err := r.svc.resumeHeldProtocols(context.Background(), 13); err != nil {
				t.Fatal(err)
			}
			reg, _ := r.svc.Registry.Get(pc.protocol)
			if reg.hold == nil || reg.hold.Refusal.Reason != reasonHoldOverrun {
				t.Fatalf("hold = %+v, want hold_overrun", reg.hold)
			}
		})
	}
}

// Item 5: a pinned re-fold from at or before the ledger after a protocol's
// frontier rebuilds its held range; once it commits past the frontier with
// the protocol healthy, the hold row is deleted. A re-fold that starts later
// than that, or that is refused again, keeps the row.
func TestVersionPinnedRefoldClearsHold(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	approvedScript := func() ledgerScript {
		s := ledgerScript{10: {pc.protocol: pc.create(t, buildApproved)}}
		for seq := int64(11); seq <= 13; seq++ {
			s[seq] = map[string][]ledgerChange{pc.protocol: pc.write(t)}
		}
		return s
	}
	for _, tc := range []struct {
		name   string
		start  int64
		script ledgerScript
		clear  bool
	}{
		{"covers_frontier", 10, approvedScript(), true},
		{"starts_after_frontier", 12, approvedScript(), false},
		{"refused_again", 10, heldScript(t, pc), false},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newEnforcementRun(t, []*AdapterRegistration{pc.registration(t, allowFor(enforcementCases, nil))}, bundlesFor(t, 10, 13, tc.script))
			if tc.start > 10 {
				r.svc.Registry.byAdapterID[pc.protocol].priorState = &bindings.LedgerState{Builds: versions.Builds{pc.contract(t): {Executable: buildApproved}}}
			}
			r.svc.holdFrontierReader = func(context.Context, string) (int64, bool, error) { return 10, true, nil }
			var cleared []string
			r.svc.clearCursorFn = func(_ context.Context, name string) error {
				cleared = append(cleared, name)
				return nil
			}
			if err := r.svc.adoptHoldsForPinnedRefold(context.Background(), tc.start); err != nil {
				t.Fatal(err)
			}
			r.fold(t, tc.start, 13)
			if got := len(cleared) == 1; got != tc.clear {
				t.Fatalf("cleared = %v, want cleared=%v", cleared, tc.clear)
			}
		})
	}
}

// Item 9: a contract discovered in a ledger whose fold the version gate
// refuses is not recorded in gold; one whose fold passes is recorded after
// the fold.
func TestVersionDiscoveryRecordedOnlyAfterGatePasses(t *testing.T) {
	t.Parallel()
	pc := enforcementCases[0]
	for _, build := range []string{buildApproved, buildUnknown} {
		build := build
		t.Run(build[:8], func(t *testing.T) {
			t.Parallel()
			script := ledgerScript{11: {pc.protocol: pc.create(t, build)}}
			reg := pc.registration(t, allowFor(enforcementCases, nil))
			reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
				if meta.LedgerSequence() != 11 {
					return nil, nil
				}
				return []DiscoveredContract{{ContractID: pc.contract(t), Kind: "pool", FactoryID: "factory", LedgerSeq: 11}}, nil
			}
			r := newEnforcementRun(t, []*AdapterRegistration{reg}, bundlesFor(t, 11, 11, script))
			var recorded []string
			r.svc.upsertDiscoveredFn = func(_ context.Context, protocol string, writes []orion.DiscoveredContractWrite) error {
				if heldNow(r, pc.protocol) {
					t.Error("discovery recorded for a held protocol")
				}
				for _, w := range writes {
					recorded = append(recorded, w.ContractID)
				}
				return nil
			}
			r.fold(t, 11, 11)
			if build == buildApproved {
				if !equalStrings(recorded, []string{pc.contract(t)}) {
					t.Fatalf("recorded = %v, want the discovered contract", recorded)
				}
				return
			}
			requireRefusal(t, r, pc, versions.ReasonUnknown, buildUnknown, 11)
			if len(recorded) != 0 {
				t.Fatalf("discovery of a refused contract reached gold: %v", recorded)
			}
		})
	}
}

// The row a hold writes (its marker, at the refused ledger) is the one row
// past the frontier that is not an overrun.
func TestOverranRecognisesOnlyTheHoldsOwnRow(t *testing.T) {
	t.Parallel()
	own := orion.AdapterHealthRow{Status: "degraded", LastSyncLedger: 11, Error: holdMarker(10) + ": contract version refused"}
	if overran(own, 10) {
		t.Fatal("the hold's own row read as an overrun")
	}
	if !overran(orion.AdapterHealthRow{Status: "degraded", LastSyncLedger: 11, Error: holdMarker(9) + ": x"}, 10) {
		t.Fatal("another hold's marker passed")
	}
	if overran(orion.AdapterHealthRow{Status: "healthy", LastSyncLedger: 10}, 10) {
		t.Fatal("a row at the frontier read as an overrun")
	}
}

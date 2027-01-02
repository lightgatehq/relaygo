package relay

import (
	"context"
	"errors"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// e6TrustState is every trust row a run can write (RULE.md E6): build rows
// and tombstones, exclusion records, hold frontiers with their freshness and
// bindings, and the builds marker.
func (e *e2e) e6TrustState() string {
	e.t.Helper()
	var out string
	err := e.pool.QueryRow(context.Background(), `SELECT concat_ws(' | ',
		(SELECT string_agg(entity_key||'@'||ledger||':'||removed, ',' ORDER BY entity_key, ledger) FROM relay_contract_builds),
		(SELECT string_agg(entity_key||'@'||ledger||':'||removed, ',' ORDER BY entity_key, ledger) FROM relay_contract_exclusions),
		(SELECT string_agg(name||'@'||ledger||':'||coalesce(bound_generation,'-'), ',' ORDER BY name) FROM cursors WHERE name LIKE '%:version_hold:%' OR name LIKE '%:contract_builds'),
		(SELECT string_agg(cursor_name||'@'||last_indexed_ledger, ',' ORDER BY cursor_name) FROM relay_fold_freshness WHERE cursor_name LIKE '%:version_hold:%'),
		(SELECT string_agg(protocol||'/'||purpose||'='||cursor_name, ',' ORDER BY protocol, purpose) FROM protocol_cursor_bindings))`).Scan(&out)
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func e6GoodSeeder() entriesSeeder {
	s := entriesSeeder{}
	for _, c := range realCases {
		s[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
	}
	return s
}

// RULE.md E6: a run that writes no gold, runs in chunks, back-fills below the
// cursor or starts past it stores and binds no trust. Every case folds past a
// verified start (builds seeded, which it may not store) and reaches blend's
// unknown build at 17 or not; none may change a trust row. A run that would
// hold stops with ErrBindsNoTrust. The marker it leaves is bound only if the
// cursor did not move.
func TestE6NoTrustRunsWriteNoTrust(t *testing.T) {
	cases := []struct {
		name    string
		o       e2eOpt
		noGold  bool
		reaches bool // reaches the refusal at 17
	}{
		{"sprint pinned", e2eOpt{start: 15, end: 20}, true, true},
		{"sprint resume", e2eOpt{end: 20}, true, true},
		{"chunked", e2eOpt{start: 15, end: 20, chunks: 2}, false, true},
		{"partial backfill", e2eOpt{start: 11, end: 12}, false, false},
		{"start past the cursor", e2eOpt{start: 16, end: 20}, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newE2E(t, 20, map[int64]string{17: buildUnknown})
			e.mustRun(e2eOpt{start: 10, end: 14})
			before := e.e6TrustState()
			cur0, _ := e.cursor("main")
			c.o.seeder = e6GoodSeeder()
			s := e.service(c.o)
			if c.noGold {
				no := false
				s.Config.Replay.GoldWrites = &no
			}
			err := s.Run(context.Background())
			t.Logf("run: %v", err)
			switch {
			case !c.reaches && err != nil:
				t.Fatalf("run failed: %v", err)
			case c.reaches && err == nil:
				t.Errorf("run passed blend's refusal at 17 without a hold it may not write")
			case c.reaches && !errors.Is(err, orion.ErrBindsNoTrust) && !errors.As(err, new(*versions.RefusedError)):
				t.Errorf("run stopped for another reason: %v", err)
			}
			if after := e.e6TrustState(); after != before {
				t.Errorf("trust rows changed:\n before %s\n after  %s", before, after)
			}
			cur1, _ := e.cursor("main")
			_, bound, err := s.Store.BuildsVerifiedThrough(context.Background(), "main")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("cursor %d -> %d, marker bound %v", cur0, cur1, bound)
			if cur1 != cur0 && bound {
				t.Errorf("cursor moved %d -> %d and the marker is still bound", cur0, cur1)
			}
		})
	}
}

// The teeth of e6TrustState: a writing run over the same chain does write
// trust (the hold of blend at 17).
func TestE6WritingRunWritesTrust(t *testing.T) {
	e := newE2E(t, 20, map[int64]string{17: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 14})
	before := e.e6TrustState()
	e.mustRun(e2eOpt{end: 20, seeder: e6GoodSeeder()})
	if after := e.e6TrustState(); after == before {
		t.Fatalf("a writing run through a refusal left the trust rows as they were: %s", after)
	}
}

// RULE.md E6: a run that binds no trust does not move a version hold's
// cursor either. Blend is held at 16 (its refusal at 17) by a normal run;
// a resume that writes no gold, under a list that now approves the build,
// catches the held protocol up from its frontier. The catch-up writes under
// the hold cursor, which is trust: it must leave every trust row, the hold
// frontier included, where it was (the next writing start catches up).
func TestE6NoTrustRunCatchUpWritesNoHoldCursor(t *testing.T) {
	e := newE2E(t, 24, map[int64]string{17: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 14})
	e.mustRun(e2eOpt{end: 20, seeder: e6GoodSeeder()})
	e.requireHeldAt("blend", 16)
	// The resume from the cursor (not from a fold checkpoint) is the path
	// that catches a held protocol up.
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	before := e.e6TrustState()
	s := e.service(e2eOpt{end: 24, seeder: e6GoodSeeder(), allow: allowlistApprovingPool(t, buildUnknown)})
	no := false
	s.Config.Replay.GoldWrites = &no
	err := s.Run(context.Background())
	t.Logf("no-gold resume: %v", err)
	if after := e.e6TrustState(); after != before {
		t.Errorf("a no-trust run's catch-up wrote trust:\n before %s\n after  %s", before, after)
	}
	e.requireHeldAt("blend", 16)
}

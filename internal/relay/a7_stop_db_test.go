package relay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// a7GoldFrom is every gold row at or past ledger from, table by table: each
// table of the gold schema with a ledger column, as an md5 of its rows. The
// cursors table is a7Cursors' (a re-fold before the refusal may rewrite a
// cursor row at the same ledger, which unbinds its builds marker: RULE.md E6).
func (e *e2e) a7GoldFrom(from int64) string {
	e.t.Helper()
	ctx := context.Background()
	rows, err := e.pool.Query(ctx, `SELECT table_name, column_name FROM information_schema.columns
		WHERE table_schema = current_schema() AND column_name IN ('ledger', 'ledger_seq')
			AND table_name <> 'cursors'
		ORDER BY table_name, column_name`)
	if err != nil {
		e.t.Fatal(err)
	}
	type tc struct{ table, col string }
	var tables []tc
	for rows.Next() {
		var x tc
		if err := rows.Scan(&x.table, &x.col); err != nil {
			e.t.Fatal(err)
		}
		tables = append(tables, x)
	}
	rows.Close()
	if len(tables) < 5 {
		e.t.Fatalf("only %d gold tables with a ledger column", len(tables))
	}
	var out []string
	for _, x := range tables {
		var n int64
		var sum *string
		q := fmt.Sprintf(`SELECT count(*), md5(string_agg(t::text, '|' ORDER BY t::text)) FROM %q t WHERE %q >= $1`, x.table, x.col)
		if err := e.pool.QueryRow(ctx, q, from).Scan(&n, &sum); err != nil {
			e.t.Fatal(err)
		}
		s := "-"
		if sum != nil {
			s = *sum
		}
		out = append(out, fmt.Sprintf("%s.%s=%d:%s", x.table, x.col, n, s))
	}
	return strings.Join(out, " ")
}

// a7Cursors is every cursor row at or past ledger from (name, ledger, bound
// generation).
func (e *e2e) a7Cursors(from int64) string {
	e.t.Helper()
	var out string
	if err := e.pool.QueryRow(context.Background(), `SELECT coalesce(string_agg(name||'@'||ledger||':'||coalesce(bound_generation,'-'), ',' ORDER BY name), '')
		FROM cursors WHERE ledger >= $1`, from).Scan(&out); err != nil {
		e.t.Fatal(err)
	}
	return out
}

// RULE.md A7: a run that binds no trust stops at a refusal. Each case meets
// blend's unknown build at 17. The run must (1) fail, with the exit code
// NoTrustStopExitCode; (2) name the contract, the build, the ledger and the
// step to run instead; (3) commit nothing from the refused ledger on: every
// trust row is unchanged, no cursor row at or past 17 is written (the main
// cursor may stand at most at 16), and every gold row at or past 17 is
// unchanged, table by table. Ledgers before 17 may be committed.
func TestA7NoTrustRunStopsOnARefusal(t *testing.T) {
	cases := []struct {
		name   string
		o      e2eOpt
		noGold bool
		// refold: the chain to 20 is first folded under a list approving
		// the build, so gold past 17 exists and a back-fill would overwrite it.
		refold bool
		why    string
	}{
		{"start past the cursor", e2eOpt{start: 16, end: 20}, false, false, "past the ledger after the cursor"},
		{"chunked", e2eOpt{start: 15, end: 20, chunks: 2}, false, false, "chunked"},
		{"no gold writes", e2eOpt{start: 15, end: 20}, true, false, "no gold writes"},
		{"back-fill before the cursor", e2eOpt{start: 15, end: 18}, false, true, "ends before the cursor"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newE2E(t, 21, map[int64]string{17: buildUnknown})
			if c.refold {
				e.mustRun(e2eOpt{start: 10, end: 20, allow: allowlistApprovingPool(t, buildUnknown)})
			} else {
				e.mustRun(e2eOpt{start: 10, end: 14})
			}
			trust0, cursors0, gold0 := e.e6TrustState(), e.a7Cursors(17), e.a7GoldFrom(17)
			cur0, _ := e.cursor("main")
			c.o.seeder = e6GoodSeeder()
			s := e.service(c.o)
			if c.noGold {
				no := false
				s.Config.Replay.GoldWrites = &no
			}
			err := s.Run(context.Background())
			t.Logf("run: %v", err)
			var stop *NoTrustStopError
			if !errors.As(err, &stop) {
				t.Fatalf("want a NoTrustStopError, got %v", err)
			}
			if !errors.Is(err, orion.ErrBindsNoTrust) {
				t.Errorf("the stop does not wrap ErrBindsNoTrust")
			}
			if code := RunExitCode(err); code != NoTrustStopExitCode || code == 0 {
				t.Errorf("exit code %d, want %d", code, NoTrustStopExitCode)
			}
			msg := err.Error()
			for _, want := range []string{realCases[0].contract, buildUnknown, "at ledger 17", "-seed-contract-builds", "RULE.md A7", c.why} {
				if !strings.Contains(msg, want) {
					t.Errorf("message does not name %q: %s", want, msg)
				}
			}
			if after := e.e6TrustState(); after != trust0 {
				t.Errorf("trust rows changed:\n before %s\n after  %s", trust0, after)
			}
			if after := e.a7GoldFrom(17); after != gold0 {
				t.Errorf("gold rows at or past 17 changed:\n before %s\n after  %s", gold0, after)
			}
			cur1, _ := e.cursor("main")
			if cur1 > 16 && cur1 != cur0 {
				t.Errorf("main cursor %d -> %d: past the refusal at 17", cur0, cur1)
			}
			if after := e.a7Cursors(17); after != cursors0 {
				t.Errorf("cursor rows at or past 17 changed:\n before %s\n after  %s", cursors0, after)
			}
		})
	}
}

// RULE.md A7, condition 4: a normal run never takes the stop. Each normal
// replay start (a resume from the cursor, a start at the ledger after it, a
// re-fold window from at or before it to past it) meets the same refusal,
// binds trust and HOLDS blend, without an error.
func TestA7NormalRunsHoldNeverStop(t *testing.T) {
	cases := []struct {
		name string
		o    e2eOpt
	}{
		{"resume from the cursor", e2eOpt{end: 20}},
		{"start at the ledger after the cursor", e2eOpt{start: 15, end: 20}},
		{"re-fold window over the cursor", e2eOpt{start: 12, end: 20}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newE2E(t, 20, map[int64]string{17: buildUnknown})
			e.mustRun(e2eOpt{start: 10, end: 14})
			c.o.seeder = e6GoodSeeder()
			s := e.service(c.o)
			if err := s.Run(context.Background()); err != nil {
				t.Fatalf("a normal run failed: %v", err)
			}
			if s.noTrustWhy != "" || !s.Store.BindsTrust() {
				t.Fatalf("a normal run took the no-trust path: %q", s.noTrustWhy)
			}
			if r, _ := s.Registry.Get("blend"); r.hold == nil {
				t.Fatal("blend's refusal at 17 did not hold")
			}
			e.requireHeldAt("blend", 16)
			e.requireMain(20)
		})
	}
}

// RULE.md A7, condition 4, live: the live start never takes the stop. This
// branch's live follow has only the NATS trigger and no NATS server runs
// here, so the test runs Service.Run in live mode up to its trigger: a
// normal replay first holds blend at its refusal at 17; the live start,
// whose config carries every replay field that would make a replay a
// no-trust run (a start past the cursor, an end before it, chunks, no gold
// writes), resumes the hold from gold, binds trust and reaches the NATS
// connect. It must not stop under A7, and the hold must stand.
func TestA7LiveStartHoldsNeverStops(t *testing.T) {
	e := newE2E(t, 20, map[int64]string{17: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 14})
	e.mustRun(e2eOpt{end: 20, seeder: e6GoodSeeder()})
	e.requireHeldAt("blend", 16)
	s := e.service(e2eOpt{seeder: e6GoodSeeder()})
	no := false
	s.Config.Mode = "live"
	s.Config.Replay.StartLedger = 25
	s.Config.Replay.EndLedger = 5
	s.Config.Replay.ParallelChunks = 4
	s.Config.Replay.GoldWrites = &no
	s.Config.Queue.NATS.URL = "nats://127.0.0.1:1"
	err := s.Run(context.Background())
	t.Logf("live run: %v", err)
	if errors.As(err, new(*NoTrustStopError)) || errors.Is(err, orion.ErrBindsNoTrust) {
		t.Fatalf("the live start stopped under A7: %v", err)
	}
	if err == nil || !strings.Contains(err.Error(), "nats") {
		t.Fatalf("the live start did not reach its trigger: %v", err)
	}
	if s.noTrustWhy != "" || !s.Store.BindsTrust() {
		t.Fatalf("the live start took the no-trust path: %q", s.noTrustWhy)
	}
	if r, _ := s.Registry.Get("blend"); r.hold == nil {
		t.Fatal("the live start did not resume blend's hold")
	}
	e.requireHeldAt("blend", 16)
}

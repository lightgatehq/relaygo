package relay

import (
	"context"
	"strings"
	"testing"
)

// The same rule in both engines: an image that ignores exclusions (a rollback
// to generation 0) folds an excluded Blend pool and writes its rows. On the
// roll-forward the start finds them, holds Blend alone, and its health names
// each table, the contract, the ledger range and the count. The other
// protocols fold on. After the written repair removes the rows, the next
// start no longer holds Blend for them. Both a resume and a pinned re-fold
// (RULE.md E5 keeps the exclusions there too) hold.
func TestRollbackRowsOfAnExcludedPoolHoldOnlyBlend(t *testing.T) {
	for _, c := range []struct {
		name  string
		start int64
	}{{"resume", 0}, {"pinned re-fold from 10", 10}} {
		t.Run(c.name, func(t *testing.T) { rollbackRowsHoldOnlyBlend(t, c.start) })
	}
}

func rollbackRowsHoldOnlyBlend(t *testing.T, start int64) {
	const x = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	ctx := context.Background()
	e := newE2E(t, 21, nil)
	e.mustRun(e2eOpt{start: 10, end: 14})
	// x was excluded from 12 (a record like any exclusion's) ...
	e.exec(`INSERT INTO relay_contract_exclusions (entity_key, ledger, payload)
		VALUES ('blend|' || $1::text, 12, jsonb_build_object('protocol', 'blend', 'contract', $1::text, 'reason', 'test: unapproved build'))`, x)
	// ... and the rolled-back image folded it at 13 and 14 anyway.
	e.exec(`INSERT INTO blend_reserve_snapshots (observed_at, protocol, contract, asset_id, ledger)
		SELECT now(), 'blend', $1::text, 'CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA', l FROM generate_series(13, 14) l`, x)
	held := func() string {
		_, text := e.health("blend")
		return text
	}

	s := e.service(e2eOpt{start: start, end: 20, seeder: e6GoodSeeder()})
	if err := s.Run(ctx); err != nil {
		t.Fatalf("resume: %v", err)
	}
	text := held()
	for _, want := range []string{"rollback_rows", "blend_reserve_snapshots 2 rows of " + x + " at ledgers 13..14 (excluded from 12)",
		"an image that ignores exclusions"} {
		if !strings.Contains(text, want) {
			t.Errorf("blend health does not name %q: %s", want, text)
		}
	}
	if cur, _ := e.cursor("main"); cur != 20 {
		t.Errorf("main cursor %d, want 20: the other protocols fold on", cur)
	}
	for _, other := range []string{"aquarius", "soroswap", "fxdao"} {
		if _, text := e.health(other); strings.Contains(text, "rollback_rows") {
			t.Errorf("%s is held for blend's rollback rows: %s", other, text)
		}
	}

	// The written procedure removes the rows; the next start does not hold
	// blend for them.
	e.exec(`DELETE FROM blend_reserve_snapshots WHERE contract = $1 AND ledger BETWEEN 13 AND 14`, x)
	s = e.service(e2eOpt{end: 21, seeder: e6GoodSeeder()})
	if err := s.Run(ctx); err != nil {
		t.Fatalf("resume after the repair: %v", err)
	}
	for _, r := range s.Registry.All() {
		if r.ProtocolID == "blend" && r.hold != nil && strings.Contains(string(r.hold.Refusal.Reason), "rollback_rows") {
			t.Errorf("blend is still held for the removed rows: %v", r.hold.Refusal)
		}
	}
}

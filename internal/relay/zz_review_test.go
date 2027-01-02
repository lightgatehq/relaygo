package relay

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// tip seeder: blend's instance was upgraded at 14 (gap) and written again at 40, so
// GetLedgerEntries reports last-modified 40.
func tipSeeder(blendAt int64) entriesSeeder {
	s := entriesSeeder{}
	for _, c := range realCases {
		s[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
	}
	s[realCases[0].contract] = bindings.ContractBuild{Executable: buildUnknown, Ledger: blendAt}
	return s
}

func (e *e2e) blendStatus(when string) {
	for _, q := range []string{
		`SELECT coalesce(string_agg(x,' '),'none') FROM (SELECT t.table_name||':'||(xpath('/row/n/text()', query_to_xml(format('select count(*) n from public.%I where ledger>=16', t.table_name),false,true,'')))[1]::text x FROM information_schema.columns t JOIN information_schema.tables b USING(table_schema,table_name) WHERE t.table_schema='public' AND b.table_type='BASE TABLE' AND t.column_name='ledger' AND t.data_type IN ('bigint','integer')) q WHERE x NOT LIKE '%:0'`,
		`SELECT coalesce(string_agg(executable||'@'||ledger, ','),'') FROM relay_contract_builds WHERE protocol='blend'`,
		`SELECT coalesce(string_agg(name||'='||ledger, ','),'') FROM cursors`,
	} {
		var out string
		if err := e.pool.QueryRow(context.Background(), q).Scan(&out); err != nil {
			out = err.Error()
		}
		e.t.Logf("  db: %s", out)
	}
	h, msg := e.health("blend")
	m, _ := e.cursor("main")
	e.t.Logf("%s: main=%d blend health=%s err=%q", when, m, h, msg)
}

type downSeeder struct{}

func (downSeeder) SeedBuilds(context.Context, []string, int64) (versions.Builds, error) {
	return nil, errors.New("rpc down")
}

// T1: enforcing 10..13, upgrade to unknown at 14 folded by an old image to 15,
// seed step (blend unverified: written after the cursor), then start.
func TestZZStaleRevivedAfterSeedStep(t *testing.T) {
	for _, blendAt := range []int64{14, 40} {
		e := newE2E(t, 18, map[int64]string{14: buildUnknown})
		e.mustRun(e2eOpt{start: 10, end: 13})
		e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
		e.exec(`TRUNCATE relay_fold_checkpoints`)
		svc := e.service(e2eOpt{end: 18, seeder: tipSeeder(blendAt)})
		reps, err := svc.SeedContractBuilds(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range reps {
			for _, x := range r.Entries {
				if x.Protocol == "blend" {
					t.Logf("blendAt=%d seed verdict %s %s", blendAt, x.Verdict, x.Executable)
				}
			}
		}
		w, oerr := SeedStepOutcome(reps)
		t.Logf("blendAt=%d warn=%v err=%v", blendAt, w != "", oerr)
		s2 := e.mustRun(e2eOpt{end: 18, seeder: tipSeeder(blendAt)})
		reg, _ := s2.Registry.Get("blend")
		e.blendStatus("after start")
		if reg.hold == nil {
			t.Errorf("blendAt=%d: BLEND FOLDED UNKNOWN BUILD 16..18 under stored %v", blendAt, reg.priorState.Builds[realCases[0].contract])
		}
	}
}

// T1b: control, no seed step: the first start itself.
func TestZZStaleNoSeedStep(t *testing.T) {
	e := newE2E(t, 18, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	s2 := e.mustRun(e2eOpt{end: 18, seeder: tipSeeder(40)})
	reg, _ := s2.Registry.Get("blend")
	e.blendStatus("no seed step")
	if reg.hold == nil {
		t.Errorf("folded")
	}
}

// T2: pinned start past the upgrade.
func TestZZPinnedStartThenResume(t *testing.T) {
	e := newE2E(t, 18, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	// A start past the ledger after the cursor binds no trust: over the
	// unknown build it stops (RULE.md A7) and the resume holds.
	_, err := e.run(e2eOpt{start: 16, end: 16, seeder: tipSeeder(14)})
	if !errors.As(err, new(*NoTrustStopError)) {
		t.Fatalf("pinned start past the cursor = %v, want the A7 stop", err)
	}
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	s2 := e.mustRun(e2eOpt{end: 18, seeder: tipSeeder(14)})
	reg, _ := s2.Registry.Get("blend")
	e.blendStatus("resume")
	if reg.hold == nil {
		t.Errorf("folded unknown build after pinned start")
	}
}

// T7: seed step leaves blend unverified on an EMPTY builds table, rpc then down.
func TestZZFirstStartUnverified(t *testing.T) {
	e := newE2E(t, 18, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
	e.exec(`TRUNCATE relay_fold_checkpoints, relay_contract_builds`)
	e.exec(`DELETE FROM cursors WHERE name LIKE '%contract_builds'`)
	if _, err := e.service(e2eOpt{end: 18, seeder: downSeeder{}}).SeedContractBuilds(context.Background()); err == nil {
		t.Error("seed step passed with rpc down")
	}
	// RULE.md A6 (v3): no rpc holds the protocol and names the seed step;
	// it no longer refuses the whole start.
	if s0, err := e.run(e2eOpt{end: 18}); err != nil || len(s0.needSeed) == 0 {
		t.Errorf("start without rpc: err=%v, want a start that holds and names the seed step", err)
	}
	if _, err := e.service(e2eOpt{end: 18, seeder: tipSeeder(40)}).SeedContractBuilds(context.Background()); err != nil {
		t.Fatal(err)
	}
	s2 := e.mustRun(e2eOpt{end: 18, seeder: downSeeder{}})
	reg, _ := s2.Registry.Get("blend")
	e.blendStatus("first start")
	if reg.hold == nil {
		t.Errorf("unverified folded")
	}
}

// T4: refused at restore, bronze lacks the cursor ledger.
func TestZZRestoreRefusalWithoutFrontierBundle(t *testing.T) {
	e := newE2E(t, 18, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	_, err := e.run(e2eOpt{end: 18, seeder: tipSeeder(14), repo: &fakeBronzeRepo{bundles: bundlesFrom(e, 16)}})
	e.blendStatus("no frontier bundle")
	if err != nil {
		t.Errorf("whole relay start failed: %v", err)
	}
}

// T3: an outsider pool lists a not-yet-deployed pool address as a reserve,
// then deploys it from the real factory.
func TestZZReserveThenPool(t *testing.T) {
	const factoryID = "CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"
	const next = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA"
	for _, auto := range []bool{true, false} {
		pool := newGateTestPool(t)
		cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{Enabled: true, AdapterID: "blend", ProtocolID: "blend",
			Discovery: config.RelayDiscoveryConfig{FactoryContracts: config.ContractRefs(factoryID), AutoRatify: auto}}}
		registry, err := NewRegistryWithVersions(cfg, pool, "Test SDF Network ; September 2015", cvtest.Allowlist())
		if err != nil {
			t.Fatal(err)
		}
		reg, _ := registry.Get("blend")
		svc := &Service{Registry: registry, Store: orion.New(pool), Logger: slog.Default()}
		reg.RegisterOwnedAssets(next)
		err = svc.applyDiscoveries(context.Background(), 500, map[string][]DiscoveredContract{"blend": {{ContractID: next, Kind: "pool", FactoryID: factoryID, LedgerSeq: 500}}})
		_, isRefusal := asRefusal(err)
		if err != nil {
			t.Errorf("auto=%v: fold error (refusal=%v): %v", auto, isRefusal, err)
		}
	}
}

func bundlesFrom(e *e2e, from int64) (out []*db.RawLedgerBundle) {
	for _, b := range e.bundles {
		if b.LedgerSeq >= from {
			out = append(out, b)
		}
	}
	return out
}

// T1c: same as T1 for an aquarius pool, whose writes give gold rows in this fixture.
func TestZZAquariusStaleGold(t *testing.T) {
	c1 := realCases[1]
	script := ledgerScript{}
	for seq := int64(10); seq <= 18; seq++ {
		var w []ledgerChange
		for _, c := range realCases {
			if seq == 10 {
				w = append(w, ledgerChange{entry: instanceEntry(t, c.hash(t), c.build), created: true})
			}
			w = append(w, c.write(t))
		}
		if seq == 14 {
			w = append(w, c1.instance(t, buildUnknown))
		}
		script[seq] = map[string][]ledgerChange{"all": w}
	}
	e := &e2e{t: t, pool: newE2EPool(t), bundles: bundlesFor(t, 10, 18, script)}
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
	e.exec(`TRUNCATE relay_fold_checkpoints`)
	sd := tipSeeder(10)
	sd[realCases[0].contract] = bindings.ContractBuild{Executable: realCases[0].build, Ledger: 10}
	sd[c1.contract] = bindings.ContractBuild{Executable: buildUnknown, Ledger: 40}
	reps, err := e.service(e2eOpt{end: 18, seeder: sd}).SeedContractBuilds(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, oerr := SeedStepOutcome(reps)
	s2 := e.mustRun(e2eOpt{end: 18, seeder: sd})
	reg, _ := s2.Registry.Get("aquarius")
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM aquarius_pool_config WHERE ledger >= 16 AND entity_key LIKE '%'||$1||'%'`, c1.contract).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if reg.hold == nil {
		t.Errorf("seed exit err=%v; aquarius unknown build folded: %d gold config rows at >=16", oerr, n)
	}
}

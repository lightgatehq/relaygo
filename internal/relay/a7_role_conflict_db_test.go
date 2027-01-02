package relay

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// RULE.md A7, condition 2, on the rare exclusion path: under auto_ratify a
// factory deploys a pool at an address the gate already binds to another
// role (a pool listed it before it was deployed). A normal run excludes the
// discovered pool; a run that binds no trust may not, so it stops with exit
// 5 and a message that names the contract, its role, the ledger and the
// seed-builds command, and it records no exclusion. Its build is not read
// (the refusal is the role): the message says "build not read" and names the
// contract, both roles, the pools involved, the ledger and the step to run.
func TestA7NoTrustRunStopsOnADiscoveredRoleConflict(t *testing.T) {
	const (
		oracleID  = "CDDLN5C4AU6JLNA74S6BY6YLWUCCDUEL5LJKBAWACV4Q36AFKHOWRMLV"
		factoryID = "CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"
	)
	pool := newGateTestPool(t)
	for _, noTrust := range []bool{false, true} {
		cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
			Enabled: true, AdapterID: "blend", ProtocolID: "blend",
			OracleContracts: config.ContractRefs(oracleID),
			Discovery: config.RelayDiscoveryConfig{
				FactoryContracts: config.ContractRefs(factoryID),
				AutoRatify:       true,
			},
		}}
		registry, err := NewRegistryWithVersions(cfg, pool, "Test SDF Network ; September 2015", cvtest.Allowlist())
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		reg, _ := registry.Get("blend")
		if role, bound := reg.Versions.RoleOf(oracleID); !bound || role == versions.RolePool {
			t.Fatalf("precondition: %s bound %v as %q, want a non-pool role", oracleID, bound, role)
		}
		svc := &Service{Registry: registry, Store: orion.New(pool), Logger: slog.Default()}
		if noTrust {
			svc.Store = svc.Store.BindingNothing(orion.TrustKinds{})
			svc.noTrustWhy = "starts past the ledger after the cursor"
		}
		err = svc.applyDiscoveries(context.Background(), 500, map[string][]DiscoveredContract{
			"blend": {{ContractID: oracleID, Kind: "pool", FactoryID: factoryID, LedgerSeq: 500}},
		})
		excluded := reg.priorState != nil && reg.priorState.Excluded[oracleID] != ""
		if !noTrust {
			if err != nil || !excluded || len(reg.startBuildRecords) == 0 {
				t.Fatalf("normal run: err %v, excluded %v, records %d; want the discovered pool excluded", err, excluded, len(reg.startBuildRecords))
			}
			continue
		}
		var stop *NoTrustStopError
		if !errors.As(err, &stop) || !errors.Is(err, orion.ErrBindsNoTrust) || RunExitCode(err) != NoTrustStopExitCode {
			t.Fatalf("no-trust run: err %v (exit %d), want an A7 stop with exit %d", err, RunExitCode(err), NoTrustStopExitCode)
		}
		msg := err.Error()
		role, _ := reg.Versions.RoleOf(oracleID)
		for _, want := range []string{"build not read", oracleID, "bound as " + string(role), "discovered as pool", "factory " + factoryID,
			"pools involved: " + oracleID + " (discovered)", "at ledger 500", "-seed-contract-builds", "RULE.md A7", svc.noTrustWhy} {
			if !strings.Contains(msg, want) {
				t.Errorf("A7 message lacks %q:\n%s", want, msg)
			}
		}
		if excluded || len(reg.startBuildRecords) != 0 || svc.newExclusions != 0 {
			t.Errorf("no-trust run recorded an exclusion: excluded %v, records %d, new %d", excluded, len(reg.startBuildRecords), svc.newExclusions)
		}
	}
}

// The same through Service.Run, proven in the database (RULE.md A7 condition
// 3). The aquarius router is bound as a router; a factory "deploys" a pool at
// its address at ledger 17. A normal resume excludes the discovered pool and
// folds on. A run that starts past the ledger after the cursor stops at 17
// with exit 5, and every trust row, every cursor row at or past 17 and every
// gold row at or past 17 is unchanged; the main cursor stands at most at 16.
func TestA7NoTrustRunRoleConflictCommitsNothing(t *testing.T) {
	const router = "CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"
	discoverAt17 := func(t *testing.T, s *Service) {
		t.Helper()
		reg, ok := s.Registry.Get("aquarius")
		if !ok {
			t.Fatal("no aquarius registration")
		}
		if role, bound := reg.Versions.RoleOf(router); !bound || role == versions.RolePool {
			t.Fatalf("precondition: router bound %v as %q", bound, role)
		}
		reg.DiscoveryAutoRatify = true
		reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
			if l := int64(meta.LedgerSequence()); l == 17 {
				return []DiscoveredContract{{ContractID: router, Kind: "pool", FactoryID: router, LedgerSeq: l}}, nil
			}
			return nil, nil
		}
	}
	for _, noTrust := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal resume", true: "start past the cursor"}[noTrust], func(t *testing.T) {
			e := newE2E(t, 21, nil)
			e.mustRun(e2eOpt{start: 10, end: 14})
			trust0, cursors0, gold0 := e.e6TrustState(), e.a7Cursors(17), e.a7GoldFrom(17)
			cur0, _ := e.cursor("main")
			o := e2eOpt{end: 20, seeder: e6GoodSeeder()}
			if noTrust {
				o.start = 16
			}
			s := e.service(o)
			discoverAt17(t, s)
			err := s.Run(context.Background())
			t.Logf("run: %v", err)
			if !noTrust {
				if err != nil {
					t.Fatalf("normal resume: %v", err)
				}
				if cur, _ := e.cursor("main"); cur != 20 {
					t.Errorf("normal resume: main cursor %d, want 20", cur)
				}
				var n int
				if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM relay_contract_exclusions WHERE entity_key LIKE '%' || $1 || '%' AND ledger = 17`, router).Scan(&n); err != nil {
					t.Fatal(err)
				}
				if n == 0 {
					t.Errorf("normal resume recorded no exclusion of the discovered pool at 17")
				}
				return
			}
			var stop *NoTrustStopError
			if !errors.As(err, &stop) || RunExitCode(err) != NoTrustStopExitCode {
				t.Fatalf("want an A7 stop with exit %d, got %v (exit %d)", NoTrustStopExitCode, err, RunExitCode(err))
			}
			for _, want := range []string{"build not read", router, "bound as router", "discovered as pool", "pools involved: " + router + " (discovered)",
				"at ledger 17", "-seed-contract-builds", "past the ledger after the cursor"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("message does not name %q: %s", want, err)
				}
			}
			if after := e.e6TrustState(); after != trust0 {
				t.Errorf("trust rows changed:\n before %s\n after  %s", trust0, after)
			}
			if after := e.a7GoldFrom(17); after != gold0 {
				t.Errorf("gold rows at or past 17 changed:\n before %s\n after  %s", gold0, after)
			}
			if cur1, _ := e.cursor("main"); cur1 > 16 && cur1 != cur0 {
				t.Errorf("main cursor %d -> %d: past the stop at 17", cur0, cur1)
			}
			if after := e.a7Cursors(17); after != cursors0 {
				t.Errorf("cursor rows at or past 17 changed:\n before %s\n after  %s", cursors0, after)
			}
		})
	}
}

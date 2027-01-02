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
)

// RULE.md A7, condition 2, on the rare exclusion path: under auto_ratify a
// factory deploys a pool at an address the gate already binds to another
// role (a pool listed it before it was deployed). A normal run excludes the
// discovered pool; a run that binds no trust may not, so it stops with exit
// 5 and a message that names the contract, its role, the ledger and the
// seed-builds command, and it records no exclusion.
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
		for _, want := range []string{oracleID, "already bound as", "ledger 500", "-seed-contract-builds", "RULE.md A7", svc.noTrustWhy} {
			if !strings.Contains(msg, want) {
				t.Errorf("A7 message lacks %q:\n%s", want, msg)
			}
		}
		if excluded || len(reg.startBuildRecords) != 0 || svc.newExclusions != 0 {
			t.Errorf("no-trust run recorded an exclusion: excluded %v, records %d, new %d", excluded, len(reg.startBuildRecords), svc.newExclusions)
		}
	}
}

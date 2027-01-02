package relay

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// RULE.md A7 condition 2: every A7 stop but the discovered role conflict
// names the refused build. The hold path is TestA7NoTrustRunStopsOnARefusal
// (it asserts the build hash); this covers the two exclusion paths, a fold
// refusal (projectWithExclusions) and a restored build
// (excludeRefusedAtRestore), and the missing-build wording. None says
// "build not read".
func TestA7EveryOtherStopNamesTheBuild(t *testing.T) {
	const (
		poolID   = "CCTYPOKCVTKGP4OYJH4OKP7DI5Z2FH6KRLHKS67BAIMCQSHEE4YXCZCV"
		oracleID = "CDDLN5C4AU6JLNA74S6BY6YLWUCCDUEL5LJKBAWACV4Q36AFKHOWRMLV"
		hash     = "dead0000dead0000dead0000dead0000dead0000dead0000dead0000dead0000"
	)
	newSvc := func(t *testing.T) (*Service, *AdapterRegistration) {
		t.Helper()
		cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
			Enabled: true, AdapterID: "blend", ProtocolID: "blend",
			OracleContracts: config.ContractRefs(oracleID),
		}}
		registry, err := NewRegistryWithVersions(cfg, nil, "Test SDF Network ; September 2015", cvtest.Allowlist())
		if err != nil {
			t.Fatal(err)
		}
		reg, _ := registry.Get("blend")
		if err := reg.Versions.Bind(versions.RolePool, poolID); err != nil {
			t.Fatal(err)
		}
		reg.markUnratified(poolID)
		reg.priorState = &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: poolID}}}
		svc := &Service{Registry: registry, Store: (&orion.Store{}).BindingNothing(orion.TrustKinds{}), Logger: slog.Default(),
			noTrustWhy: "chunked"}
		return svc, reg
	}
	check := func(t *testing.T, err error, want string) {
		t.Helper()
		var stop *NoTrustStopError
		if !errors.As(err, &stop) || stop.Conflict != nil {
			t.Fatalf("want an A7 build stop, got %v", err)
		}
		msg := err.Error()
		if !strings.Contains(msg, want) || !strings.Contains(msg, poolID) || strings.Contains(msg, "build not read") {
			t.Errorf("message does not name %q (or says build not read):\n%s", want, msg)
		}
	}
	t.Run("fold refusal", func(t *testing.T) {
		svc, reg := newSvc(t)
		refused := &versions.RefusedError{Protocol: "blend", Contract: poolID, Role: versions.RolePool, Executable: hash, Ledger: 17, Reason: versions.ReasonUnknown}
		_, _, err := svc.projectWithExclusions(context.Background(), reg, nil, 17, func() (*bindings.LedgerState, []bindings.ConfigRecord, error) {
			return nil, nil, refused
		})
		check(t, err, "runs build "+hash)
	})
	t.Run("restored build", func(t *testing.T) {
		svc, reg := newSvc(t)
		st := &bindings.LedgerState{Pools: reg.priorState.Pools, Builds: versions.Builds{poolID: {Executable: hash}}}
		_, _, err := svc.excludeRefusedAtRestore(context.Background(), reg, st, 16)
		check(t, err, "runs build "+hash)
	})
	t.Run("missing build", func(t *testing.T) {
		svc, reg := newSvc(t)
		refused := &versions.RefusedError{Protocol: "blend", Contract: poolID, Role: versions.RolePool, Ledger: 17, Reason: versions.ReasonMissing}
		_, _, err := svc.projectWithExclusions(context.Background(), reg, nil, 17, func() (*bindings.LedgerState, []bindings.ConfigRecord, error) {
			return nil, nil, refused
		})
		check(t, err, "has no build on record")
	})
}

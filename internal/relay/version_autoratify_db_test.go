package relay

import (
	"context"
	"log/slog"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// An outsider deploys a pool through the Blend factory and names the curated
// oracle: under auto_ratify its pricing floor holds and it is ratified with
// no human in the loop. Auto-ratification is not review, so the pool stays
// excludable: a refusal of its own build, or of an asset only it lists
// (missing build), excludes the pool and never holds Blend. Checked right
// after ratification and again after a restart, where the pool comes back
// from gold as a live discovered contract.
func TestAutoRatifiedOutsiderPoolStaysExcludable(t *testing.T) {
	const (
		poolID    = "CCTYPOKCVTKGP4OYJH4OKP7DI5Z2FH6KRLHKS67BAIMCQSHEE4YXCZCV"
		oracleID  = "CDDLN5C4AU6JLNA74S6BY6YLWUCCDUEL5LJKBAWACV4Q36AFKHOWRMLV"
		factoryID = "CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"
		assetID   = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA"
	)
	pool := newGateTestPool(t)
	ctx := context.Background()
	newService := func() (*Service, *AdapterRegistration) {
		t.Helper()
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
		return &Service{Registry: registry, Store: orion.New(pool), Logger: slog.Default()}, reg
	}
	state := &bindings.LedgerState{Pools: []contracts.PoolState{{
		ContractID: poolID, OracleContract: oracleID,
		Reserves: []contracts.ReserveState{{AssetID: assetID}},
	}}}
	requireExcludable := func(t *testing.T, reg *AdapterRegistration, when string) {
		t.Helper()
		own := &versions.RefusedError{Protocol: "blend", Contract: poolID, Role: versions.RolePool, Reason: versions.ReasonUnknown, Ledger: 600}
		if got := exclusionFor(reg, state, own); got[poolID] == "" {
			t.Errorf("%s: unknown build of the auto-ratified outsider pool holds Blend (exclusion %v), want the pool excluded", when, got)
		}
		asset := &versions.RefusedError{Protocol: "blend", Contract: assetID, Role: versions.RoleAsset, Reason: versions.ReasonMissing, Ledger: 600}
		if got := exclusionFor(reg, state, asset); got[poolID] == "" || got[assetID] == "" {
			t.Errorf("%s: missing build of an asset only the outsider pool lists holds Blend (exclusion %v), want pool and asset excluded", when, got)
		}
	}

	svc, reg := newService()
	if err := svc.persistDiscoveredContracts(ctx, &db.RawLedgerBundle{LedgerSeq: 500}, map[string][]DiscoveredContract{
		"blend": {{ContractID: poolID, Kind: "pool", FactoryID: factoryID, LedgerSeq: 500}},
	}); err != nil {
		t.Fatalf("discover: %v", err)
	}
	if err := svc.recordPendingDiscoveries(ctx, reg, 500); err != nil {
		t.Fatalf("record discovery: %v", err)
	}
	reg.priorState = state
	if err := svc.ratifyEligibleDiscoveries(ctx, 500); err != nil {
		t.Fatalf("ratify: %v", err)
	}
	var ratifiedBy *string
	if err := pool.QueryRow(ctx, `SELECT ratified_by FROM discovered_contracts WHERE contract_id=$1`, poolID).Scan(&ratifiedBy); err != nil {
		t.Fatal(err)
	}
	if ratifiedBy == nil || *ratifiedBy != "auto_ratify" {
		t.Fatalf("precondition: the outsider pool was not auto-ratified (ratified_by=%v)", ratifiedBy)
	}
	requireExcludable(t, reg, "after auto-ratification")

	svc, reg = newService()
	if err := svc.seedDiscoveredContracts(ctx); err != nil {
		t.Fatalf("seed on restart: %v", err)
	}
	reg.priorState = state
	requireExcludable(t, reg, "after a restart")
}

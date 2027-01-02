package relay

import (
	"context"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// newGateTestPool provisions a PRIVATE database (relay_gate_test) on the
// RELAY_TEST_DATABASE_URL server, applies every migration and clears the
// discovery registry. It deliberately does NOT share the store tests' database:
// go test runs packages in parallel, and two packages migrating one database
// concurrently race on the type catalog (pg_type unique violations) and on each
// other's truncates. Skips DB-free like the orion package's helper.
func newGateTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed discovery gate test")
	}

	const gateDB = "relay_gate_test"
	admin, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	var exists bool
	if err := admin.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)`, gateDB).Scan(&exists); err != nil {
		admin.Close()
		t.Fatalf("check gate db: %v", err)
	}
	if !exists {
		if _, err := admin.Exec(context.Background(), `CREATE DATABASE `+gateDB); err != nil {
			admin.Close()
			t.Fatalf("create gate db: %v", err)
		}
	}
	admin.Close()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.Database = gateDB
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open gate pool: %v", err)
	}
	t.Cleanup(pool.Close)
	matches, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("glob migrations: %v (%d files)", err, len(matches))
	}
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", path, err)
		}
		if _, err := pool.Exec(context.Background(), string(b)); err != nil {
			t.Fatalf("apply migration %s: %v", path, err)
		}
	}
	if _, err := pool.Exec(context.Background(), `TRUNCATE discovered_contracts`); err != nil {
		t.Fatalf("truncate discovered_contracts: %v", err)
	}
	return pool
}

// TestAutoRatifyGatedOnAdmissionFloor is the incident's regression test, end to
// end through the Service hooks against real gold schema: a discovered pool
// whose admission floor is unsatisfied (uncurated oracle — the CCTYPOKC… shape)
// stays live=false under auto_ratify across ledgers AND across a restart, and
// flips live with the audit stamp on the first evaluation after the floor
// becomes satisfied (the oracle is curated).
func TestAutoRatifyGatedOnAdmissionFloor(t *testing.T) {
	const (
		poolID    = "CCTYPOKCVTKGP4OYJH4OKP7DI5Z2FH6KRLHKS67BAIMCQSHEE4YXCZCV"
		oracleID  = "CDDLN5C4AU6JLNA74S6BY6YLWUCCDUEL5LJKBAWACV4Q36AFKHOWRMLV"
		factoryID = "CBM7YM4OI436AKOAFKISA5SCIXP6LX2AC2OOUSMFG6CFVNHDIVTBAJJC"
	)
	pool := newGateTestPool(t)
	ctx := context.Background()

	newService := func() (*Service, *AdapterRegistration) {
		t.Helper()
		cfg := config.RelayRegistryConfig{
			Blend: config.RelayBlendConfig{
				Enabled:    true,
				AdapterID:  "blend",
				ProtocolID: "blend",
				Discovery: config.RelayDiscoveryConfig{
					FactoryContracts: config.ContractRefs(factoryID),
					AutoRatify:       true,
				},
			},
		}
		registry, err := NewRegistryWithVersions(cfg, pool, "Test SDF Network ; September 2015", cvtest.Allowlist())
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		registration, _ := registry.Get("blend")
		return &Service{Registry: registry, Store: orion.New(pool), Logger: slog.Default()}, registration
	}

	svc, registration := newService()

	rowState := func() (live bool, ratifiedBy *string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT live, ratified_by FROM discovered_contracts WHERE contract_id=$1`, poolID).Scan(&live, &ratifiedBy); err != nil {
			t.Fatalf("read row: %v", err)
		}
		return live, ratifiedBy
	}

	// Ledger 500: deploy discovered pre-fold; config folds with an UNCURATED oracle.
	if err := svc.persistDiscoveredContracts(ctx, &db.RawLedgerBundle{LedgerSeq: 500}, map[string][]DiscoveredContract{
		registration.AdapterID: {{ContractID: poolID, Kind: "pool", LedgerSeq: 500}},
	}); err != nil {
		t.Fatalf("discover: %v", err)
	}
	// The discovery row is recorded once the ledger's fold of the protocol
	// passes the version gate (the fold itself is not run here).
	if err := svc.recordPendingDiscoveries(ctx, registration, 500); err != nil {
		t.Fatalf("record discovery: %v", err)
	}
	registration.priorState = &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: poolID, OracleContract: oracleID}}}
	if err := svc.ratifyEligibleDiscoveries(ctx, 500); err != nil {
		t.Fatalf("ratify eval at 500: %v", err)
	}
	if live, ratifiedBy := rowState(); live || ratifiedBy != nil {
		t.Fatalf("unsatisfied floor must stay non-live: live=%v ratified_by=%v", live, ratifiedBy)
	}
	if registration.MatchesContract(poolID) {
		t.Fatal("pending pool must not be routed")
	}
	if _, pending := registration.PendingRatification[poolID]; !pending {
		t.Fatal("pool must be on the pending work-list")
	}

	// More ledgers pass; floor still unsatisfied; still non-live.
	for seq := int64(501); seq <= 503; seq++ {
		if err := svc.ratifyEligibleDiscoveries(ctx, seq); err != nil {
			t.Fatalf("ratify eval at %d: %v", seq, err)
		}
	}
	if live, _ := rowState(); live {
		t.Fatal("pool went live without its admission floor")
	}

	// Restart: the pending work-list survives via gold, and the pool is re-owned
	// (folded, not served).
	svc, registration = newService()
	if err := svc.seedDiscoveredContracts(ctx); err != nil {
		t.Fatalf("seed on restart: %v", err)
	}
	if _, pending := registration.PendingRatification[poolID]; !pending {
		t.Fatal("pending work-list must survive a restart")
	}
	owner := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !owner.OwnsContract(poolID) {
		t.Fatal("pending pool must be re-owned on restart so its config keeps folding")
	}
	if registration.MatchesContract(poolID) {
		t.Fatal("pending pool must not be routed after restart")
	}

	// The missing piece arrives: the oracle is curated. Next evaluation flips it.
	registration.RegisterOwned(oracleID)
	registration.priorState = &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: poolID, OracleContract: oracleID}}}
	if err := svc.ratifyEligibleDiscoveries(ctx, 504); err != nil {
		t.Fatalf("ratify eval at 504: %v", err)
	}
	live, ratifiedBy := rowState()
	if !live || ratifiedBy == nil || *ratifiedBy != "auto_ratify" {
		t.Fatalf("satisfied floor must ratify: live=%v ratified_by=%v", live, ratifiedBy)
	}
	if !registration.MatchesContract(poolID) {
		t.Fatal("ratified pool must be routed")
	}
	if _, pending := registration.PendingRatification[poolID]; pending {
		t.Fatal("ratified pool must leave the pending work-list")
	}
}

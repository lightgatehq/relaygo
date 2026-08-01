// Command lightgate-relay runs the bronze-to-gold fold: it reads the ledger
// log lightgate ingest wrote, projects it through the registered protocol
// adapters, and maintains the gold read-model the Orion API serves.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/orion/lightgate-relay/internal/buildinfo"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/prometheus/client_golang/prometheus"
)

// main dispatches the three subcommands: "run" (the fold pipeline — the
// default when no subcommand is given), "migrate" (apply the gold schema
// migrations and exit), and "discover-pools" (one-shot factory-event pool
// discovery into the discovered_contracts registry).
func main() {
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "run":
			runRelay(args[1:])
			return
		case "migrate":
			runMigrate(args[1:])
			return
		case "discover-pools":
			runDiscoverPools(args[1:])
			return
		}
	}
	runRelay(args)
}

func runRelay(args []string) {
	var configPath string
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "relay.yaml", "path to relay config")
	fs.Parse(args)

	cfg, err := config.LoadRelay(configPath)
	if err != nil {
		slog.Error("load relay config", "error", err)
		os.Exit(1)
	}
	slog.Info("relay startup", "build", buildinfo.Summary(), "pipeline", cfg.Pipeline, "mode", cfg.Mode, "cursor", cfg.Cursor.Name)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Bronze pool: the ledger log the relay reads (raw_ledgers). Gold pool: the
	// served read-model the relay writes (snapshots + cursor). In single-DB mode
	// GoldPostgres falls back to the bronze DSN and both connect to one database.
	bronze, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		slog.Error("open bronze db", "error", err)
		os.Exit(1)
	}
	defer bronze.Close()

	gold, err := db.New(ctx, cfg.GoldPostgres())
	if err != nil {
		slog.Error("open gold db", "error", err)
		os.Exit(1)
	}
	defer gold.Close()

	cursorLock, acquired, err := gold.TryRelayCursorLock(ctx, cfg.Cursor.Name)
	if err != nil {
		slog.Error("acquire relay cursor lock", "cursor", cfg.Cursor.Name, "error", err)
		os.Exit(1)
	}
	if !acquired {
		slog.Error("relay cursor is already owned by another writer", "cursor", cfg.Cursor.Name, "mode", cfg.Mode)
		os.Exit(1)
	}
	defer func() {
		if err := cursorLock.Release(context.Background()); err != nil {
			slog.Warn("release relay cursor lock", "cursor", cfg.Cursor.Name, "error", err)
		}
	}()

	// The registry's contract resolver reads relay_blend_discovered_contracts, a
	// gold table, so it binds to the gold pool.
	registry, err := relay.NewRegistry(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase)
	if err != nil {
		slog.Error("create relay registry", "error", err)
		os.Exit(1)
	}
	router := relay.NewRouter(registry)

	// Choose the gold write-mode once, here where everything is wired together.
	// Replay reprojects a whole bronze range, so it overwrites gold and sweeps out
	// any snapshot rows the corrected projection no longer produces; live only tails
	// forward and keeps the guard that skips already-stored ledgers. Everything
	// downstream of here is mode-agnostic.
	writeMode := orion.WriteConstructive
	if cfg.Mode == "replay" {
		writeMode = orion.WriteReprojectWithSweep
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: gold.Pool(), Mode: writeMode, ConfigSchemas: registry.ConfigSchemas()})
	if err != nil {
		slog.Error("create gold writer", "error", err)
		os.Exit(1)
	}

	promReg := prometheus.NewRegistry()
	metrics := observability.NewRelayMetrics(promReg)
	health := &observability.HealthState{
		Pipeline:        cfg.Pipeline,
		Source:          cfg.Mode,
		SpanStartLedger: 1,
		LastUpdatedAt:   time.Now().UTC(),
	}
	metricsSrv := observability.StartMetricsServer(cfg.Observability.MetricsPort, promReg)
	healthSrv := observability.StartHealthServer(cfg.Observability.HealthPort, gold.Pool(), health)
	defer metricsSrv.Shutdown(context.Background())
	defer healthSrv.Shutdown(context.Background())

	svc := &relay.Service{
		Config:               cfg,
		Repo:                 bronze,
		Registry:             registry,
		Router:               router,
		Store:                store,
		Metrics:              metrics,
		Health:               health,
		Logger:               slog.Default(),
		RPCURL:               os.Getenv("LIGHTGATE_RPC_URL"),
		CoverageRefreshEvery: 30 * time.Second,
		// Chunked replay builds one fresh registry per chunk child (adapters
		// carry mutable owned-sets) — same inputs as the registry above.
		RegistryFactory: func() (*relay.Registry, error) {
			return relay.NewRegistry(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase)
		},
	}
	if err := svc.Run(ctx); err != nil {
		slog.Error("run relay", "error", err)
		os.Exit(1)
	}
}

// runDiscoverPools is the one-shot PoolFactory enumeration path: read the
// configured factory contracts' storage via a ledger-pinned GetLedgerEntries
// endpoint, list the deployed pool addresses, and print a contract_ids YAML
// snippet the operator pastes into the relay config so the registry tracks the
// discovered pools. No daily refresh loop here — full auto-sync is left to a
// later change.
func runDiscoverPools(args []string) {
	var configPath string
	var rpcURL string
	fs := flag.NewFlagSet("discover-pools", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "blend-state-sync.yaml", "path to Blend state-sync config (factory contracts + rpc url)")
	fs.StringVar(&rpcURL, "rpc-url", "", "ledger-pinned GetLedgerEntries endpoint (captive-core, overrides network.rpc_url)")
	fs.Parse(args)

	cfg, err := config.LoadBlendStateSync(configPath)
	if err != nil {
		slog.Error("load Blend state-sync config", "error", err)
		os.Exit(1)
	}

	endpoint := strings.TrimSpace(rpcURL)
	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg.Network.RPCURL)
	}
	if endpoint == "" {
		slog.Error("discover-pools: no GetLedgerEntries endpoint; set -rpc-url or network.rpc_url (D-06: point at captive-core)")
		os.Exit(1)
	}

	factories := cfg.Discovery.FactoryContracts
	if len(factories) == 0 {
		slog.Error("discover-pools: no discovery.factory_contracts configured")
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	client := relay.NewLedgerEntriesClient(endpoint)
	defer client.Close()

	discovered := map[string]struct{}{}
	for _, factory := range factories {
		factory = strings.TrimSpace(factory)
		if factory == "" {
			continue
		}
		pools, err := relay.EnumeratePools(ctx, client, factory)
		if err != nil {
			slog.Error("discover-pools: enumerate factory", "factory", factory, "error", err)
			continue
		}
		slog.Info("discover-pools: factory pools", "factory", factory, "count", len(pools))
		for _, pool := range pools {
			discovered[pool] = struct{}{}
		}
	}

	if len(discovered) == 0 {
		slog.Error("discover-pools: no pools discovered for any factory")
		os.Exit(1)
	}

	pools := make([]string, 0, len(discovered))
	for pool := range discovered {
		pools = append(pools, pool)
	}
	sort.Strings(pools)

	// Emit a contract_ids snippet for the operator to paste into the Blend
	// config; these flow into the registry's tracked contract set on run.
	fmt.Println("# discover-pools: paste into the Blend config (contract_ids / pool_contracts)")
	fmt.Println("contract_ids:")
	for _, pool := range pools {
		fmt.Printf("  - %s\n", pool)
	}
}

func runMigrate(args []string) {
	var configPath string
	var migrationsDir string
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "relay.yaml", "path to relay config")
	fs.StringVar(&migrationsDir, "migrations", "migrations", "path to migration files")
	fs.Parse(args)

	cfg, err := config.LoadRelay(configPath)
	if err != nil {
		slog.Error("load relay config", "error", err)
		os.Exit(1)
	}
	// Relay owns the gold schema (snapshots, views, cursor); these migrations target
	// the gold database. Bronze (raw_ledgers) is owned and migrated by lightgate
	// ingest against the bronze DSN. In single-DB mode gold resolves to bronze.
	repo, err := db.New(context.Background(), cfg.GoldPostgres())
	if err != nil {
		slog.Error("open gold db", "error", err)
		os.Exit(1)
	}
	defer repo.Close()

	matches, err := filepath.Glob(filepath.Join(migrationsDir, "*.sql"))
	if err != nil {
		slog.Error("glob migrations", "error", err)
		os.Exit(1)
	}
	sort.Strings(matches)
	for _, path := range matches {
		if err := repo.ApplyMigration(context.Background(), path); err != nil {
			slog.Error("apply migration", "file", path, "error", err)
			os.Exit(1)
		}
	}
}

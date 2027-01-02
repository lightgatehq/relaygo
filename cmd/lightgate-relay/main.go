// Command lightgate-relay runs the bronze-to-gold fold: it reads the ledger
// log lightgate ingest wrote, projects it through the registered protocol
// adapters, and maintains the gold read-model the Orion API serves.
package main

import (
	"context"
	"encoding/json"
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
		case "config-generation":
			// The config generation this image runs (the release script reads it
			// when the image has no label).
			fmt.Println(config.ImageConfigGeneration)
			return
		}
	}
	runRelay(args)
}

func runRelay(args []string) {
	var configPath string
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "relay.yaml", "path to relay config")
	fs.BoolVar(&seedContractBuildsOnly, "seed-contract-builds", false,
		"contract-build migration step: verify every watched contract's build at the committed cursor through LIGHTGATE_RPC_URL, write them with the builds marker, print the report and exit (run with the relay stopped); exit 4 when a build is refused, exit 3 when contracts are left unverified (named in the report, an endpoint down, partial or behind included), exit 1 when the step itself fails, 0 only when every contract is verified")
	fs.Parse(args)

	if err := runRelayComposition(configPath, defaultRelayComposition()); err != nil {
		slog.Error("run relay", "error", err)
		// 1 for any failure; the seed step's verdicts exit 3 (unverified)
		// or 4 (refused); a no-trust run stopped at a refusal (RULE.md A7) 5.
		os.Exit(relay.RunExitCode(err))
	}
}

// cursorLock is the held gold advisory lock (db.AdvisoryLock in production).
// It is an interface so the composition test can stub the lock without a
// database; the lock itself stays mandatory in every composition.
type cursorLock interface {
	Release(ctx context.Context) error
}

// relayComposition is the seam between "which pools does this config open"
// and "build and run the service on them" (V1-08: the CDP source must provably
// open gold only, with no bronze handle at all — the no-raw-write property is
// structural, not a query convention). The zero value is meaningless; use
// defaultRelayComposition. Tests substitute the three hooks and assert which
// pool configs were opened and that the cursor lock was taken.
type relayComposition struct {
	openDB        func(ctx context.Context, cfg config.PostgresConfig) (*db.Repository, error)
	tryCursorLock func(ctx context.Context, gold *db.Repository, cursorName string) (cursorLock, bool, error)
	runService    func(ctx context.Context, cfg *config.RelayConfig, bronze, gold *db.Repository) error
}

func defaultRelayComposition() *relayComposition {
	return &relayComposition{
		openDB: db.New,
		tryCursorLock: func(ctx context.Context, gold *db.Repository, cursorName string) (cursorLock, bool, error) {
			return gold.TryRelayCursorLock(ctx, cursorName)
		},
		runService: buildAndRunService,
	}
}

// runRelayComposition loads the config and opens exactly the databases the
// replay source needs: bronze + gold for the default bronze source, GOLD ONLY
// for replay.source=cdp (no bronze connection exists to read or write). The
// gold cursor lock is acquired before any service construction in both modes.
func runRelayComposition(configPath string, comp *relayComposition) error {
	cfg, err := config.LoadRelay(configPath)
	if err != nil {
		return fmt.Errorf("load relay config: %w", err)
	}
	if err := cfg.CheckConfigGeneration(); err != nil {
		return fmt.Errorf("load relay config: %w", err)
	}
	slog.Info("relay startup", "build", buildinfo.Summary(), "pipeline", cfg.Pipeline, "mode", cfg.Mode, "source", cfg.Replay.Source, "cursor", cfg.Cursor.Name)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Bronze pool: the ledger log the relay reads (raw_ledgers). Gold pool: the
	// served read-model the relay writes (snapshots + cursor). In single-DB mode
	// GoldPostgres falls back to the bronze DSN and both connect to one database.
	// replay.source=cdp opens NO bronze pool at all: the CDP source reads the
	// public ledger datastore and gold is required to be an explicit DSN.
	var bronze *db.Repository
	if cfg.Replay.Source != config.ReplaySourceCDP {
		bronze, err = comp.openDB(ctx, cfg.Storage.Postgres)
		if err != nil {
			return fmt.Errorf("open bronze db: %w", err)
		}
		defer func() {
			if bronze != nil {
				bronze.Close()
			}
		}()
	}

	gold, err := comp.openDB(ctx, cfg.GoldPostgres())
	if err != nil {
		return fmt.Errorf("open gold db: %w", err)
	}
	defer func() {
		if gold != nil {
			gold.Close()
		}
	}()

	lock, acquired, err := comp.tryCursorLock(ctx, gold, cfg.Cursor.Name)
	if err != nil {
		return fmt.Errorf("acquire relay cursor lock %q: %w", cfg.Cursor.Name, err)
	}
	if !acquired {
		return fmt.Errorf("relay cursor %q is already owned by another writer (mode %s)", cfg.Cursor.Name, cfg.Mode)
	}
	defer func() {
		if err := lock.Release(context.Background()); err != nil {
			slog.Warn("release relay cursor lock", "cursor", cfg.Cursor.Name, "error", err)
		}
	}()

	return comp.runService(ctx, cfg, bronze, gold)
}

// buildAndRunService wires registry/router/store/observability onto the opened
// pools and runs the relay service. bronze is nil exactly when
// replay.source=cdp composed the run: Service.Repo then stays nil and the CDP
// replay loop never touches a bronze repository.
func buildAndRunService(ctx context.Context, cfg *config.RelayConfig, bronze, gold *db.Repository) error {
	// The registry's contract resolver reads relay_blend_discovered_contracts, a
	// gold table, so it binds to the gold pool.
	registry, err := relay.NewRegistry(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase)
	if err != nil {
		return fmt.Errorf("create relay registry: %w", err)
	}
	router := relay.NewRouter(registry)

	// Choose the gold write-mode once, here where everything is wired together.
	// Replay reprojects a whole ledger range, so it overwrites gold and sweeps out
	// any snapshot rows the corrected projection no longer produces; live only tails
	// forward and keeps the guard that skips already-stored ledgers. Everything
	// downstream of here is mode-agnostic.
	writeMode := orion.WriteConstructive
	if cfg.Mode == "replay" {
		writeMode = orion.WriteReprojectWithSweep
	}
	// Token decimals the fold could not carry are resolved from the token
	// contract itself, once per asset and memoized for the process lifetime.
	// Opt-in on LIGHTGATE_RPC_URL: without an endpoint there is nothing to ask,
	// and an asset whose decimals cannot be established stays out of the
	// registry rather than being registered at a guessed scale.
	var decimalsResolver orion.TokenDecimalsResolver
	if rpcURL := os.Getenv("LIGHTGATE_RPC_URL"); rpcURL != "" {
		decimalsResolver = orion.Memoize(&orion.SorobanDecimalsResolver{Endpoint: rpcURL})
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: gold.Pool(), Mode: writeMode, ConfigSchemas: registry.ConfigSchemas(), Decimals: decimalsResolver})
	if err != nil {
		return fmt.Errorf("create gold writer: %w", err)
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

	var repo relay.BronzeRepository
	if bronze != nil {
		repo = bronze
	}
	// A watched contract whose instance was last written before the relay
	// started folding it has no verified build, and its first write holds the
	// protocol (missing_version). With a GetLedgerEntries endpoint the relay
	// reads such a contract's instance instead, and accepts the build only
	// when the entry is no newer than the ledger being folded. The endpoint
	// is LIGHTGATE_RPC_URL; without one, nothing is seeded.
	var buildSeeder relay.BuildSeeder
	if buildRPC := strings.TrimSpace(os.Getenv("LIGHTGATE_RPC_URL")); buildRPC != "" {
		entries := relay.NewLedgerEntriesClient(buildRPC)
		defer func() { _ = entries.Close() }()
		buildSeeder = relay.NewLedgerEntryBuildSeeder(entries)
		// A contract written after the ledger being verified (a price feed
		// rewrites its instance every round) has no usable entry at the
		// endpoint; with the ledger lake configured its instance at that
		// ledger is read from the lake instead.
		if cfg.Replay.Source == config.ReplaySourceCDP {
			buildSeeder = relay.NewLakeFallbackSeeder(buildSeeder, relay.NewCDPLakeReaderOpener(cfg, slog.Default()),
				cfg.NetworkPassphrase, relay.DefaultLakeSeedWindow, slog.Default())
		}
	}
	var gapVerifier relay.GapVerifier
	if cfg.Replay.Source == config.ReplaySourceCDP {
		gapVerifier = relay.NewLakeGapVerifier(relay.NewCDPLakeReaderOpener(cfg, slog.Default()), cfg.NetworkPassphrase, relay.DefaultLakeMaxGap)
	}
	svc := &relay.Service{
		Config:               cfg,
		Repo:                 repo,
		Registry:             registry,
		Router:               router,
		Store:                store,
		Metrics:              metrics,
		Health:               health,
		Logger:               slog.Default(),
		RPCURL:               os.Getenv("LIGHTGATE_RPC_URL"),
		BuildSeeder:          buildSeeder,
		GapVerifier:          gapVerifier,
		CoverageRefreshEvery: 30 * time.Second,
		// Chunked replay builds one fresh registry per chunk child (adapters
		// carry mutable owned-sets) — same inputs as the registry above.
		RegistryFactory: func() (*relay.Registry, error) {
			return relay.NewRegistry(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase)
		},
	}
	if seedContractBuildsOnly {
		reports, err := svc.SeedContractBuilds(ctx)
		if err != nil {
			if reports != nil {
				enc := json.NewEncoder(os.Stdout)
				enc.SetIndent("", "  ")
				_ = enc.Encode(reports)
			}
			return fmt.Errorf("seed contract builds: %w", err)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(reports); err != nil {
			return err
		}
		warning, err := relay.SeedStepOutcome(reports)
		if warning != "" {
			slog.Warn(warning)
		}
		return err
	}
	if err := svc.Run(ctx); err != nil {
		return fmt.Errorf("run relay: %w", err)
	}
	return nil
}

// seedContractBuildsOnly runs the contract-build migration step instead of
// the relay (-seed-contract-builds).
var seedContractBuildsOnly bool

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
	if err := cfg.CheckConfigGeneration(); err != nil {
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

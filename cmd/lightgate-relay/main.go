package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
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

	repo, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		slog.Error("open db", "error", err)
		os.Exit(1)
	}
	defer repo.Close()

	registry, err := relay.NewRegistry(cfg.Registry, repo.Pool())
	if err != nil {
		slog.Error("create relay registry", "error", err)
		os.Exit(1)
	}
	router := relay.NewRouter(registry)
	store := orion.New(repo.Pool())

	promReg := prometheus.NewRegistry()
	metrics := observability.NewRelayMetrics(promReg)
	health := &observability.HealthState{
		Pipeline:        cfg.Pipeline,
		Source:          cfg.Mode,
		SpanStartLedger: 1,
		LastUpdatedAt:   time.Now().UTC(),
	}
	metricsSrv := observability.StartMetricsServer(cfg.Observability.MetricsPort, promReg)
	healthSrv := observability.StartHealthServer(cfg.Observability.HealthPort, repo.Pool(), health)
	defer metricsSrv.Shutdown(context.Background())
	defer healthSrv.Shutdown(context.Background())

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
		CoverageRefreshEvery: 30 * time.Second,
	}
	if err := svc.Run(ctx); err != nil {
		slog.Error("run relay", "error", err)
		os.Exit(1)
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
	repo, err := db.New(context.Background(), cfg.Storage.Postgres)
	if err != nil {
		slog.Error("open db", "error", err)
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

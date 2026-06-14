package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/orion/lightgate-relay/internal/blendstate"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "run":
			run(args[1:], false)
			return
		case "backfill":
			run(args[1:], true)
			return
		case "validate":
			validate(args[1:])
			return
		}
	}
	run(args, false)
}

func run(args []string, backfill bool) {
	var configPath string
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "blend-state-sync.yaml", "path to Blend state-sync config")
	fs.Parse(args)

	cfg, err := config.LoadBlendStateSync(configPath)
	if err != nil {
		slog.Error("load Blend state-sync config", "error", err)
		os.Exit(1)
	}
	if backfill && cfg.Range.EndLedger <= 0 {
		slog.Error("backfill requires range.end_ledger")
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	repo, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		slog.Error("open db", "error", err)
		os.Exit(1)
	}
	defer repo.Close()

	promReg := prometheus.NewRegistry()
	metrics := observability.NewBlendStateSyncMetrics(promReg)
	health := &observability.HealthState{
		Pipeline:      cfg.Pipeline,
		Source:        "raw_ledgers.raw_meta",
		LastUpdatedAt: timeNowUTC(),
	}
	metricsSrv := observability.StartMetricsServer(cfg.Observability.MetricsPort, promReg)
	healthSrv := observability.StartHealthServer(cfg.Observability.HealthPort, repo.Pool(), health)
	defer metricsSrv.Shutdown(context.Background())
	defer healthSrv.Shutdown(context.Background())

	svc := &blendstate.Service{
		Config:  cfg,
		Repo:    blendstate.NewRepository(repo.Pool()),
		Metrics: metrics,
		Health:  health,
		Logger:  slog.Default(),
	}
	if err := svc.Run(ctx); err != nil {
		slog.Error("run Blend state sync", "error", err)
		os.Exit(1)
	}
}

func validate(args []string) {
	var configPath string
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	fs.StringVar(&configPath, "config", "blend-state-sync.yaml", "path to Blend state-sync config")
	fs.Parse(args)

	cfg, err := config.LoadBlendStateSync(configPath)
	if err != nil {
		slog.Error("load Blend state-sync config", "error", err)
		os.Exit(1)
	}
	ctx := context.Background()
	repo, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		slog.Error("open db", "error", err)
		os.Exit(1)
	}
	defer repo.Close()
	svc := &blendstate.Service{
		Config: cfg,
		Repo:   blendstate.NewRepository(repo.Pool()),
		Logger: slog.Default(),
	}
	if err := svc.Validate(ctx); err != nil {
		slog.Error("validate Blend state sync", "error", err)
		os.Exit(1)
	}
	slog.Info("Blend state-sync validate ok", "pipeline", cfg.Pipeline)
}

func timeNowUTC() time.Time {
	return time.Now().UTC()
}

// Command recover-activities applies, dry-runs, or rolls back a bounded
// activity-only recovery manifest.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/recovery"
	"github.com/orion/lightgate-relay/internal/relay"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("recover-activities", flag.ContinueOnError)
	var dsn, manifestPath, outputPath, cursorName, rollbackRun string
	var generateConfig, runID, codeSHA, families, seedCursor string
	var seedCheckpoint int64
	var batchSize, maxBatches, maxInserted int
	var dryRun bool
	fs.StringVar(&dsn, "gold-dsn", os.Getenv("LIGHTGATE_GOLD_DSN"), "gold Postgres DSN")
	fs.StringVar(&manifestPath, "manifest", "", "bounded decoder manifest JSON")
	fs.StringVar(&outputPath, "output", "", "write deterministic report JSON here")
	fs.StringVar(&cursorName, "cursor", "", "dedicated activity_recovery_* cursor and lock")
	fs.StringVar(&rollbackRun, "rollback", "", "rollback this recorded run_id")
	fs.StringVar(&generateConfig, "generate-config", "", "relay config for governed Bronze/CDP manifest generation")
	fs.StringVar(&runID, "run-id", "", "immutable recovery run identifier for generation")
	fs.StringVar(&codeSHA, "code-sha", "", "decoder/fold source revision for generation")
	fs.StringVar(&families, "families", "", "comma-separated exact admitted activity families")
	fs.Int64Var(&seedCheckpoint, "seed-checkpoint", 0, "exact complete fold checkpoint at start_ledger-1")
	fs.StringVar(&seedCursor, "seed-cursor", "", "validated live fold cursor containing the seed checkpoint")
	fs.BoolVar(&dryRun, "dry-run", false, "preflight only; perform zero writes")
	fs.IntVar(&batchSize, "batch-size", 500, "durable apply batch size (1-10000)")
	fs.IntVar(&maxBatches, "max-batches", 0, "pause after this many batches in one invocation (0 unlimited)")
	fs.IntVar(&maxInserted, "max-inserted", 0, "pause when cumulative inserted rows reaches this threshold (0 unlimited)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if generateConfig != "" {
		if manifestPath != "" || rollbackRun != "" || dryRun {
			return errors.New("--generate-config cannot be combined with --manifest, --rollback, or --dry-run")
		}
		return generateManifest(generateConfig, outputPath, runID, codeSHA, families, seedCheckpoint, seedCursor)
	}
	if dsn == "" || cursorName == "" {
		return errors.New("--gold-dsn and --cursor are required")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	pool, err := db.OpenPool(ctx, dsn, db.AppRecoverActivities)
	if err != nil {
		return fmt.Errorf("open gold: %w", err)
	}
	defer pool.Close()

	if rollbackRun != "" {
		if manifestPath != "" || dryRun {
			return errors.New("--rollback cannot be combined with --manifest or --dry-run")
		}
		return recovery.Rollback(ctx, pool, cursorName, rollbackRun)
	}
	if manifestPath == "" || outputPath == "" {
		return errors.New("--manifest and --output are required for apply and dry-run")
	}
	data, err := os.ReadFile(filepath.Clean(manifestPath))
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	var manifest recovery.Manifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return fmt.Errorf("decode manifest: %w", err)
	}
	report, err := recovery.ApplyWithOptions(ctx, pool, cursorName, &manifest, recovery.ApplyOptions{
		DryRun: dryRun, BatchSize: batchSize, MaxBatches: maxBatches, MaxInserted: maxInserted,
	})
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := atomicWrite(outputPath, encoded); err != nil {
		return err
	}
	return nil
}

func generateManifest(configPath, outputPath, runID, codeSHA, familyList string, seedCheckpoint int64, seedCursor string) error {
	if outputPath == "" || runID == "" || codeSHA == "" || familyList == "" {
		return errors.New("generation requires --output, --run-id, --code-sha, and --families")
	}
	cfg, err := config.LoadRelay(configPath)
	if err != nil {
		return fmt.Errorf("load generation config: %w", err)
	}
	if cfg.Replay.StartLedger <= 0 || cfg.Replay.EndLedger < cfg.Replay.StartLedger {
		return errors.New("generation config requires exact positive replay.start_ledger and replay.end_ledger")
	}
	if len(cfg.Cursor.Name) < len("activity_recovery_") || cfg.Cursor.Name[:len("activity_recovery_")] != "activity_recovery_" {
		return errors.New("generation config cursor.name must begin with activity_recovery_")
	}
	families := splitFamilies(familyList)
	fingerprint, err := relay.RelayStateConfigFingerprint(cfg)
	if err != nil {
		return fmt.Errorf("fingerprint generation config: %w", err)
	}
	builder, err := recovery.NewBuilder(runID, cfg.Replay.Source, codeSHA, fingerprint, recovery.Range{
		Start: cfg.Replay.StartLedger,
		End:   cfg.Replay.EndLedger,
	}, seedCheckpoint, seedCursor, families)
	if err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	var bronze *db.Repository
	if cfg.Replay.Source != config.ReplaySourceCDP {
		bronze, err = db.NewNamed(ctx, cfg.Storage.Postgres, db.AppRecoverActivities)
		if err != nil {
			return fmt.Errorf("open bronze source: %w", err)
		}
		defer bronze.Close()
	}
	gold, err := db.NewNamed(ctx, cfg.GoldPostgres(), db.AppRecoverActivities)
	if err != nil {
		return fmt.Errorf("open checkpoint gold: %w", err)
	}
	defer gold.Close()
	lock, acquired, err := gold.TryRelayCursorLock(ctx, cfg.Cursor.Name)
	if err != nil {
		return fmt.Errorf("acquire manifest generation lock: %w", err)
	}
	if !acquired {
		return fmt.Errorf("activity recovery cursor %q is already owned", cfg.Cursor.Name)
	}
	defer lock.Release(context.Background())

	registry, err := relay.NewRegistry(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase)
	if err != nil {
		return fmt.Errorf("create registry: %w", err)
	}
	metrics := observability.NewRelayMetrics(prometheus.NewRegistry())
	health := &observability.HealthState{
		Pipeline: cfg.Pipeline, Source: "activity_manifest",
		SpanStartLedger: cfg.Replay.StartLedger, LastUpdatedAt: time.Now().UTC(),
	}
	var source relay.BronzeRepository
	if bronze != nil {
		source = bronze
	}
	service := &relay.Service{
		Config: cfg, Repo: source, Registry: registry, Router: relay.NewRouter(registry),
		Store: orion.New(gold.Pool()), Metrics: metrics, Health: health, Logger: slog.Default(),
		ActivityManifestMode:       true,
		ActivityManifestSeedLedger: seedCheckpoint,
		ActivityManifestSeedCursor: seedCursor,
		ActivityManifestSink:       builder.AddBinding,
	}
	if err := service.Run(ctx); err != nil {
		return fmt.Errorf("generate activity manifest: %w", err)
	}
	manifest, err := builder.Manifest(cfg.Cursor.Name)
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("encode generated manifest: %w", err)
	}
	return atomicWrite(outputPath, append(encoded, '\n'))
}

func splitFamilies(value string) []string {
	var out []string
	for _, family := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(family); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func atomicWrite(path string, data []byte) error {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	tmp, err := os.CreateTemp(dir, ".activity-recovery-*.tmp")
	if err != nil {
		return fmt.Errorf("create report temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write report: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync report: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close report: %w", err)
	}
	if err := os.Rename(tmpName, clean); err != nil {
		return fmt.Errorf("publish report: %w", err)
	}
	return nil
}

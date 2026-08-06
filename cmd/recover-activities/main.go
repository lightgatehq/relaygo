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
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/recovery"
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
	var dryRun bool
	fs.StringVar(&dsn, "gold-dsn", os.Getenv("LIGHTGATE_GOLD_DSN"), "gold Postgres DSN")
	fs.StringVar(&manifestPath, "manifest", "", "bounded decoder manifest JSON")
	fs.StringVar(&outputPath, "output", "", "write deterministic report JSON here")
	fs.StringVar(&cursorName, "cursor", "", "dedicated activity_recovery_* cursor and lock")
	fs.StringVar(&rollbackRun, "rollback", "", "rollback this recorded run_id")
	fs.BoolVar(&dryRun, "dry-run", false, "preflight only; perform zero writes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if dsn == "" || cursorName == "" {
		return errors.New("--gold-dsn and --cursor are required")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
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
	report, err := recovery.Apply(ctx, pool, cursorName, &manifest, dryRun)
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

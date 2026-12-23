package i4

import (
	"context"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"io"
	"log/slog"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestI4_DSNSplit_BronzeReadGoldWrite automates the bronze/gold DSN-split smoke
// the reviewer ran by hand. It stands up TWO shared-nothing Postgres nodes — the
// bronze node gets only the bronze schema + the seeded raw_ledgers, the gold node
// gets only the relay's gold migrations — runs the relay with gold_dsn pointed at
// the gold node, then asserts the split routed correctly: the cursor (a gold
// write) advanced in the GOLD node and the cursors relation is absent from the
// bronze node, while raw_ledgers (the bronze read source) lives in the BRONZE node
// and is absent from the gold node. Collapsing both pools onto one DB (the
// single-DB fall-back the determinism legs use, and the latent-bug shape that
// already shipped cursorStart) would write the cursor onto the bronze node — which
// this fails on. Docker-gated like the rest of the I4 harness.
func TestI4_DSNSplit_BronzeReadGoldWrite(t *testing.T) {
	settings := requireI4Harness(t)
	gt, err := LoadGroundTruth()
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	bronzeNode := mustStartNode(ctx, t, 0)
	goldNode := mustStartNode(ctx, t, 1)

	// Bronze node: bronze schema + seeded raw_ledgers ONLY — no gold migrations, so
	// any gold relation appearing here means a gold write collapsed onto bronze.
	if _, err := bronzeNode.admin.Exec(ctx, bronzeDDL); err != nil {
		t.Fatalf("create bronze schema: %v", err)
	}
	if err := seedBronze(ctx, bronzeNode.admin, settings.bronze); err != nil {
		t.Fatalf("seed bronze: %v", err)
	}
	// Gold node: relay gold migrations ONLY — no bronze schema, so a bronze read
	// routed here would fail to find raw_ledgers.
	if err := applyRelayMigrations(ctx, goldNode.admin); err != nil {
		t.Fatalf("migrate gold schema: %v", err)
	}

	const cursorName = "relay_blend_dsn_split"
	cfg := &config.RelayConfig{
		Mode:              "replay",
		Pipeline:          "lightgate-relay-dsn-split",
		NetworkPassphrase: networkPassphrase(),
		Replay: config.RelayReplayConfig{
			StartLedger: settings.start,
			EndLedger:   settings.end,
			BatchSize:   500,
		},
		Storage: config.StorageConfig{Postgres: config.PostgresConfig{
			ConnectionString: bronzeNode.dsn, // bronze pool
			GoldDSN:          goldNode.dsn,   // gold pool — the split under test
			MaxConns:         8,
			MinConns:         1,
		}},
		Cursor: config.RelayCursorConfig{Name: cursorName, Kind: "event_backfill"},
		Registry: config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
			Enabled:                  true,
			AdapterID:                "blend",
			ProtocolID:               "blend",
			ContractIDs:              config.ContractRefs(gt.Meta.PoolContract),
			DiscoveryRefreshInterval: time.Hour,
		}},
	}

	if err := runSplitReplay(ctx, cfg); err != nil {
		t.Fatalf("split-mode replay: %v", err)
	}

	// Gold write landed in the gold node: the cursor advanced to the range end.
	var cursorLedger int64
	if err := goldNode.admin.QueryRow(ctx,
		`SELECT ledger FROM cursors WHERE name = $1`, cursorName).Scan(&cursorLedger); err != nil {
		t.Fatalf("read cursor from gold node: %v", err)
	}
	if cursorLedger != settings.end {
		t.Fatalf("gold cursor at ledger %d, want %d (gold write did not advance in the gold DB)", cursorLedger, settings.end)
	}

	// The gold write must NOT have collapsed onto the bronze node: it carries no
	// gold schema, so the cursors relation is absent there.
	if rel := regclass(ctx, t, bronzeNode.admin, "cursors"); rel != "" {
		t.Fatalf("bronze node has a cursors relation (%s) — gold writes collapsed onto bronze", rel)
	}

	// Bronze read came from the bronze node: raw_ledgers is here and populated.
	var rawCount int
	if err := bronzeNode.admin.QueryRow(ctx, `SELECT count(*) FROM raw_ledgers`).Scan(&rawCount); err != nil {
		t.Fatalf("count raw_ledgers in bronze node: %v", err)
	}
	if rawCount != len(settings.bronze) {
		t.Fatalf("bronze node raw_ledgers = %d rows, want %d", rawCount, len(settings.bronze))
	}
	// And the gold node never received the bronze table.
	if rel := regclass(ctx, t, goldNode.admin, "raw_ledgers"); rel != "" {
		t.Fatalf("gold node has a raw_ledgers relation (%s) — bronze reads routed to gold", rel)
	}
}

// runSplitReplay wires and runs the relay Service in mode:replay with distinct
// bronze and gold pools — the same composition root the binary and the harness use
// (see harness.runReplay), but with gold_dsn set so GoldPostgres resolves to a
// different database than the bronze ConnectionString.
func runSplitReplay(ctx context.Context, cfg *config.RelayConfig) error {
	bronze, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		return err
	}
	defer bronze.Close()
	gold, err := db.New(ctx, cfg.GoldPostgres())
	if err != nil {
		return err
	}
	defer gold.Close()

	registry, err := relay.NewRegistryWithVersions(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase, cvtest.Allowlist())
	if err != nil {
		return err
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: gold.Pool(), Mode: orion.WriteReprojectWithSweep})
	if err != nil {
		return err
	}

	svc := &relay.Service{
		Config:               cfg,
		Repo:                 bronze,
		Registry:             registry,
		Router:               relay.NewRouter(registry),
		Store:                store,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{Pipeline: "dsn-split", Source: "replay", SpanStartLedger: cfg.Replay.StartLedger, LastUpdatedAt: time.Now().UTC()},
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		CoverageRefreshEvery: time.Hour,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	return svc.Run(runCtx)
}

// mustStartNode starts one timescaledb node and registers its teardown.
func mustStartNode(ctx context.Context, t *testing.T, idx int) *pgNode {
	t.Helper()
	node, err := startNode(ctx, TimescaleImage, idx)
	if node != nil {
		t.Cleanup(func() {
			if node.admin != nil {
				node.admin.Close()
			}
			_ = exec.Command("docker", "rm", "-f", node.name).Run()
		})
	}
	if err != nil {
		t.Fatalf("start node %d: %v", idx, err)
	}
	return node
}

// regclass returns the resolved relation name if it exists in the node, or "" when
// the relation is absent (to_regclass yields NULL).
func regclass(ctx context.Context, t *testing.T, pool *pgxpool.Pool, relation string) string {
	t.Helper()
	var name *string
	if err := pool.QueryRow(ctx, `SELECT to_regclass($1)::text`, relation).Scan(&name); err != nil {
		t.Fatalf("to_regclass(%s): %v", relation, err)
	}
	if name == nil {
		return ""
	}
	return *name
}

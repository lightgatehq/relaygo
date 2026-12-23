// Package i4 is the determinism/conformance harness: it stands up N+1
// shared-nothing Postgres containers, runs the relay in mode:replay over a
// fixed bronze range, and proves the folded pipeline is deterministic — a
// reference relay run TWICE into the same gold DB is byte-identical, and the
// N-way union of independent replicas equals that reference — then diffs the
// reference gold against the frozen testnet oracle.
//
// The harness runs replay because mode is a config value, not a code fork —
// replay is the shipping path, so testing replay tests the live binary. The
// reference leg runs the range twice and asserts byte-identical, which folds the
// replay-idempotency / already-stored-guard / reproject / orphan-sweep coverage in
// WITHOUT a standalone single-relay middle tier (two tiers only: pure projection
// tests + this harness).
//
// There is no current-system baseline here. The harness points at the NEW folded
// in-process pipeline; the older "baseline against the current system" gate is
// dropped in favor of getting the new pipeline proven directly.
package i4

import (
	"context"
	"encoding/base64"
	"fmt"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TimescaleImage is the pinned Postgres image — identical to the one the gold
// schema guard / store tests stand up, and to plane's deleted compose, so I4
// migrates and replays against exactly the shipping engine version.
const TimescaleImage = "timescale/timescaledb:2.28.1-pg17"

// bronzeDDL is the minimal lightgate-owned bronze schema. lightgate is the
// canonical bronze writer, so relay's own migrations do NOT create raw_ledgers.
// The harness creates it itself and seeds raw_ledgers with the fixed fixture
// range; the relay's replay reads raw_meta straight from here (bronze-direct,
// no NATS). raw_transactions/operations/contract_events exist (unconditionally
// queried by the bundle reader) but stay empty for a state-only replay fixture.
const bronzeDDL = `
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE IF NOT EXISTS raw_ledgers (
    ledger_seq BIGINT PRIMARY KEY,
    ledger_hash TEXT NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,
    source_name TEXT NOT NULL,
    raw_meta BYTEA
);
CREATE TABLE IF NOT EXISTS raw_transactions (
    tx_hash TEXT PRIMARY KEY,
    ledger_seq BIGINT NOT NULL,
    tx_index INT NOT NULL,
    succeeded BOOLEAN NOT NULL,
    raw_tx BYTEA
);
CREATE TABLE IF NOT EXISTS raw_operations (
    ledger_seq BIGINT NOT NULL,
    tx_hash TEXT NOT NULL,
    op_index INT NOT NULL,
    op_type TEXT NOT NULL,
    source_account TEXT,
    raw_op BYTEA,
    PRIMARY KEY (tx_hash, op_index)
);
CREATE TABLE IF NOT EXISTS raw_contract_events (
    ledger_seq BIGINT NOT NULL,
    tx_hash TEXT NOT NULL,
    event_index INT NOT NULL,
    contract_id TEXT,
    topic TEXT,
    raw_event BYTEA,
    PRIMARY KEY (tx_hash, event_index)
);`

// BronzeLedger is one fixture ledger: the base64 close-meta XDR the projector
// folds, plus its sequence + close time.
type BronzeLedger struct {
	LedgerSeq  int64
	LedgerHash string
	CloseTime  time.Time
	RawMetaB64 string
	// Events are optional synthetic raw contract events seeded alongside the
	// ledger. The live replay only runs an adapter's Transform for ledgers with
	// routed events, so a leg that must materialize gold (positions, reserves,
	// summaries) from folded state seeds one event per ledger; the committed
	// state-only fixture carries none.
	Events []BronzeEvent
}

// BronzeEvent is one synthetic raw_contract_events row for a bronze ledger.
type BronzeEvent struct {
	TxHash     string
	EventIndex int
	ContractID string
	Topic      string
	Raw        []byte
}

// HarnessConfig is the single config knob for an I4 run — the bronze range stays
// a config value so it can be re-pinned without a code change.
type HarnessConfig struct {
	Image             string
	Replicas          int
	StartLedger       int64
	EndLedger         int64
	NetworkPassphrase string
	PoolContractIDs   []string
	CursorName        string
	Bronze            []BronzeLedger
	// Versions is the contract-version allow-list the relays under test fold
	// with; nil means the relay's checked-in allow-list.
	Versions *contractversions.Allowlist
}

type pgNode struct {
	name  string
	port  int
	dsn   string
	admin *pgxpool.Pool
}

// Harness owns the container lifecycle deterministically. Teardown removes every
// container it created; it is never tied to an external session/tmux/compose
// project — the same "lifecycle is intrinsic" property the binary has, which is
// exactly why `go test` can invoke this harness directly.
type Harness struct {
	cfg       HarnessConfig
	reference *pgNode
	replicas  []*pgNode
	all       []*pgNode
}

// NewHarness stands up N+1 timescaledb containers on explicit, OS-allocated
// non-default ports (never the default Postgres port — the RUNBOOK native-vs-docker
// port trap), migrates each with the relay's migration set, and seeds the fixed
// bronze range into every node. On any error it tears everything down.
func NewHarness(ctx context.Context, cfg HarnessConfig) (*Harness, error) {
	if cfg.Image == "" {
		cfg.Image = TimescaleImage
	}
	if cfg.Replicas <= 0 {
		cfg.Replicas = 2
	}
	if cfg.CursorName == "" {
		cfg.CursorName = "relay_blend_i4"
	}
	h := &Harness{cfg: cfg}

	total := cfg.Replicas + 1
	for i := 0; i < total; i++ {
		node, err := startNode(ctx, cfg.Image, i)
		if node != nil {
			h.all = append(h.all, node)
		}
		if err != nil {
			h.Teardown()
			return nil, fmt.Errorf("start node %d: %w", i, err)
		}
	}
	h.reference = h.all[0]
	h.replicas = h.all[1:]

	for _, node := range h.all {
		if err := prepareNode(ctx, node, cfg.Bronze); err != nil {
			h.Teardown()
			return nil, fmt.Errorf("prepare node %s: %w", node.name, err)
		}
	}
	return h, nil
}

func startNode(ctx context.Context, image string, idx int) (*pgNode, error) {
	port, err := freePort()
	if err != nil {
		return nil, fmt.Errorf("allocate port: %w", err)
	}
	name := fmt.Sprintf("relay-i4-%d-%d", os.Getpid(), idx)
	// Run postgres on the OS-allocated port via `-c port=N` and publish only that
	// port on loopback, so two nodes never collide and the default-port trap is
	// structurally impossible.
	runArgs := []string{
		"run", "-d", "--rm", "--name", name,
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_USER=postgres",
		"-e", "POSTGRES_DB=postgres",
		"-p", fmt.Sprintf("127.0.0.1:%d:%d", port, port),
		image,
		"-c", fmt.Sprintf("port=%d", port),
	}
	if out, err := exec.CommandContext(ctx, "docker", runArgs...).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("docker run: %w: %s", err, out)
	}
	node := &pgNode{
		name: name,
		port: port,
		dsn:  fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable", port),
	}
	if err := waitReady(ctx, node); err != nil {
		return node, err
	}
	pool, err := pgxpool.New(ctx, node.dsn)
	if err != nil {
		return node, fmt.Errorf("open admin pool: %w", err)
	}
	node.admin = pool
	return node, nil
}

// waitReady polls pg_isready inside the container (the pinned image's healthcheck
// idiom) and then confirms a real connection from the host before returning.
func waitReady(ctx context.Context, node *pgNode) error {
	deadline := time.Now().Add(120 * time.Second)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		check := exec.CommandContext(ctx, "docker", "exec", node.name,
			"pg_isready", "-h", "127.0.0.1", "-p", fmt.Sprint(node.port), "-U", "postgres")
		if check.Run() == nil {
			pool, err := pgxpool.New(ctx, node.dsn)
			if err == nil {
				pingErr := pool.Ping(ctx)
				pool.Close()
				if pingErr == nil {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("postgres %s not ready before deadline", node.name)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func prepareNode(ctx context.Context, node *pgNode, bronze []BronzeLedger) error {
	return prepareDatabase(ctx, node.admin, bronze)
}

// prepareDatabase makes one database a complete shared-nothing relay node:
// bronze schema + gold migrations + the seeded fixture range. Factored out of
// prepareNode so the non-docker handover leg can prepare plain databases on the
// operator's test server exactly like a harness container.
func prepareDatabase(ctx context.Context, pool *pgxpool.Pool, bronze []BronzeLedger) error {
	if _, err := pool.Exec(ctx, bronzeDDL); err != nil {
		return fmt.Errorf("create bronze schema: %w", err)
	}
	if err := applyRelayMigrations(ctx, pool); err != nil {
		return fmt.Errorf("migrate gold schema: %w", err)
	}
	if err := seedBronze(ctx, pool, bronze); err != nil {
		return fmt.Errorf("seed bronze: %w", err)
	}
	return nil
}

// applyRelayMigrations applies the relay's `migrations/*.sql` in sorted order —
// the exact glob+order `lightgate-relay migrate` runs (a raw-SQL glob runner, not
// an ORM), reused here so every I4 node is migrated identically to a shipped relay.
func applyRelayMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	matches, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		return err
	}
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return fmt.Errorf("read migration %s: %w", path, err)
		}
		if _, err := pool.Exec(ctx, string(b)); err != nil {
			return fmt.Errorf("apply migration %s: %w", path, err)
		}
	}
	return nil
}

func seedBronze(ctx context.Context, pool *pgxpool.Pool, bronze []BronzeLedger) error {
	for _, led := range bronze {
		raw, err := base64.StdEncoding.DecodeString(led.RawMetaB64)
		if err != nil {
			return fmt.Errorf("decode raw_meta for ledger %d: %w", led.LedgerSeq, err)
		}
		hash := led.LedgerHash
		if hash == "" {
			hash = fmt.Sprintf("i4-%d", led.LedgerSeq)
		}
		closeTime := led.CloseTime
		if closeTime.IsZero() {
			closeTime = time.Unix(1_700_000_000+led.LedgerSeq, 0).UTC()
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO raw_ledgers (ledger_seq, ledger_hash, close_time, source_name, raw_meta)
			VALUES ($1, $2, $3, 'i4-fixture', $4)
			ON CONFLICT (ledger_seq) DO UPDATE SET raw_meta = EXCLUDED.raw_meta
		`, led.LedgerSeq, hash, closeTime.UTC(), raw); err != nil {
			return fmt.Errorf("insert raw_ledger %d: %w", led.LedgerSeq, err)
		}
		for _, evt := range led.Events {
			if _, err := pool.Exec(ctx, `
				INSERT INTO raw_contract_events (ledger_seq, tx_hash, event_index, contract_id, topic, raw_event)
				VALUES ($1, $2, $3, $4, $5, $6)
				ON CONFLICT (tx_hash, event_index) DO UPDATE SET raw_event = EXCLUDED.raw_event
			`, led.LedgerSeq, evt.TxHash, evt.EventIndex, evt.ContractID, evt.Topic, evt.Raw); err != nil {
				return fmt.Errorf("insert raw_contract_event %d/%s: %w", led.LedgerSeq, evt.TxHash, err)
			}
		}
	}
	return nil
}

// RunReference replays the fixed range into the reference gold DB. Calling it
// twice is the idempotency leg: the second pass reprojects-with-sweep over
// the same range and must leave byte-identical gold.
func (h *Harness) RunReference(ctx context.Context) error {
	return h.runReplay(ctx, h.reference)
}

// RunReplicas replays the same fixed range into each shared-nothing replica DB,
// every replica with its own DSN + cursor — the N-way leg.
func (h *Harness) RunReplicas(ctx context.Context) error {
	for i, node := range h.replicas {
		if err := h.runReplay(ctx, node); err != nil {
			return fmt.Errorf("replica %d: %w", i, err)
		}
	}
	return nil
}

// runReplay wires and runs the relay Service in mode:replay against one node,
// in-process, over the harness's fixed range.
func (h *Harness) runReplay(ctx context.Context, node *pgNode) error {
	return runRelayReplay(ctx, replayRun{
		DSN:               node.dsn,
		NetworkPassphrase: h.cfg.NetworkPassphrase,
		CursorName:        h.cfg.CursorName,
		ContractIDs:       h.cfg.PoolContractIDs,
		StartLedger:       h.cfg.StartLedger,
		EndLedger:         h.cfg.EndLedger,
		Versions:          h.cfg.Versions,
	})
}

// replayRun parameterizes one in-process replay pass: the node DSN, the range —
// StartLedger 0 means RESUME FROM THE GOLD CURSOR, the shipped relay's own
// resume semantics — and the identity/ownership config.
type replayRun struct {
	DSN               string
	NetworkPassphrase string
	CursorName        string
	ContractIDs       []string
	StartLedger       int64
	EndLedger         int64
	Versions          *contractversions.Allowlist
}

// runRelayReplay wires and runs a FRESH relay Service in mode:replay — the same
// composition root main.go uses, invoked in-process (no spawned binary, no
// session). Every call builds a brand-new adapter/registry/router/store, so two
// consecutive calls against one DSN are two relay INSTANCES: exactly the
// operational relay-replacement story (retire one, a new one resumes from the
// cursor). Replay uses reproject-with-sweep so the idempotency/orphan-sweep
// coverage lands here.
func runRelayReplay(ctx context.Context, run replayRun) error {
	// Mirror the binary's composition root: a bronze pool for raw_ledgers reads and
	// a gold pool for the writes/cursor. The harness seeds bronze and migrates gold
	// into one node, so cfg leaves gold_dsn unset and both pools resolve to the same
	// node DSN — exercising the single-DB fall-back the I4 determinism legs assert.
	cfg := &config.RelayConfig{
		Mode:              "replay",
		Pipeline:          "lightgate-relay-i4",
		NetworkPassphrase: run.NetworkPassphrase,
		// The I4 legs compare against the FROZEN testnet oracle, which was
		// captured under whole-state emission; pin the legacy path explicitly
		// so the harness's ground truth stays stable. Re-freezing the oracle
		// under dirty-set emission (the production default) is tracked in the
		// dirty-emission PR notes.
		EmissionMode: "full",
		Replay: config.RelayReplayConfig{
			StartLedger: run.StartLedger,
			EndLedger:   run.EndLedger,
			BatchSize:   500,
		},
		Storage: config.StorageConfig{Postgres: config.PostgresConfig{
			ConnectionString: run.DSN,
			MaxConns:         8,
			MinConns:         1,
		}},
		Cursor: config.RelayCursorConfig{Name: run.CursorName, Kind: "event_backfill"},
		Registry: config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
			Enabled:                  true,
			AdapterID:                "blend",
			ProtocolID:               "blend",
			ContractIDs:              config.ContractRefs(run.ContractIDs...),
			DiscoveryRefreshInterval: time.Hour,
		}},
	}

	bronze, err := db.New(ctx, cfg.Storage.Postgres)
	if err != nil {
		return fmt.Errorf("open relay bronze repo: %w", err)
	}
	defer bronze.Close()

	gold, err := db.New(ctx, cfg.GoldPostgres())
	if err != nil {
		return fmt.Errorf("open relay gold repo: %w", err)
	}
	defer gold.Close()

	allow := run.Versions
	if allow == nil {
		if allow, err = contractversions.Embedded(); err != nil {
			return err
		}
	}
	registry, err := relay.NewRegistryWithVersions(cfg.Registry, gold.Pool(), cfg.NetworkPassphrase, allow)
	if err != nil {
		return fmt.Errorf("build registry: %w", err)
	}
	router := relay.NewRouter(registry)
	store, err := orion.NewWriter(orion.WriterConfig{Pool: gold.Pool(), Mode: orion.WriteReprojectWithSweep, ConfigSchemas: registry.ConfigSchemas()})
	if err != nil {
		return fmt.Errorf("build gold writer: %w", err)
	}

	svc := &relay.Service{
		Config:               cfg,
		Repo:                 bronze,
		Registry:             registry,
		Router:               router,
		Store:                store,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{Pipeline: "i4", Source: "replay", SpanStartLedger: run.StartLedger, LastUpdatedAt: time.Now().UTC()},
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		RPCURL:               "",
		CoverageRefreshEvery: time.Hour,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	return svc.Run(runCtx)
}

// ReferencePool / ReplicaPools expose the admin pools for the comparator to read
// gold from. They are the harness's own connections, separate from the per-run
// relay repo pools (which open + close inside runReplay).
func (h *Harness) ReferencePool() *pgxpool.Pool { return h.reference.admin }

// ReplicaPools returns the replica admin pools in node order.
func (h *Harness) ReplicaPools() []*pgxpool.Pool {
	pools := make([]*pgxpool.Pool, 0, len(h.replicas))
	for _, node := range h.replicas {
		pools = append(pools, node.admin)
	}
	return pools
}

// ReferenceDSN / ReplicaDSNs expose the node DSNs so a leg can drive its own
// replayRun passes (explicit range or cursor-resume) against a harness node.
func (h *Harness) ReferenceDSN() string { return h.reference.dsn }

// ReplicaDSNs returns the replica DSNs in node order.
func (h *Harness) ReplicaDSNs() []string {
	dsns := make([]string, 0, len(h.replicas))
	for _, node := range h.replicas {
		dsns = append(dsns, node.dsn)
	}
	return dsns
}

// Teardown closes every admin pool and force-removes every container the harness
// created. Safe to call on a partially-constructed harness (nodes that failed to
// start are still recorded so they get cleaned up).
func (h *Harness) Teardown() {
	for _, node := range h.all {
		if node == nil {
			continue
		}
		if node.admin != nil {
			node.admin.Close()
		}
		_ = exec.Command("docker", "rm", "-f", node.name).Run()
	}
}

// freePort asks the OS for an unused TCP port on loopback and returns it. Using an
// OS-allocated port (rather than a hardcoded one) guarantees N+1 nodes never
// collide and keeps any default-port literal out of the harness entirely.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

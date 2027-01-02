package relay

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/network"
	"gopkg.in/yaml.v3"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// End to end, against real gold (the migrations on a private database) and
// the real adapters as the registry builds them from config, driven through
// Service.Run: restart, failed catch-up, chunked replay, pinned re-fold, the
// first start on existing gold (the -seed-contract-builds step) and a gap
// folded by a non-enforcing image.

func newE2EPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed version end-to-end test")
	}
	// One database per test and checkout: two checkouts testing against one
	// server never drop each other's database.
	wd, _ := os.Getwd()
	name := fmt.Sprintf("relay_e2e_%08x_%s", crc32.ChecksumIEEE([]byte(wd)), strings.ToLower(strings.NewReplacer("/", "_", "-", "_").Replace(t.Name())))
	if len(name) > 63 {
		name = name[:63]
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{name}.Sanitize()); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	admin.Close()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	matches, _ := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(b)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}
	return pool
}

// allowlistApprovingPool is the checked-in list plus build approved for
// Blend's pool role: the reviewed release a pinned re-fold runs under.
func allowlistApprovingPool(t *testing.T, build string) *contractversions.Allowlist {
	t.Helper()
	raw, err := os.ReadFile("../contractversions/allowlist.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	protocols := doc["protocols"].(map[string]any)
	protocols["blend"] = append(protocols["blend"].([]any), map[string]any{"role": "pool", "hash": build, "evidence": "test approval"})
	out, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	allow, err := contractversions.Parse(out)
	if err != nil {
		t.Fatal(err)
	}
	return allow
}

type e2e struct {
	t       *testing.T
	pool    *pgxpool.Pool
	bundles []*db.RawLedgerBundle
}

// e2eScript: all four real contracts created on approved builds at 10, and
// each written every ledger; upgrades maps a ledger to Blend's pool build
// installed there.
func newE2E(t *testing.T, to int64, upgrades map[int64]string) *e2e {
	t.Helper()
	script := ledgerScript{}
	for seq := int64(10); seq <= to; seq++ {
		var w []ledgerChange
		for _, c := range realCases {
			if seq == 10 {
				w = append(w, ledgerChange{entry: instanceEntry(t, c.hash(t), c.build), created: true})
			}
			w = append(w, c.write(t))
		}
		if b, ok := upgrades[seq]; ok {
			w = append(w, realCases[0].instance(t, b))
		}
		script[seq] = map[string][]ledgerChange{"all": w}
	}
	return &e2e{t: t, pool: newE2EPool(t), bundles: bundlesFor(t, 10, to, script)}
}

type e2eOpt struct {
	start, end int64
	chunks     int
	allow      *contractversions.Allowlist
	seeder     BuildSeeder
	repo       *fakeBronzeRepo
	checkpoint int64
	gap        GapVerifier
}

func (e *e2e) service(o e2eOpt) *Service {
	t := e.t
	t.Helper()
	allow := o.allow
	if allow == nil {
		var err error
		if allow, err = contractversions.Embedded(); err != nil {
			t.Fatal(err)
		}
	}
	factory := func() (*Registry, error) {
		return NewRegistryWithVersions(realRegistryConfig(), nil, network.TestNetworkPassphrase, allow)
	}
	registry, err := factory()
	if err != nil {
		t.Fatal(err)
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: e.pool, ConfigSchemas: registry.ConfigSchemas()})
	if err != nil {
		t.Fatal(err)
	}
	repo := o.repo
	if repo == nil {
		repo = &fakeBronzeRepo{bundles: e.bundles}
	}
	interval := o.checkpoint
	if interval == 0 {
		interval = 1 << 30
	}
	return &Service{
		Config: &config.RelayConfig{
			Mode:              "replay",
			NetworkPassphrase: network.TestNetworkPassphrase,
			Replay: config.RelayReplayConfig{StartLedger: o.start, EndLedger: o.end, BatchSize: 2,
				ParallelChunks: o.chunks, CheckpointIntervalLedgers: interval},
			Cursor: config.RelayCursorConfig{Name: "main", Kind: "event_backfill"},
		},
		Repo:                 repo,
		Registry:             registry,
		Router:               NewRouter(registry),
		Store:                store,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		CoverageRefreshEvery: 1 << 40,
		RegistryFactory:      factory,
		BuildSeeder:          o.seeder,
		GapVerifier:          o.gap,
	}
}

func (e *e2e) run(o e2eOpt) (*Service, error) {
	svc := e.service(o)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	return svc, svc.Run(ctx)
}

func (e *e2e) mustRun(o e2eOpt) *Service {
	e.t.Helper()
	svc, err := e.run(o)
	if err != nil {
		e.t.Fatalf("run [%d, %d]: %v", o.start, o.end, err)
	}
	return svc
}

func (e *e2e) cursor(name string) (int64, bool) {
	e.t.Helper()
	var l int64
	err := e.pool.QueryRow(context.Background(), `SELECT ledger FROM cursors WHERE name = $1`, name).Scan(&l)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false
	}
	if err != nil {
		e.t.Fatal(err)
	}
	return l, true
}

func (e *e2e) health(adapter string) (status, errText string) {
	e.t.Helper()
	var errp *string
	if err := e.pool.QueryRow(context.Background(), `SELECT status::text, error FROM adapter_health WHERE adapter_id = $1`, adapter).Scan(&status, &errp); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		e.t.Fatal(err)
	}
	if errp != nil {
		errText = *errp
	}
	return status, errText
}

func (e *e2e) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *e2e) requireHeldAt(adapter string, frontier int64) {
	e.t.Helper()
	got, ok := e.cursor("main:version_hold:" + adapter)
	if !ok || got != frontier {
		e.t.Fatalf("hold cursor %s = %d (found %v), want frontier %d", adapter, got, ok, frontier)
	}
}

func (e *e2e) requireNotHeld(adapter string) {
	e.t.Helper()
	if got, ok := e.cursor("main:version_hold:" + adapter); ok {
		e.t.Fatalf("hold cursor %s present at %d", adapter, got)
	}
}

func (e *e2e) requireMain(want int64) {
	e.t.Helper()
	if got, ok := e.cursor("main"); !ok || got != want {
		e.t.Fatalf("main cursor = %d (found %v), want %d", got, ok, want)
	}
}

// Restart: Blend is held at 12 (frontier 11); the others fold on. A fresh
// process resumes from the main cursor, catches Blend up from its frontier,
// is refused again at 12 and stays held, while the others reach the new end.
// A pinned re-fold under a release approving the build clears the hold.
func TestE2EHoldSurvivesRestartAndPinnedRefoldClearsIt(t *testing.T) {
	t.Parallel()
	e := newE2E(t, 16, map[int64]string{12: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	e.requireMain(13)
	e.requireHeldAt("blend", 11)
	if marker, ok := e.cursor(orion.BuildsMarkerName("main")); !ok || marker != 13 {
		t.Fatalf("builds marker = %d (found %v), want 13 with the cursor", marker, ok)
	}
	if st, msg := e.health("blend"); st != "degraded" || !strings.Contains(msg, holdMarker(11)) {
		t.Fatalf("blend health = %s %q, want degraded with the hold marker", st, msg)
	}

	// Restart: resume from the cursor.
	e.mustRun(e2eOpt{end: 16})
	e.requireMain(16)
	e.requireHeldAt("blend", 11)

	// Pinned re-fold from 12 under the approving release.
	e.mustRun(e2eOpt{start: 12, end: 16, allow: allowlistApprovingPool(t, buildUnknown)})
	e.requireNotHeld("blend")
	e.requireMain(16)
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM relay_contract_builds WHERE protocol = 'blend' AND executable = $1 AND ledger = 12`, buildUnknown).Scan(&n); err != nil || n != 1 {
		t.Fatalf("re-folded build rows at 12 = %d (%v), want 1", n, err)
	}
}

// Failed catch-up: the restart cannot read Blend's catch-up range; Blend is
// held as catch_up_failed and the other protocols still fold to the end.
func TestE2EFailedCatchUpHoldsOnlyThatProtocol(t *testing.T) {
	t.Parallel()
	e := newE2E(t, 16, map[int64]string{12: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 13})
	var kept []*db.RawLedgerBundle
	for _, b := range e.bundles {
		if b.LedgerSeq != 12 {
			kept = append(kept, b)
		}
	}
	e.mustRun(e2eOpt{end: 16, repo: &fakeBronzeRepo{bundles: kept}})
	e.requireMain(16)
	e.requireHeldAt("blend", 11)
	if st, msg := e.health("blend"); st != "degraded" || !strings.Contains(msg, string(reasonCatchUpFailed)) {
		t.Fatalf("blend health = %s %q, want degraded catch_up_failed", st, msg)
	}
	for _, other := range []string{"aquarius", "soroswap", "fxdao"} {
		if st, _ := e.health(other); st == "degraded" {
			t.Fatalf("%s degraded by Blend's failed catch-up", other)
		}
	}
}

// Chunked replay: a chunk holds Blend at 18; the main cursor is not
// reconciled over the range.
func TestE2EChunkedReplayHeldChunkDoesNotReconcile(t *testing.T) {
	t.Parallel()
	e := newE2E(t, 20, map[int64]string{18: buildUnknown})
	// A serial fold writes the checkpoint lattice the chunk plan seeds from.
	e.mustRun(e2eOpt{start: 10, end: 15, checkpoint: 5})
	e.requireMain(15)
	// A chunked run binds no trust: the chunk that meets the unknown build
	// stops (RULE.md A7) without writing the hold, and the main cursor is
	// not reconciled.
	_, err := e.run(e2eOpt{start: 10, end: 20, chunks: 2, checkpoint: 5})
	if !errors.As(err, new(*NoTrustStopError)) {
		t.Fatalf("chunked run = %v, want the A7 stop of the chunk that meets the refusal", err)
	}
	e.requireMain(15)
	e.requireNotHeld("blend")
	// The serial resume holds it.
	e.mustRun(e2eOpt{end: 20, checkpoint: 5})
	e.requireHeldAt("blend", 17)
}

// First start on existing gold: gold folded by a non-enforcing image (a
// cursor, no builds, no marker). Start refuses and names the step; the step
// seeds and verifies every watched contract at the cursor, writes builds and
// the marker in one transaction, and reports; folding then starts.
func TestE2EFirstStartOnExistingGoldRunsTheSeedStep(t *testing.T) {
	t.Parallel()
	e := newE2E(t, 16, nil)
	e.mustRun(e2eOpt{start: 10, end: 13})
	// What the first enforcing start finds: no builds, no marker. The fold
	// checkpoint the run wrote is kept (its builds are not trusted without
	// the marker, exactly like a non-enforcing image's checkpoint).
	e.exec(`TRUNCATE relay_contract_builds`)
	e.exec(`DELETE FROM cursors WHERE name = $1`, orion.BuildsMarkerName("main"))

	// RULE.md A6: the start holds what it cannot verify (it does not stop
	// the relay) and names the seed step at its end.
	if s0, err := e.run(e2eOpt{end: 16}); err != nil || len(s0.needSeed) == 0 {
		t.Fatalf("start without builds = %v, want a start that holds and names the seed step", err)
	}

	seeder := entriesSeeder{aquariusRouter: {Executable: aquariusRouterBuild, Ledger: 5}}
	for _, c := range realCases {
		seeder[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
	}
	// The report names a watched contract the endpoint has no entry for (the
	// command exits non-zero on it). What it did verify is written: the
	// unverified contract refuses as a missing build at its first write and
	// holds only its protocol.
	partial := entriesSeeder{}
	for _, c := range realCases {
		partial[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
	}
	if report, err := e.service(e2eOpt{seeder: partial}).SeedContractBuilds(context.Background()); err != nil || BuildReportProblems(report) != 1 {
		t.Fatalf("partial seed: problems %d (%v), want the aquarius router unverified", BuildReportProblems(report), err)
	}
	svc := e.service(e2eOpt{seeder: seeder})
	report, err := svc.SeedContractBuilds(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if problems := BuildReportProblems(report); problems != 0 {
		t.Fatalf("seed report problems: %d: %+v", problems, report)
	}
	if marker, ok := e.cursor(orion.BuildsMarkerName("main")); !ok || marker != 13 {
		t.Fatalf("marker after the step = %d (found %v), want 13", marker, ok)
	}
	e.mustRun(e2eOpt{end: 16})
	e.requireMain(16)
	for _, c := range realCases {
		e.requireNotHeld(c.protocol)
	}
}

// A gap folded by a non-enforcing image: the cursor moved to 15 past an
// upgrade at 14 to an unknown build, without the builds marker. Resumed from
// the fold checkpoint an enforcing relay wrote at 13, the fold re-reads 14
// and is refused there (frontier 13). With no usable checkpoint, the stored
// builds are not trusted at 15: the endpoint re-verifies every watched
// contract there and Blend is held from 16 (frontier 15). Either way the
// old approved hash is not carried across the gap; the others fold on.
func TestE2EGapByNonEnforcingImageIsReverified(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		checkpoint bool
		frontier   int64
	}{{"from_checkpoint", true, 13}, {"no_checkpoint", false, 15}} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newE2E(t, 18, map[int64]string{14: buildUnknown})
			e.mustRun(e2eOpt{start: 10, end: 13})
			e.exec(`UPDATE cursors SET ledger = 15 WHERE name = 'main'`)
			if !tc.checkpoint {
				e.exec(`TRUNCATE relay_fold_checkpoints`)
			}
			seeder := entriesSeeder{}
			for _, c := range realCases {
				seeder[c.contract] = bindings.ContractBuild{Executable: c.build, Ledger: 10}
			}
			seeder[realCases[0].contract] = bindings.ContractBuild{Executable: buildUnknown, Ledger: 14}
			e.mustRun(e2eOpt{end: 18, seeder: seeder})
			e.requireHeldAt("blend", tc.frontier)
			e.requireMain(18)
			for _, c := range realCases[1:] {
				e.requireNotHeld(c.protocol)
			}
		})
	}
}

const (
	aquariusRouter      = "CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK"
	aquariusRouterBuild = "06f4207b0c9ef78cc595e075ded8fa40e73fdb8346e5f9281068a2d4ba1e5037"
)

// entriesSeeder answers like a ledger-entry endpoint at its tip.
type entriesSeeder map[string]bindings.ContractBuild

func (s entriesSeeder) SeedBuilds(_ context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	out := versions.Builds{}
	for _, id := range contracts {
		if b, ok := s[id]; ok && int64(b.Ledger) <= ledger {
			out[id] = b
		}
	}
	return out, nil
}

// Stored builds come back as of the resume point, from real gold: with
// Blend's pool upgraded at 14, the builds in force at 13 are the ones from
// before the upgrade.
func TestE2EStoredBuildsAreReadAsOfTheResumePoint(t *testing.T) {
	t.Parallel()
	e := newE2E(t, 16, map[int64]string{14: buildUnknown})
	e.mustRun(e2eOpt{start: 10, end: 16, allow: allowlistApprovingPool(t, buildUnknown)})
	svc := e.service(e2eOpt{})
	for _, tc := range []struct {
		ledger int64
		want   string
	}{{13, realCases[0].build}, {14, buildUnknown}, {16, buildUnknown}} {
		builds, err := svc.storedBuildsAsOf(context.Background(), "blend", nil, tc.ledger)
		if err != nil {
			t.Fatal(err)
		}
		if got := builds[realCases[0].contract].Executable; got != tc.want {
			t.Fatalf("pool build as of %d = %q, want %q", tc.ledger, got, tc.want)
		}
	}
}

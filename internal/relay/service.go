package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/outbox"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// BronzeRepository is the slice of *db.Repository the Service uses. It exists
// so tests can substitute an in-memory implementation and observe the run
// loops (e.g. assert coverage refresh stays off the per-ledger path) without a
// live database — the same seam lightgate's ingest service grew for the same
// regression. replay.source=cdp leaves it nil: the CDP replay loop never
// touches a bronze repository.
type BronzeRepository interface {
	LatestRawLedger(ctx context.Context) (int64, bool, error)
	ListRawLedgerBundlesWithOptions(ctx context.Context, fromLedger, toLedger int64, limit int, opts db.RawLedgerBundleOptions) ([]*db.RawLedgerBundle, error)
	GetRawLedgerBundle(ctx context.Context, ledgerSeq int64) (*db.RawLedgerBundle, error)
	CatchupChunkState(ctx context.Context, ledgerSeq int64) (found bool, bronzeVerified bool, err error)
	Pool() *pgxpool.Pool
}

// Service is the fold orchestrator: it owns the run modes (live tail,
// bounded replay), drives ledgers from bronze through the projector and the
// emission passes, and flushes the results to gold in cursor-atomic
// batches. All seams (persist, checkpoint, chunk plan) are injectable
// fields so tests can pin orchestration without a database.
type Service struct {
	Config *config.RelayConfig
	// Repo is the bronze pool: it reads raw_ledgers (the ledger log) and the raw
	// coverage counts. Store is the gold pool: it writes the served read-model
	// (snapshots + cursor, one atomic tx) and is read for the cursor. In single-DB
	// mode both pools resolve to the same database.
	Repo     BronzeRepository
	Registry *Registry
	Router   *Router
	Store    *orion.Store
	Metrics  *observability.RelayMetrics
	Health   *observability.HealthState
	Logger   *slog.Logger
	RPCURL   string
	// BuildSeeder, when set, establishes the build of a contract the fold
	// writes to before any instance write of it was folded (see
	// contract_builds.go). Nil: such a write refuses as a missing build.
	BuildSeeder BuildSeeder
	// GapVerifier checks a range folded without enforcement (a rollback) in
	// the ledger lake at a start, instead of trusting or skipping it. Nil:
	// such a range is read again through BuildSeeder at the resume point.
	GapVerifier          GapVerifier
	CoverageRefreshEvery time.Duration
	// RegistryFactory builds a FRESH Registry (adapters carry mutable owned
	// sets, so two Services must never share one). Chunked replay uses it to
	// give every chunk child its own registry + router; wired in the
	// composition root (cmd/lightgate-relay) with the same inputs the parent's
	// Registry was built from. nil is guarded with a clear error — tests stub
	// it with an empty registry.
	RegistryFactory func() (*Registry, error)
	// handleBundle is the per-ledger fold step the run loops drive; nil means
	// processBundle (production). Tests inject a stub so a loop's cadence
	// behavior is observable without the fold's gold/registry dependencies.
	handleBundle func(ctx context.Context, bundle *db.RawLedgerBundle) error
	// handleBundlePre and decodeLedgerAhead are the decode-ahead pipeline's
	// seams: the fold step its consumer drives (nil means processBundlePre) and
	// the stateless decode its workers run (nil means decodeAhead). Tests
	// inject stubs to pin ordering under out-of-order decode completion, the
	// lookahead bound, and error/cancellation propagation without a database.
	handleBundlePre   func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error
	decodeLedgerAhead func(bundle *db.RawLedgerBundle) (*predecodedLedger, error)
	// persistBatchFn is the batched gold commit the flush drives; nil means
	// Store.PersistLedgers (production). Tests inject a recorder to pin batch
	// boundaries, cursor targets, and the flush-before-snapshot ordering
	// without a database.
	persistBatchFn func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error
	// goldTombstoneFallback arms the tombstone diff's gold fallback
	// (activePositionsFetcher). Set only by seedPriorPositions — i.e. only in
	// run contexts that hydrate their prior from gold (live cold start,
	// crash/handover resume); from-floor replays leave it false so closes are
	// re-derived from bronze alone.
	//
	// PRUNE(#100): the gold fallback and this flag exist to cover pairs the
	// cold-start seed misses; once a from-floor replay is the only supported
	// resume path, the fallback and its seams can go.
	goldTombstoneFallback bool
	// listCheckpoints, restoreChunkSeed and advanceCursor are the chunked
	// replay's gold seams: the checkpoint-ledger listing the chunk planner
	// reads, the child's seed-checkpoint restore, and the main-cursor
	// reconciliation. nil means the Store-backed defaults (chunked_replay.go);
	// tests inject stubs to pin the plan, the continuity invariant, and the
	// failure semantics without a database.
	listCheckpoints  func(ctx context.Context, cursorName string, start, end int64) ([]int64, error)
	restoreChunkSeed func(ctx context.Context, child *Service, cursorName string, seedLedger int64) (int64, bool, error)
	advanceCursor    func(ctx context.Context, cursorName, cursorKind string, ledgerSeq int64, closeTime time.Time) error
	// repairBoundaries is the chunked replay's post-completion boundary dedup
	// (nil means Store.RepairChunkBoundaries); it runs after every chunk has
	// committed and before the main cursor reconciles.
	repairBoundaries func(ctx context.Context, bounds []orion.ChunkBounds) (int64, error)
	// OpenCDPSource builds the bounded CDP ledger source for replay.source=cdp
	// runs; nil means the SDK-backed default (cdp_replay.go). Tests inject a
	// fake to pin range preparation, sequence verification, resume, and error
	// propagation without S3.
	OpenCDPSource func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error)
	// cursorStartFn, restoreCheckpointFn and seedResumeStateFn are the CDP
	// replay's gold resume seams: nil means the Store-backed defaults
	// (cursorStart, restoreFoldCheckpoint, and the config/positions hydration
	// pair a checkpoint-less resume needs). Tests inject stubs to pin the
	// resume contract — checkpoint+1, never re-folding committed ledgers —
	// without a database.
	cursorStartFn            func(ctx context.Context) (int64, bool, error)
	restoreCheckpointFn      func(ctx context.Context, atOrBefore int64) (int64, bool, error)
	restoreCheckpointNamedFn func(ctx context.Context, cursorName string, atOrBefore int64) (int64, bool, error)
	seedResumeStateFn        func(ctx context.Context, cursor int64) error
	// changeOnlyFloor bounds the change-only snapshot writers' baseline
	// lookback for this Service's gold commits (see PersistLedgersBounded).
	// 0 — every non-chunk pipeline — keeps the unbounded serial baseline;
	// buildChunkChild sets a chunk child's floor to its chunk start so a
	// sibling chunk's commit state can never skew what this chunk writes.
	changeOnlyFloor int64
	// pendingPersist buffers folded-but-uncommitted ledgers' gold write sets
	// (event-empty ledgers buffer nothing); pendingLedgers counts every folded
	// ledger since the last flush and pendingCursor is the last folded ledger —
	// the cursor target of the next flush. Fold-thread-only (replay and live
	// are both single-goroutine per Service.Run), so no locking.
	pendingPersist []orion.LedgerPersist
	pendingLedgers int
	pendingCursor  int64
	// pendingCloseTime is the close time of the highest folded ledger since
	// the last flush — the freshness anchor committed atomically with the
	// cursor (V1-09 D-05). Tracked separately from pendingPersist because an
	// event-empty ledger advances the cursor with no per-ledger rows to carry
	// its close time.
	pendingCloseTime time.Time
	// lastFoldedClose is the close time of the last ledger this service
	// folded: a version hold's frontier (the ledger before the refusal) is
	// committed with it.
	lastFoldedClose time.Time
	// holdBase names the main cursor that version-hold frontiers are keyed
	// by (empty: this service's own cursor). Catch-up and chunk children
	// inherit their parent's.
	holdBase string
	// catchUpFor is set on a catch-up child: the one held protocol it folds
	// alone up to the parent's cursor (see version_hold.go).
	catchUpFor string
	// loadFoldCheckpointsFn overrides the gold fold-checkpoint read (tests).
	loadFoldCheckpointsFn func(ctx context.Context, cursorName string, atOrBefore int64) ([]orion.LoadedFoldCheckpoint, error)
	// loadConfigFn overrides the gold config read of a hydrating resume
	// (tests).
	loadConfigFn func(ctx context.Context) ([]bindings.ConfigRecord, error)
	// holdFrontierReader overrides the gold read of a hold frontier (tests).
	holdFrontierReader func(ctx context.Context, name string) (int64, bool, error)
	// upsertDiscoveredFn overrides the gold write of discovered contracts
	// (tests).
	upsertDiscoveredFn func(ctx context.Context, protocol string, writes []orion.DiscoveredContractWrite) error
	// clearCursorFn overrides the gold delete of a resolved hold (tests): it
	// gets the hold cursor name.
	clearCursorFn func(ctx context.Context, name string) error
	// newExclusions counts the contracts this service excluded from a fold
	// (a chunk child's are not reconciled by its parent; see
	// chunked_replay.go).
	newExclusions int
	// noTrustWhy is why this run binds no trust (RULE.md E6), "" when it binds trust.
	noTrustWhy string
	// buildsMarkerReader overrides the gold read of the builds marker
	// (tests): it gets the main cursor name.
	buildsMarkerReader func(ctx context.Context, cursorName string) (int64, bool, error)
	// needSeed are the protocols that started with builds no one could read
	// (RULE.md A6); the run names them at its end.
	needSeed []string
	// adapterHealthReader overrides the gold read of an adapter's health row
	// (tests).
	adapterHealthReader func(ctx context.Context, adapterID string) (orion.AdapterHealthRow, bool, error)
	// ActivityManifestMode drives the existing source/decode/fold/transform
	// path as a strictly read-only activity candidate generator. It bypasses
	// protocol/discovery/health/freshness/entity/cursor/checkpoint writes and
	// sends only canonical shared-feed activities to ActivityManifestSink.
	ActivityManifestMode bool
	// ActivityManifestSeedLedger is the exact complete fold checkpoint used to
	// seed a bounded manifest range. It must equal start_ledger-1. A range
	// starting at ledger 1 needs no seed.
	ActivityManifestSeedLedger int64
	// ActivityManifestSeedCursor identifies the validated checkpoint source.
	// It is deliberately distinct from the activity_recovery_* lock/cursor.
	ActivityManifestSeedCursor string
	// ActivityManifestSink receives canonical protocol/activity pairs in
	// ordered fold order. It is required when ActivityManifestMode is enabled.
	ActivityManifestSink func(protocol string, activity bindings.Activity) error
}

// bundleHandler resolves the per-ledger fold step (see handleBundle).
func (s *Service) bundleHandler() func(ctx context.Context, bundle *db.RawLedgerBundle) error {
	if s.handleBundle != nil {
		return s.handleBundle
	}
	return s.processBundle
}

// Run executes the configured mode to completion: registration sync, cold
// start seeding, then either the bounded replay or the live NATS-triggered
// tail. It returns when the replay window is folded, the context is
// canceled, or the pipeline fails.
func (s *Service) Run(ctx context.Context) error {
	if s.ActivityManifestMode {
		if err := s.prepareActivityManifest(ctx); err != nil {
			return err
		}
	} else {
		if err := s.syncProtocolRegistrations(ctx); err != nil {
			return err
		}
	}
	if err := s.seedDiscoveredContracts(ctx); err != nil {
		return err
	}
	s.warnIfFlooredAboveDeployPins()
	defer s.sayNextStartNeedsSeed()
	switch s.Config.Mode {
	case "live":
		return s.runLive(ctx)
	case "replay":
		return s.runReplay(ctx)
	default:
		return fmt.Errorf("unsupported relay mode: %s", s.Config.Mode)
	}
}

func (s *Service) prepareActivityManifest(ctx context.Context) error {
	if s.Config == nil || s.Config.Mode != "replay" {
		return fmt.Errorf("activity manifest generation requires mode replay")
	}
	start, end := s.Config.Replay.StartLedger, s.Config.Replay.EndLedger
	if start <= 0 || end < start {
		return fmt.Errorf("activity manifest generation requires an exact positive replay range")
	}
	if s.Config.Replay.WaitForBronze {
		return fmt.Errorf("activity manifest generation rejects wait_for_bronze: coverage gaps must fail")
	}
	if s.Config.Replay.EventSource != "raw_meta" {
		return fmt.Errorf("activity manifest generation requires replay.event_source raw_meta")
	}
	if !s.Config.Replay.GoldWritesEnabled() {
		return fmt.Errorf("activity manifest generation requires transform output; gold_writes:false is incompatible")
	}
	if s.Config.Replay.ParallelChunks > 1 {
		return fmt.Errorf("activity manifest generation rejects parallel_chunks")
	}
	if s.ActivityManifestSink == nil {
		return fmt.Errorf("activity manifest generation requires an activity sink")
	}
	if start == 1 {
		if s.ActivityManifestSeedLedger != 0 || s.ActivityManifestSeedCursor != "" {
			return fmt.Errorf("activity manifest range starting at ledger 1 rejects a checkpoint seed source")
		}
		return nil
	}
	if s.ActivityManifestSeedLedger != start-1 {
		return fmt.Errorf("activity manifest range [%d,%d] requires an exact checkpoint seed at %d", start, end, start-1)
	}
	if s.ActivityManifestSeedCursor == "" || strings.HasPrefix(s.ActivityManifestSeedCursor, "activity_recovery_") {
		return fmt.Errorf("activity manifest seed cursor must name a validated non-recovery fold cursor")
	}
	restore := s.restoreCheckpointNamedFn
	if restore == nil {
		restore = s.restoreFoldCheckpointNamed
	}
	restored, ok, err := restore(ctx, s.ActivityManifestSeedCursor, s.ActivityManifestSeedLedger)
	if err != nil {
		return fmt.Errorf("restore activity manifest seed: %w", err)
	}
	if !ok || restored != s.ActivityManifestSeedLedger {
		return fmt.Errorf("activity manifest seed checkpoint mismatch: restored=%d found=%t want=%d", restored, ok, s.ActivityManifestSeedLedger)
	}
	return nil
}

// warnIfFlooredAboveDeployPins derives the bronze ingest floor from the
// configured deploy_ledger_pins and, in replay mode, warns when the replay floor
// starts ABOVE it — the deploy/bootstrap Sets for the pinned contracts (an
// oracle's initial price map, reserve config) would then never enter the fold, so
// reserves surface a null price and every health factor / USD value goes null. It
// never re-floors the run: a pin derives the floor at the ingest layer, not here.
// In live mode there is no fixed start floor, so it only logs the derived pin.
func (s *Service) warnIfFlooredAboveDeployPins() {
	pin := s.Config.Registry.Blend.MinDeployLedgerPin()
	if pin <= 0 {
		return
	}
	if s.Config.Mode == "replay" {
		if floor := s.Config.Replay.StartLedger; floor > 0 && floor > pin {
			s.Logger.Warn("replay floor is above the derived deploy-ledger pin; "+
				"bootstrap Sets for pinned contracts may be missing: HF/USD may be null, "+
				"reserve-index mappings may be incomplete (unmapped position legs are skipped "+
				"and counted, never guessed), and auction/queued-reserve coverage starts at "+
				"the floor — entries created before it and never touched in range stay absent",
				"replay_start_ledger", floor, "min_deploy_ledger_pin", pin)
			return
		}
	}
	s.Logger.Info("derived deploy-ledger floor from contract pins",
		"min_deploy_ledger_pin", pin, "mode", s.Config.Mode)
}

func (s *Service) syncProtocolRegistrations(ctx context.Context) error {
	if s.Store == nil || s.Registry == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if err := s.Store.UpsertProtocolRegistration(ctx, orion.AdapterLedgerWrite{
			AdapterID:               reg.AdapterID,
			Protocol:                reg.ProtocolID,
			ProtocolDisplayName:     reg.ProtocolDisplayName,
			ProtocolIndexingMode:    reg.ProtocolIndexingMode,
			ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
			ProtocolStatus:          reg.ProtocolStatus,
			SupportedPositionTypes:  reg.SupportedPositionTypes,
		}); err != nil {
			return fmt.Errorf("sync protocol registration %s: %w", reg.ProtocolID, err)
		}
	}
	return nil
}

func (s *Service) runReplay(ctx context.Context) error {
	if s.Config.Replay.Source == config.ReplaySourceCDP {
		// CDP replay (replay.source=cdp): a parallel source loop over the
		// public ledger datastore. No bronze repository, no LatestRawLedger,
		// no bronze coverage watch — cdp_replay.go owns range resolution,
		// resume, fetch, and source-specific health.
		return s.runReplayCDP(ctx)
	}
	startLedger := s.Config.Replay.StartLedger
	if why, err := s.bindsNoTrust(ctx, startLedger); err != nil {
		return err
	} else if why != "" && s.Store != nil {
		s.Store = s.Store.BindingNothing(trustKinds)
		s.noTrustWhy = why
		s.Logger.Warn("this run binds no contract-build trust (RULE.md E6): the next start checks the builds again", "why", why)
	}
	if startLedger > 0 {
		// A pinned re-fold rebuilds a held protocol's range from the start
		// ledger; its hold row is deleted once the run commits past it.
		if err := s.adoptHoldsForPinnedRefold(ctx, startLedger); err != nil {
			return err
		}
		if err := s.dropStoredBuildsForPinnedStart(ctx, startLedger); err != nil {
			return err
		}
		if err := s.keepExclusionsForPinnedStart(ctx, startLedger); err != nil {
			return err
		}
	}
	if startLedger <= 0 {
		cursor, found, err := s.cursorStart(ctx)
		if err != nil {
			return err
		}
		if found {
			if checkpointLedger, ok, err := s.restoreFoldCheckpoint(ctx, cursor); err != nil {
				return fmt.Errorf("restore fold checkpoint on replay resume: %w", err)
			} else if ok {
				startLedger = checkpointLedger + 1
				s.Logger.Info("restored relay fold checkpoint", "checkpoint_ledger", checkpointLedger, "cursor_ledger", cursor)
				// A hold whose frontier is at or past the checkpoint covers
				// no ledger this run folds: it ends, as on a gold resume
				// (an A6 hold after a seed step, for one).
				if err := s.clearHoldsCoveringNothing(ctx, checkpointLedger); err != nil {
					return err
				}
			} else {
				startLedger = cursor + 1
				// Resuming a prior pass mid-window: this fresh instance's in-memory fold
				// accumulator (priorState) is nil while the cursor sits far past the deploy
				// floor, so — exactly like the live cold start — hydrate the config-class
				// state (oracle map + prices, pool + reserve config) from gold before the
				// first fold. Without this a relay handover/crash-resume re-folds the tail
				// with no prices and diverges from a cold one-pass run (null valuations
				// over good gold — the restart bug, on the replay axis). An explicitly
				// pinned start_ledger skips this: a reprojection from the floor rebuilds
				// config from bronze itself.
				if err := s.seedConfigState(ctx, cursor); err != nil {
					return fmt.Errorf("seed config state on replay resume: %w", err)
				}
				// Same axis for positions: the tombstone diff bases against
				// priorState.Users, so hydrate the active position keys from gold
				// or a full exit in the resumed tail leaves a ghost row (#63).
				if err := s.seedPriorPositions(ctx, cursor); err != nil {
					return fmt.Errorf("seed prior positions on replay resume: %w", err)
				}
				if err := s.resumeHeldProtocols(ctx, cursor); err != nil {
					return fmt.Errorf("resume version-held protocols: %w", err)
				}
			}
		} else {
			startLedger = 1
		}
	}
	endLedger := s.Config.Replay.EndLedger
	if endLedger <= 0 {
		latest, found, err := s.Repo.LatestRawLedger(ctx)
		if err != nil {
			return err
		}
		if !found {
			s.Logger.Info("no raw ledgers found for replay")
			return nil
		}
		endLedger = latest
	}
	if endLedger < startLedger {
		s.Logger.Info("replay range already complete", "start", startLedger, "end", endLedger)
		return nil
	}
	s.Config.Replay.EndLedger = endLedger
	// Replay's blend-state-coverage cap is gone; one projection path, mode is a
	// parameter. The cross-process checkpoint race (the old replay coverage cap)
	// disappears once state is built in-process from bronze raw_meta — replay just
	// reads the bronze range and folds it, no waiting on a separate state-sync
	// pipeline's checkpoint.

	current := startLedger
	s.Health.Update(func(h *observability.HealthState) {
		h.SpanStartLedger = startLedger
		h.SourcePhase = "replay_backfill"
	})
	if !s.ActivityManifestMode && s.catchUpFor == "" {
		s.refreshCoverage(ctx, startLedger)
		go s.watchCoverage(ctx, startLedger)
	}
	s.Logger.Info("starting replay", "start_ledger", startLedger, "end_ledger", endLedger, "batch_size", s.Config.Replay.BatchSize, "event_source", s.Config.Replay.EventSource)
	if s.Config.Replay.ParallelChunks > 1 {
		// In-process chunked fold (config-as-mode): the explicit range is split
		// at stored fold checkpoints and folded by K child pipelines, each
		// seeded from the checkpoint at the previous chunk's end ledger
		// (chunked_replay.go). Children run with ParallelChunks=0, so each takes
		// this function's normal path — including the decode-ahead dispatch
		// below. The parent's watchCoverage ticker (started above) stays the
		// sole coverage refresher; children park theirs.
		return s.runReplayChunked(ctx, startLedger, endLedger)
	}
	if s.Config.Replay.DecodeWorkers > 0 {
		// Decode-ahead replay (config-as-mode): the stateless per-ledger decode
		// runs on a bounded worker pool ahead of the fold cursor; the serial
		// loop below is replaced by the pipeline's consumer, which applies the
		// same per-ledger step strictly in order. The default (0) keeps the
		// serial loop untouched.
		if err := s.runReplayDecodeAhead(ctx, startLedger, endLedger); err != nil {
			return err
		}
		if s.ActivityManifestMode {
			return nil
		}
		return s.emitAMMWindowEnd(ctx, endLedger)
	}
	for current <= endLedger {
		bundles, err := s.readContiguousBatch(ctx, current, endLedger, s.Config.Replay.WaitForBronze)
		if err != nil {
			return err
		}
		if len(bundles) == 0 {
			break
		}
		for _, bundle := range bundles {
			if err := s.bundleHandler()(ctx, bundle); err != nil {
				return err
			}
			current = bundle.LedgerSeq + 1
			s.Metrics.ReplayLag.Set(float64(endLedger - bundle.LedgerSeq))
			// Coverage gauges are refreshed by the watchCoverage ticker only — never
			// from this loop. Each refresh runs two COUNT(*) scans over raw_ledgers,
			// one of them over the whole ledger_seq <= cursor prefix, so a per-ledger
			// refresh costs O(rows already ingested) per folded ledger — O(N²) across
			// a mainnet replay window of ~6.8M ledgers, and enough load on a shared
			// bronze to collapse a live ingest campaign (~300 -> ~148 l/s measured
			// 2026-07-10 the moment the fold started alongside it). Keep the hot loop
			// free of coverage queries; processBundle still advances the health
			// cursor per ledger.
		}
		s.Metrics.BatchesProcessed.Inc()
	}
	// Commit whatever the last (possibly short) persist batch buffered — the
	// run's final cursor position must be durable before replay reports done.
	if !s.ActivityManifestMode {
		if err := s.flushPersist(ctx); err != nil {
			return err
		}
		return s.emitAMMWindowEnd(ctx, endLedger)
	}
	return nil
}

// emitAMMWindowEnd persists each AMM adapter's window-end snapshot after a
// bounded replay: every live holding re-valued at the protocol's last active
// ledger (see shapeAMMWindowEnd), so the positions-current view reads
// end-of-window truth. Runs after the final flush; the write commits under
// the already-final cursor.
func (s *Service) emitAMMWindowEnd(ctx context.Context, endLedger int64) error {
	// A catch-up child is not a bounded replay window: the protocol rejoins
	// the shared fold at its end, so it owes no window-end snapshot.
	if s.ActivityManifestMode || s.Registry == nil || !s.Config.Replay.GoldWritesEnabled() || s.catchUpFor != "" {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.hold != nil {
			continue
		}
		emission, ledgerSeq, closeTime, err := shapeAMMWindowEnd(reg)
		if err != nil {
			return fmt.Errorf("amm window-end snapshot %s: %w", reg.AdapterID, err)
		}
		if emission.empty() {
			continue
		}
		write := orion.AdapterLedgerWrite{
			AdapterID:               reg.AdapterID,
			Protocol:                reg.ProtocolID,
			ProtocolDisplayName:     reg.ProtocolDisplayName,
			ProtocolIndexingMode:    reg.ProtocolIndexingMode,
			ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
			ProtocolStatus:          reg.ProtocolStatus,
			SupportedPositionTypes:  reg.SupportedPositionTypes,
			ContractsTracked:        reg.ContractsTracked(),
			Version:                 "v1",
			Output: &bindings.TransformOutput{
				LedgerSeq:     ledgerSeq,
				AMMComponents: emission.components,
			},
			AMMTables: reg.AMMGoldTables,
		}
		if err := s.Store.PersistLedgers(ctx, s.Config.Cursor.Name, s.Config.Cursor.Kind, endLedger, []orion.LedgerPersist{{
			LedgerSeq: ledgerSeq,
			CloseTime: closeTime,
			Writes:    []orion.AdapterLedgerWrite{write},
		}}); err != nil {
			return fmt.Errorf("persist amm window-end snapshot %s: %w", reg.AdapterID, err)
		}
		s.Logger.Info("amm window-end snapshot persisted", "adapter", reg.AdapterID, "ledger", ledgerSeq, "components", len(emission.components))
	}
	return nil
}

func (s *Service) runLive(ctx context.Context) error {
	currentCursor, found, err := s.cursorStart(ctx)
	if err != nil {
		return fmt.Errorf("read relay live cursor: %w", err)
	}
	if !found {
		currentCursor = 0
	}
	// Cold start: the in-memory fold accumulator (priorState) is nil on a fresh
	// process, but the live cursor may be far past each adapter's deploy floor. Seed
	// priorState from persisted config so the first live fold resolves against the
	// oracle map / pool+reserve config instead of an empty prior — the durable fix
	// for the restart bug where a null-priced re-fold overwrote good gold.
	if err := s.seedConfigState(ctx, currentCursor); err != nil {
		return fmt.Errorf("seed config state on cold start: %w", err)
	}
	// Same axis for positions: without the active gold keys in priorState.Users
	// the first dirty ledger's tombstone diff sees an empty prior, so a full
	// exit right after a restart never tombstones — the ghost-position bug (#63).
	if err := s.seedPriorPositions(ctx, currentCursor); err != nil {
		return fmt.Errorf("seed prior positions on cold start: %w", err)
	}
	if err := s.resumeHeldProtocols(ctx, currentCursor); err != nil {
		return fmt.Errorf("resume version-held protocols: %w", err)
	}
	s.Health.Update(func(h *observability.HealthState) {
		h.SpanStartLedger = 1
		h.SourcePhase = "live"
	})
	s.refreshCoverage(ctx, currentCursor)
	go s.watchCoverage(ctx, 1)

	conn, err := nats.Connect(s.Config.Queue.NATS.URL)
	if err != nil {
		return fmt.Errorf("connect relay nats subscriber: %w", err)
	}
	defer conn.Close()

	js, err := conn.JetStream()
	if err != nil {
		return fmt.Errorf("open relay jetstream context: %w", err)
	}

	ledgerSubject := outbox.NATSSubject(s.Config.Queue.NATS.SubjectPrefix, outbox.SubjectLedgerClosed)
	msgCh := make(chan *nats.Msg, 4096)
	subscribeOpts := []nats.SubOpt{
		nats.ManualAck(),
		nats.AckWait(s.Config.Queue.AckWait),
	}
	if stream := s.Config.Queue.NATS.Stream; stream != "" {
		subscribeOpts = append(subscribeOpts, nats.BindStream(stream))
	}
	if durable := s.Config.Queue.DurablePrefix; durable != "" {
		subscribeOpts = append(subscribeOpts, nats.Durable(durable))
	}
	sub, err := js.ChanQueueSubscribe(ledgerSubject, s.Config.Queue.QueueGroupPrefix, msgCh, subscribeOpts...)
	if err != nil {
		return fmt.Errorf("subscribe ledger topic: %w", err)
	}
	defer func() {
		if err := sub.Unsubscribe(); err != nil {
			s.Logger.Warn("unsubscribe relay live subscription", "error", err)
		}
	}()

	s.Logger.Info("relay live mode started", "subject", ledgerSubject)
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-msgCh:
			if !ok {
				return nil
			}
			var env outbox.Envelope
			if err := json.Unmarshal(msg.Data, &env); err != nil {
				s.Metrics.QueueConsumeError.Inc()
				s.Logger.Error("decode live message", "error", err)
				if err := msg.Nak(); err != nil {
					s.Logger.Warn("nack malformed live message", "error", err)
				}
				continue
			}
			if env.LedgerSeq <= currentCursor {
				if err := msg.Ack(); err != nil {
					s.Logger.Warn("ack skipped live message", "ledger", env.LedgerSeq, "error", err)
				}
				continue
			}
			nextCursor, err := s.processRawRange(ctx, currentCursor+1, env.LedgerSeq, false)
			if err != nil {
				s.Metrics.QueueConsumeError.Inc()
				s.Logger.Error("process contiguous live range", "from_ledger", currentCursor+1, "to_ledger", env.LedgerSeq, "error", err)
				if err := msg.Nak(); err != nil {
					s.Logger.Warn("nack live message after process failure", "ledger", env.LedgerSeq, "error", err)
				}
				continue
			}
			if err := msg.Ack(); err != nil {
				s.Metrics.QueueConsumeError.Inc()
				s.Logger.Error("ack live message", "ledger", env.LedgerSeq, "error", err)
				continue
			}
			currentCursor = nextCursor
			// No coverage refresh here: it runs O(rows) COUNT(*) scans over
			// raw_ledgers and would fire once per consumed envelope — see the note
			// in runReplay's loop. The watchCoverage ticker is the sole refresher.
		}
	}
}

func (s *Service) processRawRange(ctx context.Context, fromLedger, toLedger int64, waitForBronze bool) (int64, error) {
	current := fromLedger
	for current <= toLedger {
		bundles, err := s.readContiguousBatch(ctx, current, toLedger, waitForBronze)
		if err != nil {
			return current - 1, err
		}
		for _, bundle := range bundles {
			if err := s.bundleHandler()(ctx, bundle); err != nil {
				return current - 1, err
			}
			current = bundle.LedgerSeq + 1
		}
	}
	return current - 1, nil
}

// seedConfigState hydrates each config-stateful adapter's priorState from the
// persisted config before the first live fold. Empty config tables (a fresh system
// past its deploy floor) leave priorState nil and log a bootstrap hint: a
// deploy-floor replay re-captures the config Set entries, and future config-key
// changes are persisted as they occur. Reload never touches the analytics generated
// columns — it reads only the opaque payload — so determinism is unaffected.
func (s *Service) seedConfigState(ctx context.Context, cursor int64) error {
	if s.Registry == nil || (s.Store == nil && s.loadConfigFn == nil) {
		return nil
	}
	load := s.loadConfigFn
	if load == nil {
		load = s.Store.LoadConfig
	}
	records, err := load(ctx)
	if err != nil {
		return err
	}
	for _, reg := range s.Registry.All() {
		if reg.Projector == nil {
			continue
		}
		var seed *bindings.LedgerState
		mine := make([]bindings.ConfigRecord, 0)
		if cs, ok := reg.Projector.ConfigStateful(); ok {
			kinds := map[string]struct{}{}
			for _, schema := range cs.ConfigSchema() {
				kinds[schema.Kind] = struct{}{}
			}
			for _, rec := range records {
				if _, ok := kinds[rec.Kind]; ok {
					mine = append(mine, rec)
				}
			}
			if len(mine) == 0 {
				if cursor > 0 {
					s.Logger.Warn("no persisted config to seed on cold start; a deploy-floor "+
						"replay will re-capture it and prices/HF may be null until the next config Set",
						"adapter", reg.AdapterID, "cursor", cursor)
				}
			} else {
				hydrated, err := cs.HydrateConfig(mine)
				if err != nil {
					return fmt.Errorf("hydrate config %s: %w", reg.AdapterID, err)
				}
				seed = hydrated
			}
		}
		// The verified builds come back with the state: a write after the
		// restart to a contract with no persisted build refuses as a missing
		// build, exactly as it would have before the restart.
		// The reserve assets the restored state names are registered (and
		// bound to the asset role) before their stored builds are checked,
		// exactly as the fold registers them before each ledger: a stored
		// asset build is otherwise checked against no role.
		registerStateAssets(reg, seed)
		var builds versions.Builds
		if reg.Versions != nil && cursor > 0 {
			// The builds in force at the resume point, trusted only when an
			// enforcing relay folded through it; otherwise read again (see
			// build_verify.go).
			stored, err := s.storedBuildsAsOf(ctx, reg.Versions.Protocol(), records, cursor)
			if err != nil {
				return fmt.Errorf("hydrate verified builds %s: %w", reg.AdapterID, err)
			}
			marker, found, err := s.buildsVerifiedThrough(ctx)
			if err != nil {
				return fmt.Errorf("read builds marker: %w", err)
			}
			b, recs, report, err := s.verifyBuildsAt(ctx, reg, seed, stored, cursor, found && marker >= cursor, marker)
			if err != nil {
				return err
			}
			builds = b
			reg.startBuildRecords = recs
			s.logBuildReport(report)
			// A3: rows past the last verified ledger were written without
			// enforcement, whatever this start then finds about the builds.
			lastVerified := report.Marker
			if !found || marker < lastVerified {
				lastVerified = marker
			}
			s.reportUnverifiedRows(reg, mine, lastVerified, cursor, found && lastVerified >= cursor)
		}
		if seed == nil && len(builds) == 0 && !s.hasStoredExclusions(reg, records) {
			continue
		}
		if seed == nil {
			seed = &bindings.LedgerState{}
		}
		seed.Builds = builds
		if reg.Versions != nil {
			// Exclusions in force at the resume point come back with the
			// builds.
			excluded, err := s.storedExclusionsAsOf(ctx, reg.Versions.Protocol(), records, cursor)
			if err != nil {
				return fmt.Errorf("hydrate excluded contracts %s: %w", reg.AdapterID, err)
			}
			seed.Excluded = excluded
			s.announceExclusions(reg, excluded)
			if held, err := s.holdConfiguredExcluded(ctx, reg, excluded, cursor); err != nil {
				return err
			} else if held {
				continue
			}
			if held, err := s.holdRollbackRows(ctx, reg, cursor); err != nil {
				return err
			} else if held {
				continue
			}
		}
		// After a restart the builds come from gold, not from instance writes:
		// they pass the same gate. A refusal holds the protocol at the ledger
		// after the cursor it resumed from.
		if reg.Versions != nil {
			// A restored build the list now refuses is decided like a fold's
			// refusal: one pool's alone excludes that pool, else it holds.
			excludedSeed, exclRecs, err := s.excludeRefusedAtRestore(ctx, reg, seed, cursor)
			seed = excludedSeed
			reg.startBuildRecords = append(reg.startBuildRecords, exclRecs...)
			if err != nil {
				refused, ok := asRefusal(err)
				if !ok {
					return fmt.Errorf("check hydrated versions %s: %w", reg.AdapterID, err)
				}
				holdAt, err := s.restoreHoldLedger(ctx, reg, cursor)
				if err != nil {
					return err
				}
				if err := s.holdRegistration(ctx, reg, refused, holdAt, time.Time{}, time.Time{}); err != nil {
					return err
				}
				continue
			}
		}
		versions.ApplyBuilds(seed)
		reg.priorState = seed
		s.Logger.Info("seeded adapter config from gold on cold start", "adapter", reg.AdapterID, "records", len(mine), "verified_builds", len(seed.Builds))
	}
	return nil
}

// seedPriorPositions hydrates each adapter's prior-keys cache
// (priorKeysByPair) from gold's active blend_positions_current keys before
// the first fold, and arms the gold fallback for pairs the seed misses. The
// tombstone diff bases against that cache, which is empty on a fresh process
// — so a wallet that fully exits on the first dirty ledger after a cold start
// or crash/handover resume produced no tombstone, leaving its position
// ghosted active in gold forever (#63). Keys only (address, pool, asset,
// position_type): the diff never reads amounts. Since #66 Tier 2 the seed
// fills the cache directly instead of appending synthetic rows into
// priorState.Users — the accumulator no longer carries ~23k placeholder
// entries forward every ledger, and the diff no longer walks it.
//
// Runs only at seedConfigState's two call sites — the live cold start and the
// replay crash/handover resume, the boundary where gold IS the prior. An
// explicitly pinned start-ledger / from-floor replay must keep re-deriving
// closes from bronze itself, not inherit them from gold; there the cache
// starts empty and the fallback stays disarmed (activePositionsFetcher).
//
// PRUNE(#100): cold-start seeding from gold is a bridge for resume paths
// that predate reliable from-floor replay; remove together with
// goldTombstoneFallback when that bridge is retired.
func (s *Service) seedPriorPositions(ctx context.Context, cursor int64) error {
	if s.Store == nil || s.Registry == nil {
		return nil
	}
	s.goldTombstoneFallback = true
	for _, reg := range s.Registry.All() {
		keys, err := s.Store.LoadActivePositions(ctx, reg.ProtocolID)
		if err != nil {
			return fmt.Errorf("load active positions %s: %w", reg.ProtocolID, err)
		}
		if len(keys) == 0 {
			continue
		}
		if reg.priorKeysByPair == nil {
			reg.priorKeysByPair = map[[2]string]pairKeySet{}
		}
		for _, p := range keys {
			pair := [2]string{p.Address, p.ContractID}
			set := reg.priorKeysByPair[pair]
			if set == nil {
				set = pairKeySet{}
				reg.priorKeysByPair[pair] = set
			}
			set[[4]string{p.Address, p.ContractID, p.AssetID, string(p.PositionType)}] = struct{}{}
		}
		s.Logger.Info("seeded prior position keys from gold", "adapter", reg.AdapterID, "keys", len(keys), "pairs", len(reg.priorKeysByPair), "cursor", cursor)
	}
	return nil
}

// activePositionsFetcher wires the tombstone diff's gold fallback
// (emission.go's GoldActivePositionsFetcher) to blend_positions_current. nil
// — the fallback disarmed — unless this run hydrated its prior from gold
// (seedPriorPositions): a from-floor or pinned-start replay must never read
// closes out of gold, whose rows may sit far AHEAD of the fold cursor.
func (s *Service) activePositionsFetcher() GoldActivePositionsFetcher {
	if !s.goldTombstoneFallback || s.Store == nil {
		return nil
	}
	return s.Store.LoadActivePositionsForPairs
}

// seedDiscoveredContracts re-registers the already-ratified (live=true)
// discovered contracts as adapter-owned on startup, and — under auto-ratify —
// re-seeds the pending work-list so the admission floor keeps being re-evaluated
// across restarts. The gold discovered_contracts registry survives restarts but
// the adapter's in-memory owned set does not, so without this a restart would
// silently drop every runtime-discovered pool out of the projector's
// OwnsContract filter and its contract_data would stop folding. Pending pools
// are re-owned too (their config must fold for the floor to ever hold — e.g.
// after an operator curates their oracle) but are NOT added to the routed set:
// owned-but-pending is folded, never served.
func (s *Service) seedDiscoveredContracts(ctx context.Context) error {
	if s.Store == nil || s.Registry == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.RegisterOwned == nil {
			continue
		}
		ids, err := s.Store.LoadLiveDiscoveredContracts(ctx, reg.ProtocolID)
		if err != nil {
			return fmt.Errorf("load discovered contracts %s: %w", reg.ProtocolID, err)
		}
		if len(ids) > 0 {
			// Auto-ratified contracts are live but were never reviewed: they
			// stay excludable, exactly as before their ratification. Contracts
			// the config also names are reviewed and are not marked.
			auto, err := s.Store.LoadAutoRatifiedDiscoveredContracts(ctx, reg.ProtocolID)
			if err != nil {
				return fmt.Errorf("load auto-ratified discovered contracts %s: %w", reg.ProtocolID, err)
			}
			freshAuto := unboundContracts(reg, auto)
			if err := bindDiscovered(reg, ids); err != nil {
				return fmt.Errorf("seed discovered contracts %s: %w", reg.ProtocolID, err)
			}
			reg.markUnratified(freshAuto...)
			reg.AddPools(ids)
			reg.RegisterOwned(ids...)
			s.Logger.Info("seeded ratified discovered contracts as adapter-owned",
				"protocol", reg.ProtocolID, "contracts", len(ids))
		}
		// Pending (discovered, not yet ratified) contracts are re-owned too,
		// under auto-ratify or not: ownership was granted at discovery so their
		// state keeps folding, and a restart that dropped them would leave a
		// hole in the history a human ratification could no longer fill without
		// a replay. Only the auto-ratify work-list is conditional.
		pending, err := s.Store.LoadPendingDiscoveredContracts(ctx, reg.ProtocolID)
		if err != nil {
			return fmt.Errorf("load pending discovered contracts %s: %w", reg.ProtocolID, err)
		}
		if len(pending) > 0 {
			freshPending := unboundContracts(reg, pending)
			if err := bindDiscovered(reg, pending); err != nil {
				return fmt.Errorf("seed pending discoveries %s: %w", reg.ProtocolID, err)
			}
			reg.RegisterOwned(pending...)
			reg.markUnratified(freshPending...)
			if reg.DiscoveryAutoRatify {
				if reg.PendingRatification == nil {
					reg.PendingRatification = map[string]struct{}{}
				}
				for _, id := range pending {
					reg.PendingRatification[id] = struct{}{}
				}
			}
			s.Logger.Info("re-seeded pending discoveries as adapter-owned",
				"protocol", reg.ProtocolID, "contracts", len(pending),
				"auto_ratify", reg.DiscoveryAutoRatify)
		}
	}
	return nil
}

// discoverContracts is the per-ledger discovery hook (issue #8): scan this
// ledger's bronze raw_meta for factory deploy events and record every deployed
// contract in gold discovered_contracts (live=false, first_seen_ledger = the
// deploy ledger). It runs BEFORE the projector fold of the same ledger so a pool
// whose deploy and bootstrap Sets land in one ledger is already owned when its
// contract_data is decoded.
//
// Discovery NEVER flips a contract live. Under auto-ratify the contract is
// registered adapter-owned (so its config folds) and queued on the pending
// work-list; ratifyEligibleDiscoveries flips it live only once its admission floor
// holds. Without auto-ratify the discovery is recorded for a human to ratify;
// the contract resolver only serves live=true rows to routing, and a late
// ratification needs a replay from first_seen_ledger to recapture the pool's
// bootstrap Sets.
func (s *Service) discoverContracts(ctx context.Context, bundle *db.RawLedgerBundle) error {
	found, err := s.scanDiscoveries(bundle)
	if err != nil {
		return err
	}
	return s.applyDiscoveries(ctx, bundle.LedgerSeq, found)
}

func (s *Service) persistDiscoveredContracts(ctx context.Context, bundle *db.RawLedgerBundle, discoveries map[string][]DiscoveredContract) error {
	if bundle == nil {
		return nil
	}
	return s.applyDiscoveries(ctx, bundle.LedgerSeq, discoveries)
}

// scanDiscoveries runs each registration's factory-event scan over the raw
// close-meta. It is the STATELESS half of discovery — pure per-ledger decode,
// safe to run concurrently ahead of the fold cursor (decode-ahead replay does).
// Recording and ownership registration stay in applyDiscoveries, on the fold
// thread, because they mutate the adapter's owned set and gold.
func (s *Service) scanDiscoveries(bundle *db.RawLedgerBundle) (map[string][]DiscoveredContract, error) {
	if s.Registry == nil || len(bundle.RawMeta) == 0 {
		return nil, nil
	}
	var meta xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(bundle.RawMeta, &meta); err != nil {
		return nil, fmt.Errorf("decode discovery close-meta ledger %d: %w", bundle.LedgerSeq, err)
	}
	return s.scanDiscoveriesFromMeta(bundle.LedgerSeq, meta)
}

func (s *Service) scanDiscoveriesFromMeta(ledgerSeq int64, meta xdr.LedgerCloseMeta) (map[string][]DiscoveredContract, error) {
	if s.Registry == nil {
		return nil, nil
	}
	var out map[string][]DiscoveredContract
	for _, reg := range s.Registry.All() {
		if reg.DiscoverContracts == nil {
			continue
		}
		found, err := reg.DiscoverContracts(meta)
		if err != nil {
			return nil, fmt.Errorf("discover contracts %s ledger %d: %w", reg.AdapterID, ledgerSeq, err)
		}
		if len(found) == 0 {
			continue
		}
		if out == nil {
			out = map[string][]DiscoveredContract{}
		}
		out[reg.AdapterID] = found
	}
	return out, nil
}

// applyDiscoveries records scanned discoveries in gold and, under auto-ratify,
// registers them as adapter-owned — the STATEFUL half of discoverContracts. It
// must run on the fold thread, in ledger order, before the ledger's fold.
func (s *Service) applyDiscoveries(ctx context.Context, ledgerSeq int64, foundByAdapter map[string][]DiscoveredContract) error {
	if s.Registry == nil || len(foundByAdapter) == 0 {
		return nil
	}
	for _, reg := range s.Registry.All() {
		found := foundByAdapter[reg.AdapterID]
		if len(found) == 0 || reg.hold != nil {
			continue
		}
		ids := make([]string, 0, len(found))
		writes := make([]orion.DiscoveredContractWrite, 0, len(found))
		for _, d := range found {
			ids = append(ids, d.ContractID)
			writes = append(writes, orion.DiscoveredContractWrite{
				ContractID:      d.ContractID,
				Kind:            d.Kind,
				FirstSeenLedger: d.LedgerSeq,
				Metadata: map[string]string{
					"factory_id": d.FactoryID,
					"deploy_tx":  d.TxHash,
				},
			})
		}
		// Recorded in gold only once this ledger's fold of the protocol passes
		// the version gate (recordPendingDiscoveries): a contract deployed
		// with an unapproved build is refused, and its discovery row must not
		// reach gold ahead of the refusal.
		reg.pendingDiscoveries = append(reg.pendingDiscoveries, writes...)
		// Ownership is granted at DISCOVERY, not at ratification, and whether or
		// not this run auto-ratifies. A pool's bootstrap Sets land in its deploy
		// ledger; if the projector's ownership filter drops them, nothing about
		// the pool ever folds, its admission floor can never be evaluated, and a
		// later ratification would need a replay from first_seen_ledger to
		// recover the history. Owned is not served: routing still only sees
		// ratified (live=true) contracts.
		// Unratified until ratified: a refusal of its build excludes the
		// pool, never the protocol. A discovered contract config already
		// names is not. A discovered pool address the gate already binds to
		// another checked role is excluded instead of failing the fold.
		ids, err := s.excludeDiscoveryRoleConflicts(ctx, reg, found, ids, ledgerSeq)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			continue
		}
		fresh := unboundContracts(reg, ids)
		if err := bindDiscovered(reg, ids); err != nil {
			return fmt.Errorf("discovered contracts %s ledger %d: %w", reg.AdapterID, ledgerSeq, err)
		}
		reg.markUnratified(fresh...)
		if reg.RegisterOwned != nil {
			reg.RegisterOwned(ids...)
		}
		if reg.DiscoveryAutoRatify {
			if reg.PendingRatification == nil {
				reg.PendingRatification = map[string]struct{}{}
			}
			for _, id := range ids {
				reg.PendingRatification[id] = struct{}{}
			}
			s.Logger.Info("discovered contracts pending ratification (admission floor)",
				"protocol", reg.ProtocolID, "ledger", ledgerSeq, "contracts", ids)
		} else {
			s.Logger.Info("discovered contracts recorded; awaiting ratification",
				"protocol", reg.ProtocolID, "ledger", ledgerSeq, "contracts", ids)
		}
	}
	return nil
}

// recordPendingDiscoveries writes the protocol's discoveries of this ledger
// to gold, after its fold passed the version gate.
func (s *Service) recordPendingDiscoveries(ctx context.Context, reg *AdapterRegistration, ledgerSeq int64) error {
	writes := reg.pendingDiscoveries
	reg.pendingDiscoveries = nil
	if len(writes) == 0 || s.ActivityManifestMode {
		return nil
	}
	upsert := s.upsertDiscoveredFn
	if upsert == nil {
		if s.Store == nil {
			return nil
		}
		upsert = s.Store.UpsertDiscoveredContracts
	}
	if err := upsert(ctx, reg.ProtocolID, writes); err != nil {
		return fmt.Errorf("record discovered contracts %s ledger %d: %w", reg.AdapterID, ledgerSeq, err)
	}
	return nil
}

// ratifyEligibleDiscoveries is the post-fold half of auto-ratification: with
// this ledger folded into priorState, every pending discovery whose pricing
// floor now holds (its folded config names an oracle AND that oracle is
// adapter-owned, so valuations cannot fold null) is flipped live and added to
// the routed set. It runs AFTER the fold so a same-ledger deploy+bootstrap whose
// oracle is already curated ratifies in its deploy ledger, and it re-runs every
// ledger so a discovery flips live the moment its missing piece arrives (a late
// config Set, or an operator-curated oracle after a restart).
//
// live=true therefore IMPLIES the admission floor held at ratification time.
// Contracts the store refuses to flip (operator-demoted rows keeping their
// audit stamp) are dropped from the work-list: only a human puts those back.
func (s *Service) ratifyEligibleDiscoveries(ctx context.Context, ledgerSeq int64) error {
	if s.Store == nil || s.Registry == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.hold != nil || !reg.DiscoveryAutoRatify || reg.AdmissionFloorSatisfied == nil || len(reg.PendingRatification) == 0 {
			continue
		}
		eligible := make([]string, 0)
		for id := range reg.PendingRatification {
			if reg.AdmissionFloorSatisfied(reg.priorState, id) {
				eligible = append(eligible, id)
			}
		}
		if len(eligible) == 0 {
			continue
		}
		sort.Strings(eligible)
		if s.ActivityManifestMode {
			reg.AddPools(eligible)
			for _, id := range eligible {
				delete(reg.PendingRatification, id)
			}
			continue
		}
		flipped, err := s.Store.RatifyDiscoveredContracts(ctx, reg.ProtocolID, eligible)
		if err != nil {
			return fmt.Errorf("ratify discovered contracts %s ledger %d: %w", reg.ProtocolID, ledgerSeq, err)
		}
		if len(flipped) > 0 {
			// Auto-ratification makes a pool live, not reviewed: it stays in
			// unratified, so its own refusals still exclude it rather than
			// hold the protocol (anyone can deploy a pool that passes the
			// admission floor).
			reg.AddPools(flipped)
		}
		for _, id := range eligible {
			delete(reg.PendingRatification, id)
		}
		s.Logger.Info("auto-ratified discovered contracts (admission floor satisfied)",
			"protocol", reg.ProtocolID, "ledger", ledgerSeq, "ratified", flipped,
			"operator_demoted_skipped", len(eligible)-len(flipped))
	}
	return nil
}

func (s *Service) markAdapterFailure(ctx context.Context, adapterID string, contractsTracked int, ledgerSeq int64, err error) {
	if s.ActivityManifestMode || s.Store == nil {
		return
	}
	_ = s.Store.MarkAdapterFailure(ctx, adapterID, "v1", contractsTracked, ledgerSeq, err)
}

func (s *Service) processBundle(ctx context.Context, bundle *db.RawLedgerBundle) error {
	pre, err := s.decodeAhead(bundle)
	if err != nil {
		return err
	}
	return s.processBundlePre(ctx, bundle, pre)
}

// predecodedLedger carries the stateless per-ledger decode results a
// decode-ahead worker computed for one bundle: the extracted contract-data
// changes (pre-ownership-filter — the filter must run at fold time), the
// ledger close time from the same meta, and each registration's factory-event
// discovery scan. nil means "decode here" (the serial path).
type predecodedLedger struct {
	changes    []bindings.ContractDataChange
	closeTime  time.Time
	discovered map[string][]DiscoveredContract
}

// processBundlePre is processBundle with the stateless decode optionally done
// ahead of time. Everything ORDERED — discovery recording/ownership, the
// ownership-filtered fold, transform, persistence — happens here, on the
// single fold thread, whether or not the decode was precomputed.
func (s *Service) processBundlePre(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
	// Discovery runs before the fold so a same-ledger deploy+bootstrap is owned
	// before its contract_data decode.
	if pre != nil {
		if err := s.applyDiscoveries(ctx, bundle.LedgerSeq, pre.discovered); err != nil {
			return err
		}
	} else if err := s.discoverContracts(ctx, bundle); err != nil {
		return err
	}
	// Checkpoint sprint (gold_writes=false): stage isolation — measure and
	// persist the ordered fold alone. Routing and Transform are skipped and no
	// entity write is buffered (no activities/snapshots/quarantine/config
	// records), but discovery, the per-adapter fold, checkpoint capture, the
	// cursor advance, the flush policy, and the snapshot pin all still run — so
	// the persist batches carry exactly the checkpoint lattice + cursor a
	// phase-2 chunked replay seeds from. An empty RoutedLedger keeps the
	// transform/quarantine loops below as natural no-ops.
	goldWrites := s.Config.Replay.GoldWritesEnabled()
	routed := &RoutedLedger{}
	if goldWrites {
		routed = s.Router.RouteRawContractEvents(bundle)
	}
	writes := make([]orion.AdapterLedgerWrite, 0, len(routed.ByAdapter))

	// State is now built in-process from bronze raw_meta — no DB round-trip, no
	// checkpoint gate. Fold THIS ledger into every registered adapter's typed
	// state, threading the accumulator prior->next. The fold runs for every adapter
	// on every ledger (independent of whether the adapter has routed events this
	// ledger) so the eviction/TTL liveness fold and cross-ledger state stay correct;
	// Transform below then reads the freshly-advanced state.
	var configRecords []bindings.ConfigRecord
	// dirtyEmissions collects each adapter's per-ledger dirty-set projection
	// (positions + summaries) and temporary-state lifecycle rows (auctions +
	// queued reserves), computed in the fold loop below — PER LEDGER, not per
	// event ledger: a TTL lapse, an explicit on-chain close, or an auction
	// fill is a ledger-entry change that arrives with no contract event, so
	// hanging the emission off routed events would silently drop exactly the
	// dirty sets this fix exists for (the adapter's LastDirtyPositions /
	// LastTemporaryStateChanges are overwritten by the next fold). Entries are
	// merged into the adapter's routed-event write when one exists this
	// ledger, else appended as a state-only write, so the emission always
	// commits in the same persist batch as its fold's cursor advance — a
	// crash can never skip past an emitted-but-unwritten transition set.
	type dirtyEmission struct {
		positions      []bindings.Position
		summaries      []bindings.PositionSummary
		auctions       []bindings.AuctionLifecycle
		queuedReserves []bindings.QueuedReserveLifecycle
		// backstopPositions is the affected-backstop projection (V1-09 D-10):
		// revalued backstop rows for exactly the pairs the fold invalidated
		// this ledger, merged like positions but produced even when the
		// lending dirty set is empty (a Comet/price tick touches no lending
		// pair).
		backstopPositions []bindings.Position
	}
	dirtyEmissions := map[string]dirtyEmission{}
	// ammEmissions collects each AMM adapter's write-driven per-ledger gold
	// rows (see shapeAMMEmission) — computed in the fold loop, PER LEDGER,
	// for the same reason dirtyEmissions is: an entry write with no contract
	// event still owes its gold rows, and the dirty signals are derived from
	// this ledger's change set, which the next fold overwrites. Merged into
	// the adapter's routed-event write when one exists, else appended as a
	// state-only write.
	ammEmissions := map[string]*ammEmission{}
	// vaultEmissions collects each vault adapter's write-driven, change-only
	// per-ledger rows (see shapeVaultEmission) — same contract as
	// ammEmissions: derived from this ledger's change set, merged into the
	// adapter's routed-event write when one exists (fxdao's anomalous
	// quarantine path), else appended as a state-only write.
	vaultEmissions := map[string][]bindings.Vault{}
	// entryWrites is this ledger's entry-write enrollment set (Refs #81): every
	// dirty (address, pool) pair adjudicated against the folded state,
	// INDEPENDENT of emission mode and of whether the entry projects any legs.
	// An entry whose maps are empty at every close yields zero Users legs and
	// zero projected positions, so without this its holder appears in NO gold
	// table — the exact class the census found 19 of. Collected in the fold
	// loop (the provider's dirty set is overwritten by the next fold) and
	// committed with this ledger's cursor advance.
	var entryWrites []orion.PositionEntryWrite
	for _, reg := range s.Registry.All() {
		if reg.Projector == nil || len(bundle.RawMeta) == 0 {
			// Nothing to gate: discoveries record as they are.
			if err := s.recordPendingDiscoveries(ctx, reg, bundle.LedgerSeq); err != nil {
				return err
			}
			continue
		}
		// A protocol held by a contract-version refusal folds nothing more
		// in this process (see version_hold.go).
		if reg.hold != nil {
			reg.pendingDiscoveries = nil
			continue
		}
		// The pre-fold accumulator. Since #66 Tier 2 the tombstone diff bases
		// against reg.priorKeysByPair, not this state's Users slice; the
		// capture survives only for the tombstone gate's reserve-index
		// fallback resolution (O(pools) — see writtenEntryHoldsKey).
		previousState := reg.priorState
		// Register this ledger's already-known reserve assets (lidapters#8) before
		// folding it, off the PRIOR state — the same before-the-fold timing
		// discoverContracts uses for pools, so a reserve asset's own deploy (which
		// lands many ledgers after its pool's ResList names it) is never missed.
		// Idempotent; a no-op once an asset is already registered.
		if reg.RegisterOwnedAssets != nil && reg.priorState != nil {
			for _, pool := range reg.priorState.Pools {
				for _, reserve := range pool.Reserves {
					if reserve.AssetID != "" {
						reg.RegisterOwnedAssets(reserve.AssetID)
					}
				}
			}
		}
		var next *bindings.LedgerState
		var records []bindings.ConfigRecord
		var projErr error
		// The change set is held either way (not just consumed inside the
		// projector): the dirty-emission tombstone gate below reads the raw
		// written Positions entries out of it.
		var changes []bindings.ContractDataChange
		closeTime := bundle.CloseTime
		if pre != nil {
			changes, closeTime = pre.changes, pre.closeTime
		} else {
			changes, closeTime, projErr = reg.Projector.Extract(bundle.RawMeta)
		}
		if projErr == nil {
			// Before the ownership filter runs: a pool discovered this ledger
			// names its LP share token in its own instance write, and the
			// token's first Balance write can land in the same ledger.
			learnAMMShareTokens(reg, changes, s.Logger, bundle.LedgerSeq)
			var seededRecords []bindings.ConfigRecord
			seededRecords, projErr = s.seedUnverifiedBuilds(ctx, reg, changes, bundle.LedgerSeq)
			if projErr != nil {
				return projErr
			}
			next, records, projErr = s.projectWithExclusions(ctx, reg, changes, bundle.LedgerSeq, func() (*bindings.LedgerState, []bindings.ConfigRecord, error) {
				return reg.Projector.ProjectExtractedWithConfig(reg.priorState, changes, closeTime, bundle.LedgerSeq)
			})
			records = append(seededRecords, records...)
			if projErr == nil && len(reg.startBuildRecords) > 0 {
				// Builds verified at the resume point persist with the first
				// ledger folded after it.
				records = append(reg.startBuildRecords, records...)
				reg.startBuildRecords = nil
			}
		}
		if projErr != nil {
			if refused, ok := asRefusal(projErr); ok {
				// Hold this protocol at this ledger; the others continue.
				// Its discoveries of this ledger are dropped with it.
				if err := s.holdRegistration(ctx, reg, refused, bundle.LedgerSeq, s.lastFoldedClose, bundle.CloseTime); err != nil {
					return err
				}
				reg.pendingDiscoveries = nil
				if s.catchUpFor != "" {
					return errCatchUpHeld
				}
				continue
			}
			s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
			s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), bundle.LedgerSeq, fmt.Errorf("project state: %w", projErr))
			return fmt.Errorf("project state %s ledger %d: %w", reg.AdapterID, bundle.LedgerSeq, projErr)
		}
		reg.priorState = next
		if err := s.recordPendingDiscoveries(ctx, reg, bundle.LedgerSeq); err != nil {
			return err
		}
		// Skipped-leg diagnostics are per-ledger fold output: consume them
		// immediately, before the next fold overwrites them. Each record is a
		// structured WARN plus one increment of the (adapter, reason) counter
		// — the legs the fold refused to guess are observable, never silent.
		emitDecodeDiagnostics(s.Logger, s.Metrics, reg.Adapter, reg.AdapterID)
		if goldWrites {
			configRecords = append(configRecords, records...)
			if provider, ok := reg.Adapter.(bindings.DirtyPositionsProvider); ok {
				entryWrites = append(entryWrites, positionEntryWrites(provider.LastDirtyPositions(), next, reg.ProtocolID, bundle.LedgerSeq)...)
			}
			// Temporary-state lifecycle rows ride the same cadence rule as the
			// dirty positions: the transition set is per-ledger fold output
			// (an auction fill or a queue resolution arrives as an entry
			// change, often with no routed event), so it is projected here,
			// against the freshly folded state, and merged into a write below.
			// Independent of emission mode: it is transition persistence, not
			// position valuation.
			if auctions, queued, ok := emitTemporaryStateChanges(reg.Adapter, next, bundle.LedgerSeq, bundle.CloseTime); ok && (len(auctions) > 0 || len(queued) > 0) {
				de := dirtyEmissions[reg.AdapterID]
				de.auctions = auctions
				de.queuedReserves = queued
				dirtyEmissions[reg.AdapterID] = de
			}
			if s.Config.EmissionModeDirty() && adapterSupportsDirtyEmission(reg.Adapter) {
				if reg.priorKeysByPair == nil {
					reg.priorKeysByPair = map[[2]string]pairKeySet{}
				}
				positions, summaries, suppressed, _, derr := emitDirtyPositions(ctx, reg.Adapter, next, previousState, reg.priorKeysByPair, changes, bundle.LedgerSeq, bundle.CloseTime, reg.ProtocolID, s.activePositionsFetcher())
				if derr != nil {
					s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
					s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), bundle.LedgerSeq, derr)
					return fmt.Errorf("project dirty positions %s ledger %d: %w", reg.AdapterID, bundle.LedgerSeq, derr)
				}
				// A suppressed tombstone is a state-builder resolution gap
				// (the written entry still holds the key), never an on-chain
				// close — surface it as an alert instead of a fabricated row.
				for _, sup := range suppressed {
					s.Logger.Warn("tombstone suppressed: dropped key still present in written Positions entry",
						"adapter", reg.AdapterID, "ledger", bundle.LedgerSeq,
						"address", sup.Address, "pool", sup.PoolContractID,
						"asset", sup.AssetID, "position_type", string(sup.PositionType),
						"reason", sup.Reason)
				}
				if len(positions) > 0 || len(summaries) > 0 {
					de := dirtyEmissions[reg.AdapterID]
					de.positions = positions
					de.summaries = summaries
					dirtyEmissions[reg.AdapterID] = de
				}
				// Affected-backstop emission (V1-09 D-10): re-emit exactly the
				// backstop pairs this ledger invalidated — a holder's own
				// balance write, its pool's PoolBalance, a linked Comet
				// reserve/supply write, or a BLND/USDC price tick. Dirty mode
				// strips state.Backstops before Transform, so without this the
				// revalued rows never reach gold. Runs under the same
				// dirty-mode gate as the lending projection: full mode already
				// emits every backstop row from whole state.
				if adapterSupportsDirtyBackstopEmission(reg.Adapter) {
					backstopPositions, _, berr := emitDirtyBackstops(reg.Adapter, next, bundle.LedgerSeq, bundle.CloseTime, reg.ProtocolID)
					if berr != nil {
						s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
						s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), bundle.LedgerSeq, berr)
						return fmt.Errorf("project dirty backstops %s ledger %d: %w", reg.AdapterID, bundle.LedgerSeq, berr)
					}
					if len(backstopPositions) > 0 {
						de := dirtyEmissions[reg.AdapterID]
						de.backstopPositions = backstopPositions
						dirtyEmissions[reg.AdapterID] = de
					}
				}
			}
			// AMM adapters: write-driven pool/component/reward emission,
			// keyed to this ledger's entry writes and state deltas.
			if next != nil && len(next.AMMPools) > 0 {
				emission, aerr := shapeAMMEmission(reg, previousState, next, changes, func() (*bindings.TransformOutput, error) {
					return reg.Adapter.Transform(bindings.TransformInput{
						LedgerSeq: bundle.LedgerSeq,
						CloseTime: bundle.CloseTime,
						State:     next,
					})
				}, bundle.LedgerSeq, bundle.CloseTime)
				if aerr != nil {
					s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
					s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), bundle.LedgerSeq, aerr)
					return fmt.Errorf("project amm emission %s ledger %d: %w", reg.AdapterID, bundle.LedgerSeq, aerr)
				}
				if !emission.empty() {
					ammEmissions[reg.AdapterID] = emission
				}
			}
			// Vault adapters: write-driven, change-only vault snapshot rows,
			// keyed to this ledger's Vault entry writes.
			if next != nil && len(next.Vaults) > 0 {
				vaultRows, verr := shapeVaultEmission(reg, next, changes, func() (*bindings.TransformOutput, error) {
					return reg.Adapter.Transform(bindings.TransformInput{
						LedgerSeq: bundle.LedgerSeq,
						CloseTime: bundle.CloseTime,
						State:     next,
					})
				})
				if verr != nil {
					s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
					s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), bundle.LedgerSeq, verr)
					return fmt.Errorf("project vault emission %s ledger %d: %w", reg.AdapterID, bundle.LedgerSeq, verr)
				}
				if len(vaultRows) > 0 {
					vaultEmissions[reg.AdapterID] = vaultRows
				}
			}
		}
	}

	// Auto-ratification runs post-fold: the admission floor is a property of the
	// freshly-folded state (does the pool's config name a curated oracle?), so it
	// can only be evaluated once this ledger's contract_data has been decoded.
	// Routing for a just-ratified pool starts at the next ledger — routing above
	// already ran — which is fine: a brand-new pool's deploy ledger carries its
	// bootstrap Sets, not user events.
	if err := s.ratifyEligibleDiscoveries(ctx, bundle.LedgerSeq); err != nil {
		return err
	}

	for adapterID, events := range routed.ByAdapter {
		reg, ok := s.Registry.Get(adapterID)
		if !ok || reg.hold != nil {
			continue
		}
		stateSnapshot := reg.priorState
		// Dirty-set emission (default; config: emission_mode): Transform gets
		// the state WITHOUT its per-user slices, so its O(all users) valuation
		// pass — the <0.1 l/s bottleneck at 11.5k mainnet users — never runs.
		// The pools loop still emits Contracts/Reserves/ReserveEmissions/pool
		// backstop totals and the event decode still emits Activities/
		// Quarantine; this ledger's touched (address, pool) pairs' Positions
		// and Summaries were already projected in the fold loop above
		// (dirtyEmissions), at O(dirty), and are merged in below. Adapters
		// without the dirty capability, and emission_mode: full (the parity
		// gate's reference leg), keep the whole-state pass unchanged.
		usesDirtyEmission := s.Config.EmissionModeDirty() && adapterSupportsDirtyEmission(reg.Adapter)
		transformState := stateSnapshot
		if usesDirtyEmission {
			transformState = stateWithoutUserScope(stateSnapshot)
		}
		output, err := reg.Adapter.Transform(bindings.TransformInput{
			LedgerSeq: bundle.LedgerSeq,
			CloseTime: bundle.CloseTime,
			Events:    events,
			State:     transformState,
		})
		if err != nil {
			s.Metrics.AdapterFailures.WithLabelValues(adapterID).Inc()
			s.markAdapterFailure(ctx, adapterID, reg.ContractsTracked(), bundle.LedgerSeq, err)
			return fmt.Errorf("adapter transform %s ledger %d: %w", adapterID, bundle.LedgerSeq, err)
		}
		// The transform's whole-state AMM and vault slices never reach gold
		// directly: gold rows are write-driven (shapeAMMEmission /
		// shapeVaultEmission, computed in the fold loop above) — replace,
		// then merge this ledger's shaped set.
		output.AMMPools = nil
		output.AMMComponents = nil
		output.AMMRewards = nil
		output.Vaults = nil
		if emission, ok := ammEmissions[adapterID]; ok {
			output.AMMPools = emission.pools
			output.AMMComponents = emission.components
			output.AMMRewards = emission.rewards
			delete(ammEmissions, adapterID)
		}
		if vaultRows, ok := vaultEmissions[adapterID]; ok {
			output.Vaults = vaultRows
			delete(vaultEmissions, adapterID)
		}
		if reg.ProtocolID == "aquarius" {
			// Vocabulary-approved admin events (config_rewards & co.) carry
			// no user address by design; attribute them to their contract
			// instead of leaving them quarantined.
			recoverAquariusAdminActivities(output, bundle.CloseTime)
		}
		// A routed protocol event marks the ledger active for the AMM
		// window-end snapshot even when no entry write emitted rows.
		if len(events) > 0 && reg.ammBook != nil {
			reg.ammBook.lastActiveLedger = bundle.LedgerSeq
			reg.ammBook.lastActiveClose = bundle.CloseTime.UTC()
		}
		if usesDirtyEmission {
			if de, ok := dirtyEmissions[adapterID]; ok {
				output.Positions = append(output.Positions, de.positions...)
				output.Positions = append(output.Positions, de.backstopPositions...)
				output.Summaries = append(output.Summaries, de.summaries...)
			}
		} else {
			// Full-emission mode: Transform projects positions from whole state
			// but stamps no per-position metadata. Mirror the dirty path so
			// emission_mode:full rows also carry reserve_index (#62). The dirty
			// rows merged above are already annotated by emitDirtyPositions.
			output.Positions = annotateReserveIndex(output.Positions, stateSnapshot)
		}
		// Temporary-state lifecycle rows merge into the routed write in BOTH
		// emission modes — they were projected in the fold loop regardless, and
		// a ledger with routed events must not push them into a duplicate
		// state-only write.
		if de, ok := dirtyEmissions[adapterID]; ok {
			output.AuctionLifecycle = append(output.AuctionLifecycle, de.auctions...)
			output.QueuedReserveLifecycle = append(output.QueuedReserveLifecycle, de.queuedReserves...)
			delete(dirtyEmissions, adapterID)
		}
		for _, q := range output.Quarantine {
			s.Metrics.QuarantineEvents.WithLabelValues(q.AdapterID).Inc()
		}
		statePoolCount := 0
		stateUserCount := 0
		stateBackstopCount := 0
		if stateSnapshot != nil {
			statePoolCount = len(stateSnapshot.Pools)
			stateUserCount = len(stateSnapshot.Users)
			stateBackstopCount = len(stateSnapshot.Backstops)
		}
		writes = append(writes, orion.AdapterLedgerWrite{
			AdapterID:               adapterID,
			Protocol:                reg.ProtocolID,
			ProtocolDisplayName:     reg.ProtocolDisplayName,
			ProtocolIndexingMode:    reg.ProtocolIndexingMode,
			ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
			ProtocolStatus:          reg.ProtocolStatus,
			SupportedPositionTypes:  reg.SupportedPositionTypes,
			ContractsTracked:        reg.ContractsTracked(),
			Version:                 "v1",
			Output:                  output,
			InputEventCount:         len(events),
			StatePoolCount:          statePoolCount,
			StateUserCount:          stateUserCount,
			StateBackstopCount:      stateBackstopCount,
			AMMTables:               reg.AMMGoldTables,
		})
	}

	// Dirty emissions for adapters WITHOUT routed events this ledger — the
	// TTL-lapse/eviction/close-only ledgers whose entry changes carry no
	// contract event. Emitted as a state-only write (positions + summaries +
	// temporary-state lifecycle rows only; reserves/contracts/activities keep
	// their event-ledger cadence) so the transition set commits with this
	// ledger's cursor advance instead of being overwritten by the next fold.
	if len(dirtyEmissions) > 0 {
		adapterIDs := make([]string, 0, len(dirtyEmissions))
		for adapterID := range dirtyEmissions {
			adapterIDs = append(adapterIDs, adapterID)
		}
		sort.Strings(adapterIDs)
		for _, adapterID := range adapterIDs {
			reg, ok := s.Registry.Get(adapterID)
			if !ok {
				continue
			}
			de := dirtyEmissions[adapterID]
			statePoolCount := 0
			stateUserCount := 0
			stateBackstopCount := 0
			if reg.priorState != nil {
				statePoolCount = len(reg.priorState.Pools)
				stateUserCount = len(reg.priorState.Users)
				stateBackstopCount = len(reg.priorState.Backstops)
			}
			writes = append(writes, orion.AdapterLedgerWrite{
				AdapterID:               adapterID,
				Protocol:                reg.ProtocolID,
				ProtocolDisplayName:     reg.ProtocolDisplayName,
				ProtocolIndexingMode:    reg.ProtocolIndexingMode,
				ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
				ProtocolStatus:          reg.ProtocolStatus,
				SupportedPositionTypes:  reg.SupportedPositionTypes,
				ContractsTracked:        reg.ContractsTracked(),
				Version:                 "v1",
				Output: &bindings.TransformOutput{
					LedgerSeq:              bundle.LedgerSeq,
					Positions:              append(de.positions, de.backstopPositions...),
					Summaries:              de.summaries,
					AuctionLifecycle:       de.auctions,
					QueuedReserveLifecycle: de.queuedReserves,
				},
				StatePoolCount:     statePoolCount,
				StateUserCount:     stateUserCount,
				StateBackstopCount: stateBackstopCount,
			})
		}
	}

	// AMM emissions for adapters WITHOUT routed events this ledger — an entry
	// write with no contract event (or one whose events all classified as
	// recognized non-activities) still owes its pool/component/reward rows.
	// Same state-only-write pattern as the dirty emissions above.
	if len(ammEmissions) > 0 {
		adapterIDs := make([]string, 0, len(ammEmissions))
		for adapterID := range ammEmissions {
			adapterIDs = append(adapterIDs, adapterID)
		}
		sort.Strings(adapterIDs)
		for _, adapterID := range adapterIDs {
			reg, ok := s.Registry.Get(adapterID)
			if !ok {
				continue
			}
			emission := ammEmissions[adapterID]
			writes = append(writes, orion.AdapterLedgerWrite{
				AdapterID:               adapterID,
				Protocol:                reg.ProtocolID,
				ProtocolDisplayName:     reg.ProtocolDisplayName,
				ProtocolIndexingMode:    reg.ProtocolIndexingMode,
				ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
				ProtocolStatus:          reg.ProtocolStatus,
				SupportedPositionTypes:  reg.SupportedPositionTypes,
				ContractsTracked:        reg.ContractsTracked(),
				Version:                 "v1",
				Output: &bindings.TransformOutput{
					LedgerSeq:     bundle.LedgerSeq,
					AMMPools:      emission.pools,
					AMMComponents: emission.components,
					AMMRewards:    emission.rewards,
				},
				AMMTables: reg.AMMGoldTables,
			})
		}
	}

	// Vault emissions for adapters WITHOUT routed events this ledger — the
	// normal FXDAO case: the vaults contract emits zero events, so every
	// vault write arrives event-less. Same state-only-write pattern as the
	// AMM emissions above.
	if len(vaultEmissions) > 0 {
		adapterIDs := make([]string, 0, len(vaultEmissions))
		for adapterID := range vaultEmissions {
			adapterIDs = append(adapterIDs, adapterID)
		}
		sort.Strings(adapterIDs)
		for _, adapterID := range adapterIDs {
			reg, ok := s.Registry.Get(adapterID)
			if !ok {
				continue
			}
			writes = append(writes, orion.AdapterLedgerWrite{
				AdapterID:               adapterID,
				Protocol:                reg.ProtocolID,
				ProtocolDisplayName:     reg.ProtocolDisplayName,
				ProtocolIndexingMode:    reg.ProtocolIndexingMode,
				ProtocolHasActivityFeed: reg.ProtocolHasActivityFeed,
				ProtocolStatus:          reg.ProtocolStatus,
				SupportedPositionTypes:  reg.SupportedPositionTypes,
				ContractsTracked:        reg.ContractsTracked(),
				Version:                 "v1",
				Output: &bindings.TransformOutput{
					LedgerSeq: bundle.LedgerSeq,
					Vaults:    vaultEmissions[adapterID],
				},
			})
		}
	}

	if s.ActivityManifestMode {
		if len(routed.Quarantine) > 0 {
			return fmt.Errorf("activity manifest ledger %d produced %d routing quarantine events", bundle.LedgerSeq, len(routed.Quarantine))
		}
		for _, write := range writes {
			if write.Output == nil || write.AMMTables.Activities != "" {
				continue
			}
			if len(write.Output.Quarantine) > 0 {
				return fmt.Errorf("activity manifest ledger %d adapter %s produced %d quarantined events", bundle.LedgerSeq, write.AdapterID, len(write.Output.Quarantine))
			}
			for _, activity := range write.Output.Activities {
				if err := s.ActivityManifestSink(write.Protocol, activity); err != nil {
					return fmt.Errorf("activity manifest ledger %d: %w", bundle.LedgerSeq, err)
				}
			}
		}
		s.Metrics.LatestLedger.Set(float64(bundle.LedgerSeq))
		s.Metrics.ProcessedLedgers.Inc()
		s.Health.Update(func(h *observability.HealthState) {
			h.LatestLedger = bundle.LedgerSeq
			h.LastUpdatedAt = time.Now().UTC()
		})
		return nil
	}

	for _, q := range routed.Quarantine {
		s.Metrics.QuarantineEvents.WithLabelValues(q.AdapterID).Inc()
	}

	// Buffer this ledger's gold writes; an event-empty ledger (no adapter
	// writes, no quarantine, no config records) buffers nothing and only rides
	// the batch's single cursor advance. The flush below commits every
	// persistBatchLedgers folded ledgers — or immediately at the default of 1,
	// which is byte-for-byte today's one-transaction-per-ledger behavior.
	// When every protocol this relay folds is held, nothing folded this
	// ledger: the main cursor (and with it the fold freshness the API serves)
	// stays at the last ledger something folded, so the relay reads as behind
	// instead of current.
	if s.allHeld() {
		s.Metrics.LatestLedger.Set(float64(bundle.LedgerSeq))
		s.Health.Update(func(h *observability.HealthState) {
			h.LatestLedger = bundle.LedgerSeq
			h.LastUpdatedAt = time.Now().UTC()
		})
		return nil
	}
	s.pendingLedgers++
	s.pendingCursor = bundle.LedgerSeq
	if bundle.CloseTime.After(s.pendingCloseTime) {
		s.pendingCloseTime = bundle.CloseTime
	}
	var checkpoints []orion.FoldCheckpoint
	// No checkpoint while a protocol is held: a checkpoint is one atomic set
	// across protocols, and a held protocol's state is not its state at this
	// ledger.
	if s.shouldCheckpoint(bundle.LedgerSeq, s.Config.Replay.EndLedger) && !s.anyHeld() {
		var err error
		checkpoints, err = s.buildFoldCheckpoints(bundle.LedgerSeq)
		if err != nil {
			return err
		}
	}
	// entryWrites participates in the buffer condition in its own right: the
	// empty-map holders' Positions writes land on ledgers with no routed
	// events and no projectable legs, which would otherwise buffer nothing —
	// the precise hole that dropped their enrollment (Refs #81).
	if len(writes) > 0 || len(routed.Quarantine) > 0 || len(configRecords) > 0 || len(checkpoints) > 0 || len(entryWrites) > 0 {
		s.pendingPersist = append(s.pendingPersist, orion.LedgerPersist{
			LedgerSeq:         bundle.LedgerSeq,
			CloseTime:         bundle.CloseTime,
			Writes:            writes,
			RoutingQuarantine: routed.Quarantine,
			ConfigRecords:     configRecords,
			FoldCheckpoints:   checkpoints,
			PositionEntries:   entryWrites,
		})
	}
	// The snapshot pin always flushes the open batch first, so the dump below
	// still lands on a gold-committed cursor position.
	atSnapshotPin := s.Config.Snapshot.Path != "" && s.Config.Snapshot.DumpAtLedger != 0 &&
		bundle.LedgerSeq == s.Config.Snapshot.DumpAtLedger
	if s.pendingLedgers >= s.persistEvery() || atSnapshotPin {
		if err := s.flushPersist(ctx); err != nil {
			return err
		}
	}

	s.Metrics.LatestLedger.Set(float64(bundle.LedgerSeq))
	s.Metrics.ProcessedLedgers.Inc()
	s.Health.Update(func(h *observability.HealthState) {
		h.LatestLedger = bundle.LedgerSeq
		h.LastUpdatedAt = time.Now().UTC()
	})

	// The silver dump fires after this ledger is fully folded AND persisted (the
	// pin flushed the batch above), so the file always corresponds to a
	// gold-committed cursor position.
	if err := s.maybeDumpSilverSnapshot(bundle.LedgerSeq); err != nil {
		return err
	}
	s.lastFoldedClose = bundle.CloseTime
	return nil
}

// persistEvery is the effective gold-commit interval in ledgers. Batching is a
// replay-only economy (one fsync per N ledgers instead of per ledger); live
// mode always commits per ledger — its ack/redelivery semantics assume a
// consumed envelope is durable before the next is acked.
func (s *Service) persistEvery() int {
	if s.Config.Mode == "replay" && s.Config.Replay.PersistBatchLedgers > 1 {
		return s.Config.Replay.PersistBatchLedgers
	}
	return 1
}

// flushPersist commits the buffered write sets AND the cursor advance to the
// last folded ledger in one gold transaction, then resets the buffer. A flush
// with an empty buffer (a run of event-empty ledgers) commits the cursor
// advance alone. Ledgers folded after the last flush are lost from gold on a
// crash and re-fold on restart — the same recovery as today's per-ledger
// commit, at a coarser checkpoint.
func (s *Service) flushPersist(ctx context.Context) error {
	if s.pendingLedgers == 0 {
		return nil
	}
	persist := s.persistBatchFn
	if persist == nil {
		persist = func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
			return s.Store.PersistLedgersBoundedFresh(ctx, s.Config.Cursor.Name, s.Config.Cursor.Kind, cursorLedger, batch, s.changeOnlyFloor, s.pendingCloseTime)
		}
	}
	if err := persist(ctx, s.pendingCursor, s.pendingPersist); err != nil {
		return err
	}
	if err := s.clearRefoldedHolds(ctx, s.pendingCursor); err != nil {
		return err
	}
	s.Metrics.CursorLedger.Set(float64(s.pendingCursor))
	s.pendingPersist = nil
	s.pendingLedgers = 0
	s.pendingCursor = 0
	s.pendingCloseTime = time.Time{}
	return nil
}

func (s *Service) usesRawMetaEvents() bool {
	return s.Config != nil && s.Config.Replay.EventSource == "raw_meta"
}

func (s *Service) watchCoverage(ctx context.Context, startLedger int64) {
	interval := s.CoverageRefreshEvery
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshCoverage(ctx, startLedger)
		}
	}
}

func (s *Service) refreshCoverage(ctx context.Context, startLedger int64) {
	snap := s.Health.Snapshot()
	currentLedger := snap.LatestLedger
	if currentLedger <= 0 {
		currentLedger = snap.LastCommitted
	}
	if currentLedger <= 0 {
		currentLedger = startLedger
	}
	coverage, err := observability.ComputeLedgerCoverage(ctx, s.Repo.Pool(), s.RPCURL, snap.SpanStartLedger, currentLedger)
	if err != nil {
		s.Logger.Debug("update relay coverage", "mode", s.Config.Mode, "error", err)
	}
	observability.ApplyLedgerCoverage(s.Health, coverage)
	s.Metrics.MainnetLatestLedger.Set(float64(coverage.MainnetLatestLedger))
	s.Metrics.MainnetLagLedgers.Set(float64(coverage.MainnetLagLedgers))
	s.Metrics.SpanGapLedgers.Set(float64(coverage.SpanGapLedgers))
	// Freshness metadata (spec item 4): same cadence as the coverage/metrics
	// refresh above, so the API can read ledger lag straight from gold instead
	// of re-deriving it from a snapshot row's updated_at.
	if s.Store != nil {
		if err := s.Store.UpsertFoldFreshness(ctx, s.Config.Cursor.Name, coverage.MainnetLatestLedger, coverage.MainnetLagLedgers); err != nil {
			s.Logger.Debug("update relay fold freshness", "mode", s.Config.Mode, "error", err)
		}
	}
	s.Metrics.RawGapLedgers.Set(float64(coverage.RawGapLedgers))
}

// keepExclusionsForPinnedStart is RULE.md E5 at a pinned start: every
// exclusion on record stays in force for the whole re-fold, wherever it
// starts. Only a load ends one. A configured contract among them holds its
// protocol (E2).
func (s *Service) keepExclusionsForPinnedStart(ctx context.Context, startLedger int64) error {
	if s.Registry == nil || s.catchUpFor != "" || (s.Store == nil && s.loadConfigFn == nil) {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.Versions == nil {
			continue
		}
		ex, err := s.storedExclusionsAsOf(ctx, reg.Versions.Protocol(), nil, math.MaxInt64)
		if err != nil {
			return fmt.Errorf("exclusions on record %s: %w", reg.AdapterID, err)
		}
		if len(ex) == 0 {
			continue
		}
		if reg.priorState == nil {
			reg.priorState = &bindings.LedgerState{}
		}
		reg.priorState.Excluded = ex
		s.announceExclusions(reg, ex)
		if held, err := s.holdConfiguredExcluded(ctx, reg, ex, startLedger-1); err != nil {
			return err
		} else if held {
			continue
		}
		if _, err := s.holdRollbackRows(ctx, reg, startLedger-1); err != nil {
			return err
		}
	}
	return nil
}

// reportUnverifiedRows is RULE.md A3: the gold rows of reg's protocol after
// the last verified ledger (written by a run that bound no trust, or by a
// non-enforcing image) are named, counted and reported unverified. They are
// never deleted.
func (s *Service) reportUnverifiedRows(reg *AdapterRegistration, records []bindings.ConfigRecord, marker, cursor int64, trusted bool) {
	if trusted || s.Logger == nil {
		return
	}
	n := 0
	kinds := map[string]int{}
	var entities []string
	for _, r := range records {
		if l := int64(r.Ledger); l > marker && l <= cursor {
			n++
			kinds[r.Kind]++
			if len(entities) < 20 {
				entities = append(entities, r.EntityKey)
			}
		}
	}
	if n == 0 {
		return
	}
	// The entity keys (a pool contract, or a composite naming it) name the
	// contracts; the first 20 are listed.
	s.Logger.Warn(fmt.Sprintf("gold rows after the last verified ledger are unverified: protocol=%s rows=%d ledgers=%d..%d", reg.ProtocolID, n, marker+1, cursor),
		"adapter", reg.AdapterID, "kinds", kinds, "entities", entities)
}

// sayNextStartNeedsSeed is RULE.md A6: a protocol that started on an
// unbound builds marker with no endpoint to read its builds held, and the
// run says at its end that the next start needs a seed.
func (s *Service) sayNextStartNeedsSeed() {
	if len(s.needSeed) == 0 || s.Logger == nil {
		return
	}
	s.Logger.Error("the next start needs a seed: run the contract-build migration step (lightgate-relay -seed-contract-builds) or configure a working LIGHTGATE_RPC_URL",
		"protocols", s.needSeed)
}

// trustKinds are the relay's trust records in the config engine
// (Registry.ConfigSchemas): a run that binds no trust drops the builds and
// refuses an exclusion (orion.TrustKinds).
var trustKinds = orion.TrustKinds{Dropped: []string{state.BuildKind}, Refused: []string{state.ExclusionKind}}

// bindsNoTrust says why a run must store and bind no trust (RULE.md E6), or
// "" when it may: a run that writes no gold, runs in chunks, back-fills a
// range that ends before the cursor, or starts past the ledger after the
// cursor. Such a run gets a Store that binds nothing (orion.BindingNothing):
// the one gate of its trust writes.
func (s *Service) bindsNoTrust(ctx context.Context, startLedger int64) (string, error) {
	switch {
	case !s.Config.Replay.GoldWritesEnabled():
		return "no gold writes", nil
	case s.Config.Replay.ParallelChunks > 1:
		return "chunked", nil
	case startLedger <= 0 || s.Store == nil || s.catchUpFor != "":
		return "", nil
	}
	cursor, found, err := s.cursorStart(ctx)
	if err != nil {
		return "", err
	}
	switch end := s.Config.Replay.EndLedger; {
	case found && startLedger > cursor+1:
		return fmt.Sprintf("starts at %d, past the ledger after the cursor %d", startLedger, cursor), nil
	case found && end > 0 && end < cursor:
		return fmt.Sprintf("back-fills [%d, %d], which ends before the cursor %d", startLedger, end, cursor), nil
	}
	return "", nil
}

func (s *Service) cursorStart(ctx context.Context) (int64, bool, error) {
	return s.cursorLedgerNamed(ctx, s.Config.Cursor.Name)
}

func (s *Service) cursorLedgerNamed(ctx context.Context, name string) (int64, bool, error) {
	// The cursor lives in gold — it is written atomically with the gold snapshot
	// rows in PersistLedger — so it must be read from the gold pool, not the bronze
	// pool that serves raw_ledgers. In single-DB mode the two pools resolve to the
	// same database and this is identical to the pre-split read.
	var ledger *int64
	err := s.Store.Pool().QueryRow(ctx, `
		SELECT ledger
		FROM cursors
		WHERE name = $1
	`, name).Scan(&ledger)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if ledger == nil {
		return 0, false, nil
	}
	return *ledger, true, nil
}

package relay

// In-process parallel chunked replay: the fold-side scale-out that the
// checkpoint sprint (replay.gold_writes=false) exists to enable. A serial fold
// is bound by one fold thread; the stored fold-checkpoint lattice lets an
// EXPLICIT range be cut into K disjoint chunks that fold concurrently, each in
// its own child pipeline.
//
// What overlaps: whole chunk pipelines — K child Services, each with its own
// registry (adapters carry mutable owned-sets, so children never share one),
// its own router, its own chunk cursor, and the normal (decode-ahead) replay
// path. Repo/Store/Metrics/Health/Logger are shared; all are concurrency-safe.
// Health and the per-ledger gauges interleave across chunks — acceptable for a
// bounded run, and the parent's watchCoverage ticker stays the sole coverage
// refresher (children park theirs at a huge interval).
//
// Where the invariants live: planChunks. Chunks are split ONLY at stored fold
// checkpoints, so chunk i's first fold sees exactly the state the serial fold
// would have carried into that ledger — SeedCheckpoint is the checkpoint AT
// the previous chunk's end ledger, and the restore REQUIRES it at exactly that
// ledger (an at-or-before match anywhere else would silently fold across a
// gap). Chunk 1 folds from start with a nil prior, same as a serial run.
//
// What is bounded: memory is K x the single pipeline's ceiling — each chunk
// holds its own decode lookahead (~lookahead x 2-5 MB per dense mainnet
// ledger) plus one LedgerState per adapter. Size K x decode_workers <= cores;
// runReplayChunked warns (never fails) when exceeded.
//
// Commit-order isolation: each chunk persists with its change-only baseline
// bounded to its own range (changeOnlyFloor = chunk start), so what a chunk
// writes is a pure function of its range and seed state — a sibling chunk's
// commit timing can neither hide a tail (phantom boundary row) nor surface a
// stale prefix (wrong skip). The redundant first-per-key boundary rows this
// leaves are removed by ONE deterministic repair pass
// (Store.RepairChunkBoundaries) after every chunk has committed, before the
// main cursor reconciles. The non-ledger-keyed current-state upserts (assets,
// contracts, adapter_health) are ledger-guarded in the store itself, so the
// highest-ledger write wins regardless of completion order.
//
// Completion: the main cursor is reconciled to end only when EVERY chunk
// commits its full range — a partial chunked run leaves the main cursor where
// it was, and the chunk cursors record per-chunk progress for diagnosis.

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/orion/lightgate-relay/internal/store/orion"
)

// chunkPlan is one chunk of a chunked replay: the inclusive ledger range the
// chunk folds, the fold checkpoint it seeds from (0 = fold from Start with a
// nil prior — chunk 1 only), and the chunk's own cursor name.
type chunkPlan struct {
	Start, End     int64
	SeedCheckpoint int64
	CursorName     string
}

// planChunks cuts [start, end] into at most k chunks split at the given
// fold-checkpoint ledgers (ascending, strictly inside the range). Pure: no
// I/O, no Service state.
//
// Split selection: for each of the k-1 ideal even splits (start +
// i*(end-start+1)/k) pick the closest usable checkpoint above the previous
// split — deduped and strictly increasing by construction. When the
// checkpoints run out, the plan shrinks to fewer chunks (the caller logs the
// shrink); no checkpoints at all yields one chunk, the serial range.
//
// The continuity invariant, per adjacent pair: chunk_i.Start ==
// chunk_{i-1}.End + 1 and chunk_i.SeedCheckpoint == chunk_{i-1}.End — the
// state at chunk_i's first fold equals the checkpoint captured at the ledger
// its predecessor ends on.
func planChunks(start, end int64, k int, checkpoints []int64, cursorBase string) ([]chunkPlan, error) {
	if start <= 0 || end < start {
		return nil, fmt.Errorf("chunk plan requires a valid ledger range, got [%d, %d]", start, end)
	}
	if k < 1 {
		return nil, fmt.Errorf("chunk plan requires k >= 1, got %d", k)
	}
	// Usable splits live strictly inside the range: a checkpoint AT start or
	// end cannot end (or begin) a non-empty chunk. Dedupe while preserving the
	// ascending input order.
	usable := make([]int64, 0, len(checkpoints))
	for _, cp := range checkpoints {
		if cp > start && cp < end && (len(usable) == 0 || cp > usable[len(usable)-1]) {
			usable = append(usable, cp)
		}
	}
	span := end - start + 1
	splits := make([]int64, 0, k-1)
	next := 0 // first usable checkpoint above the previous split
	for i := 1; i < k && next < len(usable); i++ {
		ideal := start + int64(i)*span/int64(k)
		best := next
		for j := next + 1; j < len(usable); j++ {
			if abs64(usable[j]-ideal) < abs64(usable[best]-ideal) {
				best = j
			}
		}
		splits = append(splits, usable[best])
		next = best + 1
	}
	plans := make([]chunkPlan, 0, len(splits)+1)
	chunkStart := start
	seed := int64(0)
	for _, split := range splits {
		plans = append(plans, chunkPlan{Start: chunkStart, End: split, SeedCheckpoint: seed, CursorName: fmt.Sprintf("%s_chunk_%d", cursorBase, chunkStart)})
		seed = split
		chunkStart = split + 1
	}
	plans = append(plans, chunkPlan{Start: chunkStart, End: end, SeedCheckpoint: seed, CursorName: fmt.Sprintf("%s_chunk_%d", cursorBase, chunkStart)})
	return plans, nil
}

func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// runReplayChunked plans, seeds, and runs the chunk children concurrently,
// then reconciles the main cursor. The caller (runReplay) has already resolved
// the explicit range and started the coverage ticker.
func (s *Service) runReplayChunked(ctx context.Context, startLedger, endLedger int64) error {
	k := s.Config.Replay.ParallelChunks
	if workers := s.Config.Replay.DecodeWorkers; workers > 0 && k*workers > runtime.NumCPU() {
		// Soft ceiling only: oversubscribed decode pools degrade throughput,
		// they never break correctness.
		s.Logger.Warn("parallel_chunks x decode_workers exceeds available cores; chunks will contend",
			"parallel_chunks", k, "decode_workers", workers, "cores", runtime.NumCPU())
	}
	// The lattice was written under the MAIN cursor name — by the checkpoint
	// sprint or a prior full replay — so both the listing and every chunk
	// restore read under it, while each chunk folds under its own cursor.
	checkpoints, err := s.chunkCheckpointLister()(ctx, s.Config.Cursor.Name, startLedger, endLedger)
	if err != nil {
		return fmt.Errorf("list fold checkpoints for chunk planning: %w", err)
	}
	plans, err := planChunks(startLedger, endLedger, k, checkpoints, s.Config.Cursor.Name)
	if err != nil {
		return err
	}
	if len(plans) < k {
		s.Logger.Warn("chunk plan shrank: fewer usable fold checkpoints in range than requested splits",
			"requested_chunks", k, "planned_chunks", len(plans), "checkpoints_in_range", len(checkpoints))
	}
	for _, p := range plans {
		s.Logger.Info("chunk planned", "start", p.Start, "end", p.End, "seed_checkpoint", p.SeedCheckpoint, "cursor", p.CursorName)
	}

	// Build and seed every child BEFORE any chunk folds: a missing or misplaced
	// seed checkpoint fails the whole run up front, never mid-fold.
	children := make([]*Service, len(plans))
	for i, p := range plans {
		child, err := s.buildChunkChild(p)
		if err != nil {
			return fmt.Errorf("chunk [%d, %d]: %w", p.Start, p.End, err)
		}
		if p.SeedCheckpoint > 0 {
			found, ok, err := s.chunkSeedRestorer()(ctx, child, s.Config.Cursor.Name, p.SeedCheckpoint)
			if err != nil {
				return fmt.Errorf("chunk [%d, %d]: restore seed checkpoint %d: %w", p.Start, p.End, p.SeedCheckpoint, err)
			}
			if !ok {
				return fmt.Errorf("chunk [%d, %d]: no fold checkpoint at or before ledger %d under cursor %q", p.Start, p.End, p.SeedCheckpoint, s.Config.Cursor.Name)
			}
			if found != p.SeedCheckpoint {
				// The continuity invariant is exact-match, never at-or-before:
				// seeding from any earlier checkpoint would re-fold ledgers the
				// previous chunk owns, and from a later one would skip state.
				return fmt.Errorf("chunk [%d, %d]: seed checkpoint mismatch: restored ledger %d, want exactly %d", p.Start, p.End, found, p.SeedCheckpoint)
			}
		}
		children[i] = child
	}

	// Run the chunks; the first error cancels the rest via the group context
	// (each child's producer and fold thread watch it) and is returned.
	g, gctx := errgroup.WithContext(ctx)
	for i := range children {
		i := i
		g.Go(func() error {
			if err := children[i].Run(gctx); err != nil {
				return fmt.Errorf("chunk [%d, %d]: %w", plans[i].Start, plans[i].End, err)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	// A chunk that held a protocol on a contract-version refusal folded the
	// other protocols to its end, but the range is not complete for the held
	// one: the main cursor is not reconciled over it.
	for i, child := range children {
		if refusals := child.HeldRefusals(); len(refusals) > 0 {
			return fmt.Errorf("chunk [%d, %d]: %w; main cursor not reconciled", plans[i].Start, plans[i].End, refusals[0])
		}
		// A chunk that excluded a pool folded the chunks after it without
		// the exclusion (they started from checkpoints taken before it): the
		// range must be folded serially to carry it.
		if child.newExclusions > 0 {
			return fmt.Errorf("chunk [%d, %d]: excluded %d contract(s) from the fold; main cursor not reconciled: re-fold the range serially (replay.parallel_chunks <= 1)", plans[i].Start, plans[i].End, child.newExclusions)
		}
	}

	// Boundary repair: every chunk's writes are committed, so the true
	// predecessor of each chunk's first-per-key snapshot row is now visible —
	// delete the boundary rows the serial fold would have skipped as
	// unchanged. Deterministic (pure SQL over committed data), so a repeated
	// run removes nothing further.
	bounds := make([]orion.ChunkBounds, len(plans))
	for i, p := range plans {
		bounds[i] = orion.ChunkBounds{Start: p.Start, End: p.End}
	}
	removed, err := s.boundaryRepairer()(ctx, bounds)
	if err != nil {
		return fmt.Errorf("repair chunk boundary duplicates: %w", err)
	}
	s.Logger.Info("chunk boundary repair complete", "redundant_boundary_rows_removed", removed)

	// Reconciliation: every chunk committed its full range under its own chunk
	// cursor, so gold now holds the complete [start, end] projection and the
	// main cursor and its chain-derived close time advance atomically.
	endClose, err := s.chunkedEndCloseTime(ctx, plans[len(plans)-1].CursorName, endLedger)
	if err != nil {
		return err
	}
	if err := s.cursorAdvancer()(ctx, s.Config.Cursor.Name, s.Config.Cursor.Kind, endLedger, endClose); err != nil {
		return fmt.Errorf("reconcile main cursor after chunked replay: %w", err)
	}
	s.Logger.Info("chunked replay complete: cursor reconciled", "cursor", s.Config.Cursor.Name, "ledger", endLedger)
	// No chunk held a protocol (checked above), so a pinned re-fold over a
	// held protocol's frontier has rebuilt its range: delete its hold row.
	return s.clearRefoldedHolds(ctx, endLedger)
}

// buildChunkChild wires one chunk's child Service: the parent's Config copied
// by VALUE (nested structs — Replay, Cursor, Snapshot — copy with it; the
// overrides below are scalar fields, so nothing of the parent's is aliased), a
// fresh registry + router, and the parent's shared, concurrency-safe
// infrastructure. The pipeline seams propagate so a stubbed fold drives every
// chunk in tests; in production they are nil and resolve to the real steps.
func (s *Service) buildChunkChild(p chunkPlan) (*Service, error) {
	if s.RegistryFactory == nil {
		return nil, fmt.Errorf("chunked replay requires Service.RegistryFactory (wired in the composition root)")
	}
	registry, err := s.RegistryFactory()
	if err != nil {
		return nil, fmt.Errorf("build chunk registry: %w", err)
	}
	cfg := *s.Config
	cfg.Replay.StartLedger = p.Start
	cfg.Replay.EndLedger = p.End
	cfg.Replay.ParallelChunks = 0 // children take the normal replay path
	cfg.Cursor.Name = p.CursorName
	return &Service{
		Config:   &cfg,
		holdBase: s.holdBaseName(),
		// The chunk's change-only baseline stops at its own range: a sibling
		// chunk's commit state can never skew this chunk's snapshot writes.
		// The redundant boundary rows this admits are removed by the parent's
		// post-completion repair pass.
		changeOnlyFloor: p.Start,
		Repo:            s.Repo,
		Registry:        registry,
		Router:          NewRouter(registry),
		Store:           s.Store,
		Metrics:         s.Metrics,
		Health:          s.Health,
		Logger:          s.Logger.With("chunk_start", p.Start, "chunk_end", p.End),
		RPCURL:          s.RPCURL,
		BuildSeeder:     s.BuildSeeder,
		// Children also start a watchCoverage ticker in runReplay; park theirs
		// effectively forever so the parent's stays the only refresher — K
		// tickers would multiply the COUNT(*) coverage scans for no signal.
		CoverageRefreshEvery: 24 * time.Hour,
		handleBundle:         s.handleBundle,
		handleBundlePre:      s.handleBundlePre,
		decodeLedgerAhead:    s.decodeLedgerAhead,
		persistBatchFn:       s.persistBatchFn,
		buildsMarkerReader:   s.buildsMarkerReader,
		// The parent's store binds no trust for the whole chunked run; the
		// children (one range each from their own cursor) inherit why.
		noTrustWhy: s.noTrustWhy,
	}, nil
}

// chunkCheckpointLister resolves the planner's checkpoint listing (see
// listCheckpoints).
func (s *Service) chunkCheckpointLister() func(ctx context.Context, cursorName string, start, end int64) ([]int64, error) {
	if s.listCheckpoints != nil {
		return s.listCheckpoints
	}
	return func(ctx context.Context, cursorName string, start, end int64) ([]int64, error) {
		return s.Store.ListFoldCheckpointLedgers(ctx, cursorName, start, end)
	}
}

// chunkSeedRestorer resolves the child seed restore (see restoreChunkSeed).
// The default restores into the CHILD's registry under the given (parent)
// cursor name and reports the checkpoint ledger it landed on; the caller
// enforces the exact-match invariant.
func (s *Service) chunkSeedRestorer() func(ctx context.Context, child *Service, cursorName string, seedLedger int64) (int64, bool, error) {
	if s.restoreChunkSeed != nil {
		return s.restoreChunkSeed
	}
	return func(ctx context.Context, child *Service, cursorName string, seedLedger int64) (int64, bool, error) {
		return child.restoreFoldCheckpointNamed(ctx, cursorName, seedLedger)
	}
}

// cursorAdvancer resolves the reconciliation commit (see advanceCursor).
func (s *Service) cursorAdvancer() func(ctx context.Context, cursorName, cursorKind string, ledgerSeq int64, closeTime time.Time) error {
	if s.advanceCursor != nil {
		return s.advanceCursor
	}
	return s.Store.AdvanceCursor
}

// boundaryRepairer resolves the post-completion boundary dedup (see
// repairBoundaries).
func (s *Service) boundaryRepairer() func(ctx context.Context, bounds []orion.ChunkBounds) (int64, error) {
	if s.repairBoundaries != nil {
		return s.repairBoundaries
	}
	return s.Store.RepairChunkBoundaries
}

// chunkedEndCloseTime is the close time of the chunked replay's end ledger:
// the last chunk committed it with its own cursor's freshness row, which is
// read first (production gold has no raw_ledgers table); the bronze raw
// ledger is the fallback.
func (s *Service) chunkedEndCloseTime(ctx context.Context, lastChunkCursor string, endLedger int64) (time.Time, error) {
	if s.Store != nil {
		if at, ok, err := s.Store.IndexedCloseTime(ctx, lastChunkCursor, endLedger); err == nil && ok && !at.IsZero() {
			return at, nil
		}
	}
	if s.Repo == nil {
		return time.Time{}, fmt.Errorf("chunked replay end ledger %d has no committed close time", endLedger)
	}
	endBundle, err := s.Repo.GetRawLedgerBundle(ctx, endLedger)
	if err != nil {
		return time.Time{}, fmt.Errorf("load chunked replay end ledger %d close time: %w", endLedger, err)
	}
	if endBundle == nil || endBundle.CloseTime.IsZero() {
		return time.Time{}, fmt.Errorf("chunked replay end ledger %d has no committed close time", endLedger)
	}
	return endBundle.CloseTime, nil
}

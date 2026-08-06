package relay

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// TestPlanChunks pins the planner's contract: splits chosen from the stored
// checkpoints closest to the ideal even cuts, shrink when checkpoints run
// out, the continuity invariant across adjacent chunks, and the error cases.
func TestPlanChunks(t *testing.T) {
	t.Parallel()

	t.Run("even split selection", func(t *testing.T) {
		t.Parallel()
		// Ideal cuts for [1,30]/3 are 11 and 21; the noise checkpoints around
		// them must lose to the exact ones.
		plans, err := planChunks(1, 30, 3, []int64{9, 10, 11, 19, 20, 21}, "main")
		if err != nil {
			t.Fatalf("planChunks: %v", err)
		}
		want := []chunkPlan{
			{Start: 1, End: 11, SeedCheckpoint: 0, CursorName: "main_chunk_1"},
			{Start: 12, End: 21, SeedCheckpoint: 11, CursorName: "main_chunk_12"},
			{Start: 22, End: 30, SeedCheckpoint: 21, CursorName: "main_chunk_22"},
		}
		if len(plans) != len(want) {
			t.Fatalf("plans = %+v, want %+v", plans, want)
		}
		for i := range want {
			if plans[i] != want[i] {
				t.Errorf("plan[%d] = %+v, want %+v", i, plans[i], want[i])
			}
		}
	})

	t.Run("shrinks when too few checkpoints", func(t *testing.T) {
		t.Parallel()
		plans, err := planChunks(1, 40, 4, []int64{10}, "main")
		if err != nil {
			t.Fatalf("planChunks: %v", err)
		}
		if len(plans) != 2 {
			t.Fatalf("plans = %+v, want 2 chunks", plans)
		}
		if plans[0].Start != 1 || plans[0].End != 10 || plans[0].SeedCheckpoint != 0 {
			t.Errorf("plan[0] = %+v, want [1,10] seed 0", plans[0])
		}
		if plans[1].Start != 11 || plans[1].End != 40 || plans[1].SeedCheckpoint != 10 {
			t.Errorf("plan[1] = %+v, want [11,40] seed 10", plans[1])
		}
	})

	t.Run("no usable checkpoints yields the serial range", func(t *testing.T) {
		t.Parallel()
		// Checkpoints AT start/end or outside the range are not usable splits.
		plans, err := planChunks(1, 30, 3, []int64{1, 30, 35}, "main")
		if err != nil {
			t.Fatalf("planChunks: %v", err)
		}
		if len(plans) != 1 || plans[0].Start != 1 || plans[0].End != 30 || plans[0].SeedCheckpoint != 0 {
			t.Fatalf("plans = %+v, want the single serial chunk [1,30] seed 0", plans)
		}
	})

	t.Run("continuity invariant", func(t *testing.T) {
		t.Parallel()
		plans, err := planChunks(1, 30, 4, []int64{7, 15, 23}, "main")
		if err != nil {
			t.Fatalf("planChunks: %v", err)
		}
		if len(plans) != 4 {
			t.Fatalf("plans = %+v, want 4 chunks", plans)
		}
		if plans[0].Start != 1 || plans[0].SeedCheckpoint != 0 {
			t.Errorf("first chunk = %+v, want Start 1 seeded from nil prior", plans[0])
		}
		if plans[len(plans)-1].End != 30 {
			t.Errorf("last chunk = %+v, want End 30", plans[len(plans)-1])
		}
		for i := 1; i < len(plans); i++ {
			if plans[i].Start != plans[i-1].End+1 {
				t.Errorf("chunk %d Start = %d, want %d (previous End+1)", i, plans[i].Start, plans[i-1].End+1)
			}
			if plans[i].SeedCheckpoint != plans[i-1].End {
				t.Errorf("chunk %d SeedCheckpoint = %d, want %d (the checkpoint AT the previous chunk's end)", i, plans[i].SeedCheckpoint, plans[i-1].End)
			}
		}
	})

	t.Run("errors", func(t *testing.T) {
		t.Parallel()
		if _, err := planChunks(0, 10, 2, nil, "main"); err == nil {
			t.Error("start 0: want error")
		}
		if _, err := planChunks(10, 9, 2, nil, "main"); err == nil {
			t.Error("end < start: want error")
		}
		if _, err := planChunks(1, 10, 0, nil, "main"); err == nil {
			t.Error("k 0: want error")
		}
	})
}

// chunkedService wires a parent Service for chunked replay tests: fake bronze
// repo with N one-per-ledger bundles, stubbed registry factory and gold seams
// (checkpoint listing, seed restore, cursor reconciliation), ticker parked.
// The fold seam (handleBundlePre) records every fold under a lock — it runs on
// K concurrent chunk fold threads, unlike the single-pipeline tests.
type chunkedRun struct {
	svc *Service

	mu     sync.Mutex
	folded []int64

	seedsRestored []int64
	reconciled    []int64
	repaired      [][]orion.ChunkBounds
}

func chunkedService(t *testing.T, ledgers int64, k int, checkpoints []int64) *chunkedRun {
	t.Helper()
	repo := &fakeBronzeRepo{}
	for seq := int64(1); seq <= ledgers; seq++ {
		repo.bundles = append(repo.bundles, &db.RawLedgerBundle{
			LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(),
		})
	}
	run := &chunkedRun{}
	run.svc = &Service{
		Config: &config.RelayConfig{
			Mode: "replay",
			Replay: config.RelayReplayConfig{
				StartLedger:    1,
				EndLedger:      ledgers,
				BatchSize:      3,
				DecodeWorkers:  2,
				ParallelChunks: k,
			},
			Cursor: config.RelayCursorConfig{Name: "main", Kind: "event_backfill"},
		},
		Repo:                 repo,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		CoverageRefreshEvery: time.Hour,
		RegistryFactory:      func() (*Registry, error) { return &Registry{}, nil },
		listCheckpoints: func(ctx context.Context, cursorName string, start, end int64) ([]int64, error) {
			if cursorName != "main" {
				t.Errorf("checkpoint listing used cursor %q, want the main cursor", cursorName)
			}
			return checkpoints, nil
		},
		restoreChunkSeed: func(ctx context.Context, child *Service, cursorName string, seedLedger int64) (int64, bool, error) {
			if cursorName != "main" {
				t.Errorf("seed restore used cursor %q, want the main cursor (the sprint wrote the lattice there)", cursorName)
			}
			run.seedsRestored = append(run.seedsRestored, seedLedger)
			return seedLedger, true, nil
		},
		advanceCursor: func(ctx context.Context, cursorName, cursorKind string, ledgerSeq int64, closeTime time.Time) error {
			if cursorName != "main" || cursorKind != "event_backfill" {
				t.Errorf("reconciliation upserted cursor %q/%q, want main/event_backfill", cursorName, cursorKind)
			}
			if len(run.repaired) == 0 {
				t.Error("main cursor reconciled before the boundary repair pass — repair must run on committed chunks BEFORE the cursor moves")
			}
			wantClose := time.Unix(1_700_000_000+ledgerSeq, 0).UTC()
			if !closeTime.Equal(wantClose) {
				t.Errorf("reconciliation close time=%s, want %s", closeTime, wantClose)
			}
			run.reconciled = append(run.reconciled, ledgerSeq)
			return nil
		},
		repairBoundaries: func(ctx context.Context, bounds []orion.ChunkBounds) (int64, error) {
			run.repaired = append(run.repaired, bounds)
			return 0, nil
		},
		handleBundlePre: func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			run.mu.Lock()
			run.folded = append(run.folded, bundle.LedgerSeq)
			run.mu.Unlock()
			return nil
		},
	}
	return run
}

// TestChunkedReplayFoldsDisjointRangesInOrder pins the chunked mode's central
// contract: with checkpoints at 10 and 20 over [1,30] and k=3, every ledger
// folds exactly once, each chunk's folds are strictly in order WITHIN its
// range, chunk seeds restore at exactly the previous chunk's end, and the
// main cursor reconciles once — to end — only after all chunks complete.
func TestChunkedReplayFoldsDisjointRangesInOrder(t *testing.T) {
	t.Parallel()
	const ledgers = 30
	run := chunkedService(t, ledgers, 3, []int64{10, 20})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // stop the parent's watchCoverage goroutine
	if err := run.svc.runReplay(ctx); err != nil {
		t.Fatalf("runReplay: %v", err)
	}

	// Coverage: every ledger folded exactly once across all chunks.
	seen := map[int64]int{}
	for _, seq := range run.folded {
		seen[seq]++
	}
	for seq := int64(1); seq <= ledgers; seq++ {
		if seen[seq] != 1 {
			t.Errorf("ledger %d folded %d times, want exactly once", seq, seen[seq])
		}
	}
	if len(run.folded) != ledgers {
		t.Errorf("folded %d ledgers, want %d", len(run.folded), ledgers)
	}

	// In-order within each chunk range: the global fold log restricted to a
	// chunk's range must be strictly ascending (chunks interleave freely).
	ranges := [][2]int64{{1, 10}, {11, 20}, {21, 30}}
	for _, r := range ranges {
		last := int64(0)
		for _, seq := range run.folded {
			if seq < r[0] || seq > r[1] {
				continue
			}
			if seq <= last {
				t.Errorf("chunk [%d,%d] folded out of order: ledger %d after %d", r[0], r[1], seq, last)
			}
			last = seq
		}
	}

	// Continuity: chunks 2 and 3 seeded from the previous chunk's end, chunk 1
	// from a nil prior (no restore).
	if len(run.seedsRestored) != 2 || run.seedsRestored[0] != 10 || run.seedsRestored[1] != 20 {
		t.Errorf("seeds restored = %v, want [10 20]", run.seedsRestored)
	}

	// Boundary repair: exactly once, covering every chunk's bounds, before the
	// reconciliation (the advanceCursor stub asserts the ordering).
	wantBounds := []orion.ChunkBounds{{Start: 1, End: 10}, {Start: 11, End: 20}, {Start: 21, End: 30}}
	if len(run.repaired) != 1 {
		t.Fatalf("boundary repair ran %d times, want exactly once", len(run.repaired))
	}
	if len(run.repaired[0]) != len(wantBounds) {
		t.Fatalf("boundary repair bounds = %v, want %v", run.repaired[0], wantBounds)
	}
	for i := range wantBounds {
		if run.repaired[0][i] != wantBounds[i] {
			t.Errorf("boundary repair bounds[%d] = %+v, want %+v", i, run.repaired[0][i], wantBounds[i])
		}
	}

	// Chunk children persist with their change-only baseline bounded to their
	// own range; the parent (and every non-chunk pipeline) stays unbounded.
	if run.svc.changeOnlyFloor != 0 {
		t.Errorf("parent changeOnlyFloor = %d, want 0", run.svc.changeOnlyFloor)
	}
	for _, p := range []chunkPlan{{Start: 1, End: 10}, {Start: 11, End: 20, SeedCheckpoint: 10}} {
		child, err := run.svc.buildChunkChild(p)
		if err != nil {
			t.Fatalf("buildChunkChild: %v", err)
		}
		if child.changeOnlyFloor != p.Start {
			t.Errorf("chunk [%d, %d] changeOnlyFloor = %d, want the chunk start %d", p.Start, p.End, child.changeOnlyFloor, p.Start)
		}
	}

	// Reconciliation: exactly once, at end.
	if len(run.reconciled) != 1 || run.reconciled[0] != ledgers {
		t.Errorf("reconciled = %v, want exactly one advance to %d", run.reconciled, ledgers)
	}
}

// TestChunkedReplayChunkFailureCancelsAndNoReconcile pins the failure
// semantics: one chunk's fold error surfaces (attributed to its chunk) and
// the main cursor is NOT reconciled — a partial chunked run must leave the
// main cursor untouched.
func TestChunkedReplayChunkFailureCancelsAndNoReconcile(t *testing.T) {
	t.Parallel()
	run := chunkedService(t, 30, 3, []int64{10, 20})
	inner := run.svc.handleBundlePre
	run.svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		if bundle.LedgerSeq == 15 {
			return errors.New("synthetic fold failure")
		}
		return inner(ctx, bundle, pre)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := run.svc.runReplay(ctx)
	if err == nil || !strings.Contains(err.Error(), "synthetic fold failure") {
		t.Fatalf("runReplay error = %v, want the chunk's fold failure", err)
	}
	if !strings.Contains(err.Error(), "chunk [11, 20]") {
		t.Errorf("error %q not attributed to chunk [11, 20]", err)
	}
	if len(run.repaired) != 0 {
		t.Errorf("boundary repair ran %d times after a chunk failure, want none (repair requires every chunk committed)", len(run.repaired))
	}
	if len(run.reconciled) != 0 {
		t.Errorf("reconciled = %v, want none after a chunk failure", run.reconciled)
	}
}

// TestChunkedReplaySeedMismatchFails pins the exact-match seed invariant: a
// restore landing on any ledger other than SeedCheckpoint fails the run with
// a clear error before any chunk folds — an at-or-before match would silently
// fold across a gap.
func TestChunkedReplaySeedMismatchFails(t *testing.T) {
	t.Parallel()
	run := chunkedService(t, 30, 3, []int64{10, 20})
	run.svc.restoreChunkSeed = func(ctx context.Context, child *Service, cursorName string, seedLedger int64) (int64, bool, error) {
		return seedLedger - 1, true, nil // a checkpoint at the wrong ledger
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := run.svc.runReplay(ctx)
	if err == nil || !strings.Contains(err.Error(), "seed checkpoint mismatch") {
		t.Fatalf("runReplay error = %v, want a seed checkpoint mismatch", err)
	}
	if !strings.Contains(err.Error(), "restored ledger 9, want exactly 10") {
		t.Errorf("error %q does not name the restored vs required ledgers", err)
	}
	if len(run.folded) != 0 {
		t.Errorf("folded %v before the seed failure, want none (children seed before any chunk runs)", run.folded)
	}
	if len(run.reconciled) != 0 {
		t.Errorf("reconciled = %v, want none", run.reconciled)
	}
}

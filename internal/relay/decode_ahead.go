package relay

// Decode-ahead replay: the fold-side application of the ingest hot-path
// lesson. A replay's wall time is dominated by the STATELESS per-ledger
// decode — the LedgerCloseMeta unmarshal + contract-data/TTL/eviction
// extraction and the factory-event discovery scan; a dense mainnet ledger
// carries ~272 transactions and the serial loop measured 31.6 l/s with one
// core busy and 63 idle. The STATEFUL work per ledger (ownership filter,
// LedgerState fold, transform, one gold tx) is comparatively cheap and must
// stay sequential.
//
// What overlaps: only the stateless decode. A bounded worker pool decodes
// ledgers ahead of the fold cursor; each ledger's decode is independent of
// every other's, so completion order is irrelevant.
//
// What stays ordered: everything else. Futures enter the queue in bronze
// order and the fold thread consumes them strictly in that order, waiting on
// each future's completion before folding it — so state application, cursor
// advancement, config records, discovery recording/ownership, and the silver
// snapshot pin all see exactly the serial sequence. Ownership filtering in
// particular CANNOT move into the workers: discovery registers contracts
// mid-fold, and a worker filtering ahead of the cursor would drop a pool's
// changes in the window between its factory deploy and its fold
// (Projector.ProjectExtractedWithConfig keeps the filter on the fold thread).
//
// What is bounded, and where backpressure lives: the futures channel's
// capacity IS the lookahead window. The producer enqueues a future before it
// may start that future's decode, so at most cap(futures)+1 ledgers exist
// decoded-or-decoding beyond the one the fold thread holds — the memory
// ceiling is lookahead x (raw meta + decoded changes), plus the producer's
// current fetch batch. A stalled fold thread therefore stalls the producer
// (full queue) which stalls fetching; a slow decode stalls the fold thread
// (future not done) without stopping the other workers. The semaphore bounds
// decode concurrency at decode_workers.
//
// Errors and cancellation: a decode error is delivered IN ORDER — the fold
// thread hits it exactly where the serial loop would have, after folding
// every prior ledger. Context cancellation unblocks every producer send and
// the fold thread's future wait; in-flight decodes are pure CPU and finish on
// their own, releasing their semaphore slots.

import (
	"context"
	"fmt"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// defaultDecodeLookahead is the backpressure window when decode_workers is set
// but decode_lookahead is not. ~2-5 MB per dense mainnet ledger keeps 256
// around a gigabyte.
const defaultDecodeLookahead = 256

// decodeFuture pairs one bronze bundle with its (eventually) completed
// stateless decode. done is closed by the worker exactly once, after pre/err
// are written — the only cross-goroutine handshake in the pipeline.
type decodeFuture struct {
	bundle *db.RawLedgerBundle
	pre    *predecodedLedger
	err    error
	done   chan struct{}
}

// decodeAhead is the stateless per-ledger decode a worker runs: contract-data
// extraction (with the ledger close time) plus the registrations' discovery
// scans. It reads only the bundle and registry config — no fold state — so
// any number may run concurrently. An empty raw meta decodes to an empty
// payload, mirroring the serial path's skip guards.
func (s *Service) decodeAhead(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
	if len(bundle.RawMeta) == 0 {
		return &predecodedLedger{}, nil
	}
	var meta xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(bundle.RawMeta, &meta); err != nil {
		return nil, fmt.Errorf("decode LedgerCloseMeta: %w", err)
	}
	if s.usesRawMetaEvents() {
		events, err := rawContractEventsFromLedgerCloseMeta(meta)
		if err != nil {
			return nil, fmt.Errorf("extract contract events: %w", err)
		}
		bundle.ContractEvents = events
	}
	changes, closeTime, err := state.ExtractContractDataChangesFromLedgerCloseMeta(s.Config.NetworkPassphrase, meta)
	if err != nil {
		return nil, fmt.Errorf("extract contract data: %w", err)
	}
	discovered, err := s.scanDiscoveriesFromMeta(bundle.LedgerSeq, meta)
	if err != nil {
		return nil, err
	}
	return &predecodedLedger{changes: changes, closeTime: closeTime, discovered: discovered}, nil
}

// decoder resolves the worker decode step (see decodeLedgerAhead).
func (s *Service) decoder() func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
	if s.decodeLedgerAhead != nil {
		return s.decodeLedgerAhead
	}
	return s.decodeAhead
}

// preHandler resolves the fold step the decode-ahead consumer drives (see
// handleBundlePre).
func (s *Service) preHandler() func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
	if s.handleBundlePre != nil {
		return s.handleBundlePre
	}
	return s.processBundlePre
}

// runReplayDecodeAhead is the pipelined form of runReplay's fetch+fold loop.
// The caller has already resolved startLedger/endLedger and started the
// coverage ticker; this owns only the produce -> decode -> in-order-fold
// pipeline.
func (s *Service) runReplayDecodeAhead(ctx context.Context, startLedger, endLedger int64) error {
	workers := s.Config.Replay.DecodeWorkers
	lookahead := s.Config.Replay.DecodeLookahead
	if lookahead <= 0 {
		lookahead = defaultDecodeLookahead
	}
	s.Logger.Info("replay decode-ahead enabled", "decode_workers", workers, "decode_lookahead", lookahead)

	// pctx stops the producer and its pending sends when the fold thread
	// returns early (fold error, in-order decode error, cancellation).
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()

	futures := make(chan *decodeFuture, lookahead)
	sem := make(chan struct{}, workers)
	// fetchErr carries the producer's terminal bronze-read error; buffered so
	// the producer never blocks on it.
	fetchErr := make(chan error, 1)

	go func() {
		defer close(futures)
		current := startLedger
		for current <= endLedger {
			bundles, err := s.readContiguousBatch(pctx, current, endLedger, s.Config.Replay.WaitForBronze)
			if err != nil {
				fetchErr <- err
				return
			}
			if len(bundles) == 0 {
				return
			}
			for _, bundle := range bundles {
				f := &decodeFuture{bundle: bundle, done: make(chan struct{})}
				// Enqueue BEFORE starting the decode: the queue send is the
				// backpressure point, so no ledger is fetched-and-decoding
				// outside the lookahead window.
				select {
				case futures <- f:
				case <-pctx.Done():
					return
				}
				select {
				case sem <- struct{}{}:
				case <-pctx.Done():
					close(f.done)
					return
				}
				go func(f *decodeFuture) {
					defer func() { <-sem }()
					f.pre, f.err = s.decoder()(f.bundle)
					close(f.done)
				}(f)
			}
			current = bundles[len(bundles)-1].LedgerSeq + 1
			s.Metrics.BatchesProcessed.Inc()
		}
	}()

	// The fold thread: strictly in bronze order, exactly the serial loop's
	// semantics per ledger. No coverage refresh here — the watchCoverage
	// ticker is the sole refresher (see runReplay's serial loop for the
	// O(N^2) rationale).
	for f := range futures {
		select {
		case <-f.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if f.err != nil {
			return fmt.Errorf("decode ahead ledger %d: %w", f.bundle.LedgerSeq, f.err)
		}
		if err := s.preHandler()(ctx, f.bundle, f.pre); err != nil {
			return err
		}
		s.Metrics.ReplayLag.Set(float64(endLedger - f.bundle.LedgerSeq))
		// Release the decoded payload as soon as it is folded so the retained
		// set never exceeds the lookahead window.
		f.pre = nil
		f.bundle = nil
	}

	// The futures channel closed: every enqueued ledger is folded. Commit the
	// final (possibly short) persist batch before reporting the producer's
	// terminal state — these ledgers are complete regardless of why the
	// producer stopped.
	if err := s.flushPersist(ctx); err != nil {
		return err
	}

	select {
	case err := <-fetchErr:
		return err
	default:
		return nil
	}
}

package relay

// CDP replay (replay.source=cdp): the governed no-bronze replay path from
// relay #74 / program packet V1-08. A bounded, explicit ledger range is read
// directly from the public Stellar ledger datastore (S3) through the pinned
// SDK's buffered storage backend, and every decoded LedgerCloseMeta enters the
// EXISTING ordered fold seam (decodeAhead -> processBundlePre) — no NATS, no
// ingest envelope, no bronze repository, no raw_* table.
//
// Equivalence with the bronze path is structural, not asserted: this loop only
// replaces WHERE the raw meta bytes come from. Decode (raw-meta contract
// events, contract-data changes, discovery scan) runs through s.decoder() —
// the same function bronze replay uses — and every stateful action stays on
// the single ordered fold thread via s.preHandler(). The one deliberate cost
// is a marshal/unmarshal round-trip per ledger (the backend yields a decoded
// LedgerCloseMeta; the shared decode consumes raw meta bytes), accepted so
// there is exactly one decode path for both sources.
//
// Hard-error contract (V1-08 D-05/D-07): a missing object, a decoded sequence
// that differs from the requested sequence, a source that ends before the
// pinned end ledger, a decode failure, or cancellation all fail the run at the
// owed ledger — none of them may degrade to a clean completion.

import (
	"context"
	"fmt"
	"io"
	"time"

	stellar_ingest "github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/support/datastore"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
)

// cdpStallThreshold classifies one GetLedger call as a source stall: with the
// backend's fetch-ahead buffer warm, a per-ledger read slower than this means
// the fold thread starved on the source. The <5%-of-wall-time stall gate
// itself is a Task 2 measurement; this counter is its raw material.
const cdpStallThreshold = 10 * time.Second

// CDPBackend is the slice of the SDK buffered storage backend the replay loop
// uses. Tests inject a fake serving canned metas.
type CDPBackend interface {
	PrepareRange(ctx context.Context, r ledgerbackend.Range) error
	GetLedger(ctx context.Context, sequence uint32) (xdr.LedgerCloseMeta, error)
	Close() error
}

// CDPSource bundles the opened backend with the RESOLVED datastore schema
// (read from the bucket's manifest, never hardcoded) and the underlying
// datastore handle so both close on every exit.
type CDPSource struct {
	Backend CDPBackend
	Schema  datastore.DataStoreSchema
	// store is the datastore the backend reads; closed after the backend.
	store io.Closer
}

// Close shuts the backend down first (draining its fetch workers), then the
// datastore — the same close order as the ingest CDP source.
func (s *CDPSource) Close() error {
	var err error
	if s.Backend != nil {
		err = s.Backend.Close()
	}
	if s.store != nil {
		if cerr := s.store.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// openCDPSource is the production source opener: datastore -> manifest/schema
// load -> buffered storage backend, all from the pinned SDK. Any failure
// closes whatever was already opened.
func openCDPSource(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
	dsCfg := cdpDataStoreConfig(cfg)
	ds, err := datastore.NewDataStore(ctx, dsCfg)
	if err != nil {
		return nil, fmt.Errorf("create cdp datastore: %w", err)
	}
	schema, err := datastore.LoadSchema(ctx, ds, dsCfg)
	if err != nil {
		_ = ds.Close()
		return nil, fmt.Errorf("load cdp datastore schema: %w", err)
	}
	backend, err := ledgerbackend.NewBufferedStorageBackend(cdpBufferConfig(cfg, schema.LedgersPerFile), ds, schema)
	if err != nil {
		_ = ds.Close()
		return nil, fmt.Errorf("create cdp buffered backend: %w", err)
	}
	return &CDPSource{Backend: backend, Schema: schema, store: ds}, nil
}

// cdpDataStoreConfig maps replay.cdp onto the SDK datastore config. Bucket and
// region default (in config applyRelayDefaults) to the public pubnet lake; the
// schema fields stay zero unless explicitly overridden so LoadSchema resolves
// the object layout from the bucket's own manifest.
func cdpDataStoreConfig(cfg *config.RelayConfig) datastore.DataStoreConfig {
	c := cfg.Replay.CDP
	params := map[string]string{}
	switch c.DatastoreType {
	case "S3":
		params["destination_bucket_path"] = c.DestinationBucketPath
		params["region"] = c.Region
		if endpoint := c.EndpointURL; endpoint != "" {
			params["endpoint_url"] = endpoint
		}
	case "Filesystem":
		params["destination_path"] = c.DestinationPath
	}
	return datastore.DataStoreConfig{
		Type:              c.DatastoreType,
		Params:            params,
		NetworkPassphrase: cfg.NetworkPassphrase,
		Compression:       c.Compression,
		Schema: datastore.DataStoreSchema{
			LedgersPerFile:    c.LedgersPerBatch,
			FilesPerPartition: c.BatchesPerPartition,
		},
	}
}

// cdpBufferConfig maps replay.cdp onto the SDK buffer config over the SDK
// defaults for the resolved schema. Zero-valued settings keep the SDK default;
// an unset num_workers is clamped to buffer_size (the ingest CDP source's
// convention, so the two services tune identically).
func cdpBufferConfig(cfg *config.RelayConfig, ledgersPerFile uint32) ledgerbackend.BufferedStorageBackendConfig {
	c := cfg.Replay.CDP
	buf := stellar_ingest.DefaultBufferedStorageBackendConfig(ledgersPerFile)
	if c.BufferSize > 0 {
		buf.BufferSize = c.BufferSize
	}
	if c.NumWorkers > 0 {
		buf.NumWorkers = c.NumWorkers
	} else if buf.NumWorkers > buf.BufferSize {
		buf.NumWorkers = buf.BufferSize
	}
	if c.RetryLimit > 0 {
		buf.RetryLimit = c.RetryLimit
	}
	if c.RetryWait > 0 {
		buf.RetryWait = c.RetryWait
	}
	return buf
}

// cdpSourceOpener resolves the source constructor (see Service.OpenCDPSource).
func (s *Service) cdpSourceOpener() func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
	if s.OpenCDPSource != nil {
		return s.OpenCDPSource
	}
	return openCDPSource
}

// runReplayCDP is the replay loop for replay.source=cdp. It mirrors runReplay's
// range/resume semantics minus every bronze dependency: the end ledger is
// always explicit, LatestRawLedger is never called, and bronze coverage
// refresh/watch is replaced by CDP source counters.
func (s *Service) runReplayCDP(ctx context.Context) error {
	startLedger, endLedger, err := s.resolveCDPRange(ctx)
	if err != nil {
		return err
	}
	if endLedger < startLedger {
		s.Logger.Info("cdp replay range already complete", "start", startLedger, "end", endLedger)
		return nil
	}

	src, err := s.cdpSourceOpener()(ctx, s.Config)
	if err != nil {
		return err
	}
	defer func() {
		if err := src.Close(); err != nil {
			s.Logger.Warn("close cdp source", "error", err)
		}
	}()

	s.Health.Update(func(h *observability.HealthState) {
		h.SourcePhase = "replay_cdp"
		h.ResolvedSourceType = "cdp"
		h.SpanStartLedger = startLedger
	})
	s.Metrics.CDPEndLedger.Set(float64(endLedger))
	s.Logger.Info("starting cdp replay",
		"start_ledger", startLedger, "end_ledger", endLedger,
		"cursor", s.Config.Cursor.Name,
		"datastore_type", s.Config.Replay.CDP.DatastoreType,
		"destination_bucket_path", s.Config.Replay.CDP.DestinationBucketPath,
		"region", s.Config.Replay.CDP.Region,
		"ledgers_per_file", src.Schema.LedgersPerFile,
		"files_per_partition", src.Schema.FilesPerPartition,
		"file_extension", src.Schema.FileExtension,
		"prepare_chunk_ledgers", s.Config.Replay.CDP.PrepareChunkLedgers)

	chunk := int64(s.Config.Replay.CDP.PrepareChunkLedgers)
	preparedEnd := int64(-1)
	for next := startLedger; next <= endLedger; next++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("cdp replay cancelled at ledger %d: %w", next, err)
		}
		if next > preparedEnd {
			chunkEnd := next + chunk - 1
			if chunkEnd > endLedger {
				chunkEnd = endLedger
			}
			r := ledgerbackend.BoundedRange(uint32(next), uint32(chunkEnd))
			if err := src.Backend.PrepareRange(ctx, r); err != nil {
				return fmt.Errorf("prepare cdp ledger range %s: %w", r.String(), err)
			}
			preparedEnd = chunkEnd
			s.Metrics.CDPPrepareRanges.Inc()
		}

		fetchStart := time.Now()
		meta, err := src.Backend.GetLedger(ctx, uint32(next))
		if err != nil {
			return fmt.Errorf("get cdp ledger %d: %w", next, err)
		}
		fetchDuration := time.Since(fetchStart)
		s.Metrics.CDPFetchHistogram.Observe(fetchDuration.Seconds())
		if fetchDuration > cdpStallThreshold {
			s.Metrics.CDPStalledFetches.Inc()
			s.Logger.Warn("cdp source stall", "ledger", next, "duration", fetchDuration)
		}
		if got := int64(meta.LedgerSequence()); got != next {
			return fmt.Errorf("cdp ledger sequence mismatch: requested ledger %d decoded to %d", next, got)
		}
		raw, err := meta.MarshalBinary()
		if err != nil {
			return fmt.Errorf("marshal cdp ledger %d close meta: %w", next, err)
		}
		bundle := &db.RawLedgerBundle{
			LedgerSeq:  next,
			CloseTime:  time.Unix(meta.LedgerCloseTime(), 0).UTC(),
			SourceName: "cdp",
			RawMeta:    raw,
		}
		// The shared decode path: raw-meta contract events (event_source
		// raw_meta is config-enforced for CDP), contract-data changes, and the
		// discovery scan — identical inputs to what bronze replay derives.
		pre, err := s.decoder()(bundle)
		if err != nil {
			return fmt.Errorf("decode cdp ledger %d: %w", next, err)
		}
		// The ordered fold seam: discovery application, ownership filter,
		// fold, emission, gold persistence, cursor advance, checkpointing —
		// all single-threaded, all unchanged from the bronze source.
		if err := s.preHandler()(ctx, bundle, pre); err != nil {
			return err
		}
		s.Metrics.CDPLedgersFetched.Inc()
		s.Metrics.ReplayLag.Set(float64(endLedger - next))
	}
	// Commit the final (possibly short) persist batch so the run's end cursor
	// is durable before replay reports done — same contract as runReplay.
	if s.ActivityManifestMode {
		return nil
	}
	return s.flushPersist(ctx)
}

// resolveCDPRange fixes the replay window. A nonzero start_ledger is a first
// run and never resumes from gold (it reads only the version-hold rows it may
// resolve). A zero start_ledger is resume-only: the named
// gold cursor must exist, the latest complete checkpoint at/before it is
// restored, and the source reopens at checkpoint+1 — never re-fetching or
// re-folding committed ledgers, and never resolving an end from bronze or a
// moving tip. No cursor at all is a hard error, not a silent floor start.
func (s *Service) resolveCDPRange(ctx context.Context) (int64, int64, error) {
	endLedger := s.Config.Replay.EndLedger
	if endLedger <= 0 {
		return 0, 0, fmt.Errorf("cdp replay requires an explicit replay.end_ledger: the end never resolves from bronze or a moving tip")
	}
	startLedger := s.Config.Replay.StartLedger
	if startLedger > 0 {
		// The one gold read of a first run: hold rows a pinned re-fold
		// resolves (see adoptHoldsForPinnedRefold).
		if err := s.adoptHoldsForPinnedRefold(ctx, startLedger); err != nil {
			return 0, 0, err
		}
		return startLedger, endLedger, nil
	}

	cursorStart := s.cursorStartFn
	if cursorStart == nil {
		cursorStart = s.cursorStart
	}
	cursor, found, err := cursorStart(ctx)
	if err != nil {
		return 0, 0, err
	}
	if !found {
		return 0, 0, fmt.Errorf("cdp replay with start_ledger 0 is resume-only and gold cursor %q does not exist: pin an explicit replay.start_ledger for a first run", s.Config.Cursor.Name)
	}

	restore := s.restoreCheckpointFn
	if restore == nil {
		restore = s.restoreFoldCheckpoint
	}
	checkpointLedger, ok, err := restore(ctx, cursor)
	if err != nil {
		return 0, 0, fmt.Errorf("restore fold checkpoint on cdp replay resume: %w", err)
	}
	if ok {
		s.Logger.Info("restored relay fold checkpoint", "checkpoint_ledger", checkpointLedger, "cursor_ledger", cursor, "source", "cdp")
		return checkpointLedger + 1, endLedger, nil
	}

	// No complete checkpoint at/before the cursor: hydrate config-class state
	// and prior position keys from gold before folding the tail — the same
	// resume contract as the bronze path (null-priced re-fold and ghost
	// positions otherwise).
	seed := s.seedResumeStateFn
	if seed == nil {
		seed = func(ctx context.Context, cursor int64) error {
			if err := s.seedConfigState(ctx, cursor); err != nil {
				return fmt.Errorf("seed config state on cdp replay resume: %w", err)
			}
			if err := s.seedPriorPositions(ctx, cursor); err != nil {
				return fmt.Errorf("seed prior positions on cdp replay resume: %w", err)
			}
			if err := s.resumeHeldProtocols(ctx, cursor); err != nil {
				return fmt.Errorf("resume version-held protocols: %w", err)
			}
			return nil
		}
	}
	if err := seed(ctx, cursor); err != nil {
		return 0, 0, err
	}
	return cursor + 1, endLedger, nil
}

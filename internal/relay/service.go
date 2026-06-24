package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/outbox"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

type Service struct {
	Config               *config.RelayConfig
	Repo                 *db.Repository
	Registry             *Registry
	Router               *Router
	Store                *orion.Store
	Metrics              *observability.RelayMetrics
	Health               *observability.HealthState
	Logger               *slog.Logger
	RPCURL               string
	CoverageRefreshEvery time.Duration
}

func (s *Service) Run(ctx context.Context) error {
	if err := s.syncProtocolRegistrations(ctx); err != nil {
		return err
	}
	switch s.Config.Mode {
	case "live":
		return s.runLive(ctx)
	case "replay":
		return s.runReplay(ctx)
	default:
		return fmt.Errorf("unsupported relay mode: %s", s.Config.Mode)
	}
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
	startLedger := s.Config.Replay.StartLedger
	if startLedger <= 0 {
		cursor, found, err := s.cursorStart(ctx)
		if err != nil {
			return err
		}
		if found {
			startLedger = cursor + 1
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
	effectiveEndLedger, ready, checkpoint, err := s.capReplayEndLedgerToBlendState(ctx, startLedger, endLedger)
	if err != nil {
		return err
	}
	if !ready {
		s.Logger.Warn("replay waiting for blend state coverage", "start_ledger", startLedger, "end_ledger", endLedger, "state_checkpoint", checkpoint)
		s.Health.Update(func(h *observability.HealthState) {
			h.SourcePhase = "waiting_for_blend_state_coverage"
			h.LastUpdatedAt = time.Now().UTC()
		})
		return nil
	}
	if effectiveEndLedger < endLedger {
		s.Logger.Warn("capping replay to blend state coverage", "requested_end_ledger", endLedger, "effective_end_ledger", effectiveEndLedger, "state_checkpoint", checkpoint)
		endLedger = effectiveEndLedger
	}

	current := startLedger
	s.Health.Update(func(h *observability.HealthState) {
		h.SpanStartLedger = startLedger
		h.SourcePhase = "replay_backfill"
	})
	s.refreshCoverage(ctx, startLedger)
	go s.watchCoverage(ctx, startLedger)
	s.Logger.Info("starting replay", "start_ledger", startLedger, "end_ledger", endLedger, "batch_size", s.Config.Replay.BatchSize)
	for current <= endLedger {
		bundles, err := s.Repo.ListRawLedgerBundlesWithOptions(ctx, current, endLedger, s.Config.Replay.BatchSize, db.RawLedgerBundleOptions{
			IncludeTransactions: s.Config.Replay.IncludeTransactions,
			IncludeOperations:   s.Config.Replay.IncludeOperations,
		})
		if err != nil {
			return err
		}
		if len(bundles) == 0 {
			break
		}
		for _, bundle := range bundles {
			if err := s.processBundle(ctx, bundle); err != nil {
				if state.IsCoverageUnavailable(err) {
					s.Logger.Warn("replay waiting for blend state coverage", "ledger", bundle.LedgerSeq, "error", err)
					return nil
				}
				return err
			}
			current = bundle.LedgerSeq + 1
			s.Metrics.ReplayLag.Set(float64(endLedger - bundle.LedgerSeq))
			s.refreshCoverage(ctx, current)
		}
		s.Metrics.BatchesProcessed.Inc()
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
	s.Health.Update(func(h *observability.HealthState) {
		h.SpanStartLedger = 1
		h.SourcePhase = "live"
	})
	s.refreshCoverage(ctx, currentCursor)
	go s.watchCoverage(ctx, 1)

	sub, err := wmnats.NewSubscriber(wmnats.SubscriberConfig{
		URL:              s.Config.Queue.NATS.URL,
		QueueGroupPrefix: s.Config.Queue.QueueGroupPrefix,
		SubscribersCount: s.Config.Queue.Subscribers,
		CloseTimeout:     s.Config.Queue.CloseTimeout,
		AckWaitTimeout:   s.Config.Queue.AckWait,
		SubscribeTimeout: 10 * time.Second,
		JetStream: wmnats.JetStreamConfig{
			DurablePrefix: s.Config.Queue.DurablePrefix,
		},
	}, watermill.NewStdLogger(false, false))
	if err != nil {
		return fmt.Errorf("create relay subscriber: %w", err)
	}
	defer sub.Close()

	ledgerSubject := outbox.NATSSubject(s.Config.Queue.NATS.SubjectPrefix, outbox.SubjectLedgerClosed)
	ch, err := sub.Subscribe(ctx, ledgerSubject)
	if err != nil {
		return fmt.Errorf("subscribe ledger topic: %w", err)
	}

	s.Logger.Info("relay live mode started", "subject", ledgerSubject)
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-ch:
			if !ok {
				return nil
			}
			var env outbox.Envelope
			if err := json.Unmarshal(msg.Payload, &env); err != nil {
				s.Metrics.QueueConsumeError.Inc()
				s.Logger.Error("decode live message", "error", err)
				msg.Nack()
				continue
			}
			if env.LedgerSeq <= currentCursor {
				msg.Ack()
				continue
			}
			bundle, err := s.Repo.GetRawLedgerBundle(ctx, env.LedgerSeq)
			if err != nil {
				s.Metrics.QueueConsumeError.Inc()
				s.Logger.Error("fetch raw ledger bundle", "ledger", env.LedgerSeq, "error", err)
				msg.Nack()
				continue
			}
			if err := s.processBundle(ctx, bundle); err != nil {
				if state.IsCoverageUnavailable(err) {
					s.Logger.Warn("blend state coverage not ready for live bundle", "ledger", env.LedgerSeq, "error", err)
					s.Health.Update(func(h *observability.HealthState) {
						h.SourcePhase = "waiting_for_blend_state_coverage"
						h.LastUpdatedAt = time.Now().UTC()
					})
					if !sleepOrDone(ctx, liveCoverageRetryDelay(s.Config.Queue.AckWait)) {
						return nil
					}
				} else {
					s.Metrics.QueueConsumeError.Inc()
					s.Logger.Error("process live bundle", "ledger", env.LedgerSeq, "error", err)
				}
				msg.Nack()
				continue
			}
			msg.Ack()
			currentCursor = env.LedgerSeq
			s.refreshCoverage(ctx, currentCursor)
		}
	}
}

func (s *Service) processBundle(ctx context.Context, bundle *db.RawLedgerBundle) error {
	routed := s.Router.RouteRawContractEvents(bundle)
	writes := make([]orion.AdapterLedgerWrite, 0, len(routed.ByAdapter))
	if err := s.requireBlendStateCoverage(ctx, bundle.LedgerSeq, routed); err != nil {
		return err
	}

	for adapterID, events := range routed.ByAdapter {
		reg, ok := s.Registry.Get(adapterID)
		if !ok {
			continue
		}
		var stateSnapshot *contractsv1.LedgerState
		if reg.BlendState != nil {
			var stateErr error
			stateSnapshot, stateErr = reg.BlendState.ReadLedgerStateForEvents(ctx, bundle.LedgerSeq, events)
			if stateErr != nil {
				s.Metrics.AdapterFailures.WithLabelValues(adapterID).Inc()
				_ = s.Store.MarkAdapterFailure(ctx, adapterID, "v1", reg.ContractsTracked(), bundle.LedgerSeq, fmt.Errorf("read ledger state: %w", stateErr))
				return fmt.Errorf("read state %s ledger %d: %w", adapterID, bundle.LedgerSeq, stateErr)
			}
		}
		output, err := reg.Adapter.Transform(contractsv1.TransformInput{
			LedgerSeq: bundle.LedgerSeq,
			CloseTime: bundle.CloseTime,
			Events:    events,
			State:     stateSnapshot,
		})
		if err != nil {
			s.Metrics.AdapterFailures.WithLabelValues(adapterID).Inc()
			_ = s.Store.MarkAdapterFailure(ctx, adapterID, "v1", reg.ContractsTracked(), bundle.LedgerSeq, err)
			return fmt.Errorf("adapter transform %s ledger %d: %w", adapterID, bundle.LedgerSeq, err)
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
		})
	}

	for _, q := range routed.Quarantine {
		s.Metrics.QuarantineEvents.WithLabelValues(q.AdapterID).Inc()
	}

	if err := s.Store.PersistLedger(
		ctx,
		s.Config.Cursor.Name,
		s.Config.Cursor.Kind,
		bundle.LedgerSeq,
		bundle.CloseTime,
		writes,
		routed.Quarantine,
	); err != nil {
		return err
	}

	s.Metrics.LatestLedger.Set(float64(bundle.LedgerSeq))
	s.Metrics.CursorLedger.Set(float64(bundle.LedgerSeq))
	s.Metrics.ProcessedLedgers.Inc()
	s.Health.Update(func(h *observability.HealthState) {
		h.LatestLedger = bundle.LedgerSeq
		h.LastUpdatedAt = time.Now().UTC()
	})
	return nil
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
	s.Metrics.RawGapLedgers.Set(float64(coverage.RawGapLedgers))
}

func (s *Service) cursorStart(ctx context.Context) (int64, bool, error) {
	var ledger *int64
	err := s.Repo.Pool().QueryRow(ctx, `
		SELECT ledger
		FROM cursors
		WHERE name = $1
	`, s.Config.Cursor.Name).Scan(&ledger)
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

func (s *Service) blendStateCoverageGateEnabled() bool {
	if s == nil || s.Config == nil {
		return false
	}
	blend := s.Config.Registry.Blend
	return blend.Enabled && blend.StateSource == "db" && strings.TrimSpace(blend.StateSyncPipeline) != ""
}

func (s *Service) blendStateCheckpoint(ctx context.Context) (int64, error) {
	var checkpoint int64
	err := s.Repo.Pool().QueryRow(ctx, `
		SELECT COALESCE((SELECT last_ledger
		FROM relay_blend_state_sync_checkpoints
		WHERE pipeline = $1), 0)
	`, s.Config.Registry.Blend.StateSyncPipeline).Scan(&checkpoint)
	if err != nil {
		return 0, fmt.Errorf("read blend state checkpoint %s: %w", s.Config.Registry.Blend.StateSyncPipeline, err)
	}
	return checkpoint, nil
}

func (s *Service) requireBlendStateCoverage(ctx context.Context, ledgerSeq int64, routed *RoutedLedger) error {
	if !s.blendStateCoverageGateEnabled() {
		return nil
	}
	adapterID := s.Config.Registry.Blend.AdapterID
	if adapterID == "" {
		adapterID = "blend"
	}
	if len(routed.ByAdapter[adapterID]) == 0 {
		return nil
	}
	checkpoint, err := s.blendStateCheckpoint(ctx)
	if err != nil {
		return err
	}
	if checkpoint < ledgerSeq {
		return &state.CoverageUnavailableError{
			Table:     "relay_blend_state_sync_checkpoints",
			LedgerSeq: ledgerSeq,
		}
	}
	return nil
}

func (s *Service) capReplayEndLedgerToBlendState(ctx context.Context, startLedger, endLedger int64) (int64, bool, int64, error) {
	if !s.blendStateCoverageGateEnabled() {
		return endLedger, true, 0, nil
	}
	checkpoint, err := s.blendStateCheckpoint(ctx)
	if err != nil {
		return endLedger, false, 0, err
	}
	effectiveEnd, ready := capReplayEndLedgerForCoverage(startLedger, endLedger, checkpoint)
	return effectiveEnd, ready, checkpoint, nil
}

func capReplayEndLedgerForCoverage(startLedger, endLedger, checkpoint int64) (int64, bool) {
	if checkpoint < startLedger {
		return endLedger, false
	}
	if checkpoint < endLedger {
		return checkpoint, true
	}
	return endLedger, true
}

func liveCoverageRetryDelay(ackWait time.Duration) time.Duration {
	delay := 2 * time.Second
	if ackWait > 0 && ackWait/2 < delay {
		delay = ackWait / 2
	}
	if delay <= 0 {
		return time.Second
	}
	return delay
}

func sleepOrDone(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

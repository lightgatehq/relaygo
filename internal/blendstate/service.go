package blendstate

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/observability"
)

type Service struct {
	Config  *config.BlendStateSyncConfig
	Repo    *Repository
	Metrics *observability.BlendStateSyncMetrics
	Health  *observability.HealthState
	Logger  *slog.Logger
}

func (s *Service) Run(ctx context.Context) error {
	if err := s.Repo.ValidateSchema(ctx); err != nil {
		return err
	}

	current, mirror, typedMirror, lastSnapshotLedger, discovered, err := s.startState(ctx)
	if err != nil {
		return err
	}

	endLedger := s.Config.Range.EndLedger
	for {
		if endLedger > 0 && current > endLedger {
			s.Logger.Info("blend state sync range complete", "end_ledger", endLedger)
			return nil
		}

		ledgers, err := s.Repo.ListRawLedgerMeta(ctx, current, endLedger, s.Config.Sync.BatchSize)
		if err != nil {
			return err
		}
		if len(ledgers) == 0 {
			latest, found, err := s.Repo.LatestRawLedger(ctx)
			if err != nil {
				return err
			}
			if found {
				s.Metrics.RawLedgersPending.Set(float64(latest - current + 1))
				if endLedger > 0 && latest >= current {
					s.Logger.Warn("state-sync waiting for raw ledger coverage", "expected_ledger", current, "latest_raw_ledger", latest)
				}
			}
			if err := sleepContext(ctx, s.Config.Sync.PollInterval); err != nil {
				return nil
			}
			continue
		}

		for _, ledger := range ledgers {
			if ledger.LedgerSeq != current {
				s.Logger.Warn("state-sync waiting for raw ledger gap to fill", "expected_ledger", current, "next_raw_ledger", ledger.LedgerSeq)
				if err := sleepContext(ctx, s.Config.Sync.PollInterval); err != nil {
					return nil
				}
				break
			}
			nextMirror, nextTypedMirror, nextDiscovered, snapshotLedger, err := s.processLedger(ctx, mirror, typedMirror, discovered, ledger, lastSnapshotLedger)
			if err != nil {
				s.Metrics.Failures.Inc()
				s.Repo.RecordFailure(ctx, s.Config.Pipeline, ledger.LedgerSeq, err)
				return err
			}
			mirror = nextMirror
			typedMirror = nextTypedMirror
			discovered = nextDiscovered
			if snapshotLedger > 0 {
				lastSnapshotLedger = snapshotLedger
				s.Metrics.SnapshotsWritten.Inc()
			}
			current = ledger.LedgerSeq + 1
		}
	}
}

func (s *Service) Validate(ctx context.Context) error {
	return s.Repo.ValidateSchema(ctx)
}

func (s *Service) startState(ctx context.Context) (int64, *Mirror, *TypedMirror, int64, map[string]DiscoveredContract, error) {
	startLedger := s.Config.Range.StartLedger
	lastSnapshotLedger := int64(0)
	if cp, found, err := s.Repo.GetCheckpoint(ctx, s.Config.Pipeline); err != nil {
		return 0, nil, nil, 0, nil, err
	} else if found {
		if cp.LastLedger+1 > startLedger {
			startLedger = cp.LastLedger + 1
		}
		lastSnapshotLedger = cp.LastSnapshotLedger
	}

	if startLedger <= 0 && s.Config.Sync.ForwardOnly {
		latest, found, err := s.Repo.LatestRawLedger(ctx)
		if err != nil {
			return 0, nil, nil, 0, nil, err
		}
		if found {
			startLedger = latest + 1
		} else {
			startLedger = 1
		}
	}
	if startLedger <= 0 {
		return 0, nil, nil, 0, nil, fmt.Errorf("state-sync start ledger is not configured")
	}

	discovered := make(map[string]DiscoveredContract)
	MergeDiscoveredContracts(discovered, SeedDiscoveredContracts(s.Config.Discovery, startLedger))
	persistedDiscovered, err := s.Repo.LoadDiscoveredContracts(ctx)
	if err != nil {
		return 0, nil, nil, 0, nil, err
	}
	MergeDiscoveredContracts(discovered, persistedDiscovered)
	entries, err := s.Repo.LoadRelevantLiveContractData(ctx, DiscoveredContractIDs(discovered))
	if err != nil {
		return 0, nil, nil, 0, nil, err
	}
	mirror := LoadMirror(entries)
	typedMirror := NewTypedMirror()
	initialTyped := typedMirror.Apply(entries, startLedger)
	if err := s.Repo.UpsertTypedState(ctx, startLedger-1, initialTyped); err != nil {
		return 0, nil, nil, 0, nil, err
	}
	initialDiscovered := DiscoverContractsFromMirror(mirror, s.Config.Discovery, startLedger)
	MergeDiscoveredContracts(discovered, initialDiscovered)
	if err := s.Repo.UpsertDiscoveredContracts(ctx, initialDiscovered); err != nil {
		return 0, nil, nil, 0, nil, err
	}
	bootstrappedChanges, err := BootstrapStaticContractData(ctx, s.Config.Network.RPCURL, mirror, discovered)
	if err != nil {
		return 0, nil, nil, 0, nil, err
	}
	if len(bootstrappedChanges) > 0 {
		bootstrappedChanges = FilterRelevantChanges(bootstrappedChanges, discovered, s.Config.Discovery)
		mirror.Apply(bootstrappedChanges)
		typed := typedMirror.Apply(bootstrappedChanges, startLedger)
		if err := s.Repo.UpsertContractDataEntries(ctx, bootstrappedChanges, startLedger); err != nil {
			return 0, nil, nil, 0, nil, err
		}
		if err := s.Repo.UpsertTypedState(ctx, startLedger-1, typed); err != nil {
			return 0, nil, nil, 0, nil, err
		}
		bootstrappedDiscovered := DiscoverContractsFromMirror(mirror, s.Config.Discovery, startLedger)
		changedDiscovered := MergeDiscoveredContracts(discovered, bootstrappedDiscovered)
		if err := s.Repo.UpsertDiscoveredContracts(ctx, changedDiscovered); err != nil {
			return 0, nil, nil, 0, nil, err
		}
	}
	s.Metrics.ContractDataLive.Set(float64(mirror.LiveCount()))
	s.Logger.Info("blend state sync starting",
		"pipeline", s.Config.Pipeline,
		"start_ledger", startLedger,
		"end_ledger", s.Config.Range.EndLedger,
		"live_contract_data_entries", mirror.LiveCount(),
		"bootstrapped_contract_data_entries", len(bootstrappedChanges),
		"last_snapshot_ledger", lastSnapshotLedger,
	)
	return startLedger, mirror, typedMirror, lastSnapshotLedger, discovered, nil
}

func (s *Service) processLedger(ctx context.Context, mirror *Mirror, typedMirror *TypedMirror, discovered map[string]DiscoveredContract, ledger RawLedgerMeta, lastSnapshotLedger int64) (*Mirror, *TypedMirror, map[string]DiscoveredContract, int64, error) {
	if len(ledger.RawMeta) == 0 {
		return nil, nil, nil, 0, fmt.Errorf("raw ledger %d has empty raw_meta", ledger.LedgerSeq)
	}

	stageStart := time.Now()
	changes, err := ExtractContractDataChanges(s.Config.Network.Passphrase, ledger.RawMeta)
	s.observeStage("extract", stageStart)
	if err != nil {
		return nil, nil, nil, 0, fmt.Errorf("extract contract-data changes from ledger %d: %w", ledger.LedgerSeq, err)
	}
	stageStart = time.Now()
	discoveryUpdates := DiscoverContractsFromChanges(changes, s.Config.Discovery, ledger.LedgerSeq)
	changedDiscovered := MergeDiscoveredContracts(discovered, discoveryUpdates)
	relevantChanges := FilterRelevantChanges(changes, discovered, s.Config.Discovery)
	s.observeStage("classify", stageStart)

	nextMirror := mirror
	if !s.Config.Sync.MutateMirrorInPlace {
		nextMirror = mirror.Clone()
	}
	stageStart = time.Now()
	nextMirror.Apply(relevantChanges)
	typedChanges := typedMirror.Apply(relevantChanges, ledger.LedgerSeq)
	s.observeStage("apply", stageStart)

	periodicSnapshot := s.Config.Sync.SnapshotIntervalLedgers > 0 &&
		(lastSnapshotLedger == 0 || ledger.LedgerSeq-lastSnapshotLedger >= s.Config.Sync.SnapshotIntervalLedgers)
	endLedgerSnapshot := s.Config.Sync.SnapshotEndLedger &&
		s.Config.Range.EndLedger > 0 && ledger.LedgerSeq == s.Config.Range.EndLedger
	hasBlendActivity := false
	if !periodicSnapshot && !endLedgerSnapshot && !s.Config.Sync.SkipActivitySnapshots {
		var err error
		hasBlendActivity, err = s.Repo.LedgerHasBlendActivity(ctx, ledger.LedgerSeq, DiscoveredContractIDs(discovered))
		if err != nil {
			return nil, nil, nil, 0, err
		}
	}

	var snapshotLedger int64
	var snapshotStatePtr *contractsv1.LedgerState
	if s.Config.Sync.WriteDenseSnapshots && (hasBlendActivity || periodicSnapshot || endLedgerSnapshot) {
		stageStart = time.Now()
		state := typedMirror.BuildLedgerState()
		EnrichLedgerStatePoolWasmHashes(&state, s.Config.Discovery.V2WasmHashes)
		snapshotStatePtr = &state
		snapshotLedger = ledger.LedgerSeq
		s.observeStage("snapshot", stageStart)
	}

	stageStart = time.Now()
	if err := s.Repo.PersistLedger(ctx, s.Config.Pipeline, ledger, relevantChanges, changedDiscovered, typedChanges, snapshotStatePtr); err != nil {
		return nil, nil, nil, 0, err
	}
	s.observeStage("persist", stageStart)

	s.Metrics.LatestLedger.Set(float64(ledger.LedgerSeq))
	s.Metrics.ProcessedLedgers.Inc()
	s.Metrics.ContractDataChanges.Add(float64(len(relevantChanges)))
	s.Metrics.RelevantChanges.Add(float64(len(relevantChanges)))
	if dropped := len(changes) - len(relevantChanges); dropped > 0 {
		s.Metrics.DroppedChanges.Add(float64(dropped))
	}
	s.Metrics.ContractDataLive.Set(float64(nextMirror.LiveCount()))
	s.Health.Update(func(h *observability.HealthState) {
		h.LatestLedger = ledger.LedgerSeq
		h.LastUpdatedAt = time.Now().UTC()
	})
	return nextMirror, typedMirror, discovered, snapshotLedger, nil
}

func (s *Service) observeStage(stage string, start time.Time) {
	if s == nil || s.Metrics == nil || s.Metrics.StageDuration == nil {
		return
	}
	s.Metrics.StageDuration.WithLabelValues(stage).Observe(time.Since(start).Seconds())
}

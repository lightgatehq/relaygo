package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
)

func validateContiguousBundles(bundles []*db.RawLedgerBundle, expected int64) error {
	for _, bundle := range bundles {
		if bundle == nil {
			return fmt.Errorf("bronze bundle at expected ledger %d is nil", expected)
		}
		if bundle.LedgerSeq != expected {
			return fmt.Errorf("bronze ledger gap or out-of-order row: got %d, want %d", bundle.LedgerSeq, expected)
		}
		expected++
	}
	return nil
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Service) readContiguousBatch(ctx context.Context, fromLedger, toLedger int64, waitForBronze bool) ([]*db.RawLedgerBundle, error) {
	for {
		if waitForBronze {
			found, verified, err := s.Repo.CatchupChunkState(ctx, fromLedger)
			if err != nil {
				return nil, err
			}
			if found && !verified {
				if err := sleepContext(ctx, s.Config.Replay.WaitPollInterval); err != nil {
					return nil, err
				}
				continue
			}
		}
		bundles, err := s.Repo.ListRawLedgerBundlesWithOptions(ctx, fromLedger, toLedger, s.Config.Replay.BatchSize, db.RawLedgerBundleOptions{
			IncludeTransactions:   s.Config.Replay.IncludeTransactions,
			IncludeOperations:     s.Config.Replay.IncludeOperations,
			IncludeContractEvents: !s.usesRawMetaEvents(),
		})
		if err != nil {
			return nil, err
		}
		if len(bundles) > 0 {
			expected := fromLedger
			for i, bundle := range bundles {
				if bundle != nil && bundle.LedgerSeq == expected {
					expected++
					continue
				}
				if waitForBronze {
					found, verified, stateErr := s.Repo.CatchupChunkState(ctx, expected)
					if stateErr != nil {
						return nil, stateErr
					}
					if found && !verified {
						if i > 0 {
							return bundles[:i], nil
						}
						if err := sleepContext(ctx, s.Config.Replay.WaitPollInterval); err != nil {
							return nil, err
						}
						break
					}
				}
				if err := validateContiguousBundles(bundles[i:i+1], expected); err != nil {
					return nil, err
				}
			}
			if expected != fromLedger {
				return bundles, nil
			}
			continue
		}

		latest, found, err := s.Repo.LatestRawLedger(ctx)
		if err != nil {
			return nil, err
		}
		if !waitForBronze {
			return nil, fmt.Errorf("required bronze ledger %d is not available", fromLedger)
		}
		chunkFound, verified, stateErr := s.Repo.CatchupChunkState(ctx, fromLedger)
		if stateErr != nil {
			return nil, stateErr
		}
		if verified {
			return nil, fmt.Errorf("verified bronze chunk is missing required ledger %d", fromLedger)
		}
		if !chunkFound && found && latest >= fromLedger {
			return nil, fmt.Errorf("bronze ledger %d is missing while later ledger %d exists and no pending catch-up chunk covers it", fromLedger, latest)
		}
		if s.Health != nil {
			s.Health.Update(func(h *observability.HealthState) {
				h.SourcePhase = "waiting_for_bronze"
			})
		}
		if err := sleepContext(ctx, s.Config.Replay.WaitPollInterval); err != nil {
			return nil, err
		}
	}
}

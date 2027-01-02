package relay

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// foldStateSchemaVersion 2: the state carries the verified contract builds
// (LedgerState.Builds). A version-1 checkpoint has none, so every write after
// restoring it would refuse as a missing build: it is not resumable.
const foldStateSchemaVersion = 2

// RelayStateConfigFingerprint hashes the config identity a fold checkpoint
// depends on — schema version, network passphrase, and the registry block.
// A checkpoint written under a different fingerprint must not be resumed:
// same bronze plus different registry means different folded state.
// Emission and storage knobs are deliberately excluded; they change how
// gold is written, not what the folded state is.
func RelayStateConfigFingerprint(cfg *config.RelayConfig) (string, error) {
	identity := struct {
		SchemaVersion     int                        `json:"schema_version"`
		NetworkPassphrase string                     `json:"network_passphrase"`
		Registry          config.RelayRegistryConfig `json:"registry"`
	}{
		SchemaVersion:     foldStateSchemaVersion,
		NetworkPassphrase: cfg.NetworkPassphrase,
		Registry:          cfg.Registry,
	}
	b, err := json.Marshal(identity)
	if err != nil {
		return "", fmt.Errorf("marshal relay state identity: %w", err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

func encodeLedgerState(adapterID string, ledgerSeq int64, fingerprint string, state *bindings.LedgerState) (orion.FoldCheckpoint, error) {
	if state == nil {
		state = &bindings.LedgerState{}
	}
	b, err := json.Marshal(state)
	if err != nil {
		return orion.FoldCheckpoint{}, fmt.Errorf("marshal fold state %s: %w", adapterID, err)
	}
	return orion.FoldCheckpoint{
		AdapterID:         adapterID,
		LedgerSeq:         ledgerSeq,
		StateVersion:      foldStateSchemaVersion,
		ConfigFingerprint: fingerprint,
		StateJSON:         b,
		StateChecksum:     fmt.Sprintf("%x", sha256.Sum256(b)),
	}, nil
}

func decodeLedgerState(checkpoint orion.LoadedFoldCheckpoint, fingerprint string) (*bindings.LedgerState, error) {
	if checkpoint.StateVersion != foldStateSchemaVersion {
		return nil, fmt.Errorf("checkpoint %s/%d state version %d is incompatible with %d", checkpoint.AdapterID, checkpoint.LedgerSeq, checkpoint.StateVersion, foldStateSchemaVersion)
	}
	if checkpoint.ConfigFingerprint != fingerprint {
		return nil, fmt.Errorf("checkpoint %s/%d configuration fingerprint mismatch", checkpoint.AdapterID, checkpoint.LedgerSeq)
	}
	checksum := fmt.Sprintf("%x", sha256.Sum256(checkpoint.StateJSON))
	if checksum != checkpoint.StateChecksum {
		return nil, fmt.Errorf("checkpoint %s/%d checksum mismatch", checkpoint.AdapterID, checkpoint.LedgerSeq)
	}
	var state bindings.LedgerState
	if err := json.Unmarshal(checkpoint.StateJSON, &state); err != nil {
		return nil, fmt.Errorf("decode checkpoint %s/%d: %w", checkpoint.AdapterID, checkpoint.LedgerSeq, err)
	}
	return &state, nil
}

func (s *Service) buildFoldCheckpoints(ledgerSeq int64) ([]orion.FoldCheckpoint, error) {
	fingerprint, err := RelayStateConfigFingerprint(s.Config)
	if err != nil {
		return nil, err
	}
	var checkpoints []orion.FoldCheckpoint
	for _, reg := range s.Registry.All() {
		if reg.Projector == nil {
			continue
		}
		checkpoint, err := encodeLedgerState(reg.AdapterID, ledgerSeq, fingerprint, reg.priorState)
		if err != nil {
			return nil, err
		}
		checkpoints = append(checkpoints, checkpoint)
	}
	return checkpoints, nil
}

func (s *Service) restoreFoldCheckpoint(ctx context.Context, atOrBefore int64) (int64, bool, error) {
	return s.restoreFoldCheckpointNamed(ctx, s.Config.Cursor.Name, atOrBefore)
}

// restoreFoldCheckpointNamed is restoreFoldCheckpoint with the checkpoint
// cursor name explicit: a chunk child restores under the PARENT's cursor name
// (the sprint wrote the lattice there) while folding under its own chunk
// cursor. Everything else — fingerprint, atomicity, and adapter-set
// completeness checks — is identical.
func (s *Service) restoreFoldCheckpointNamed(ctx context.Context, cursorName string, atOrBefore int64) (int64, bool, error) {
	fingerprint, err := RelayStateConfigFingerprint(s.Config)
	if err != nil {
		return 0, false, err
	}
	load := s.loadFoldCheckpointsFn
	if load == nil {
		load = s.Store.LoadLatestFoldCheckpoints
	}
	checkpoints, err := load(ctx, cursorName, atOrBefore)
	if err != nil {
		return 0, false, err
	}
	if len(checkpoints) == 0 {
		return 0, false, nil
	}
	expected := map[string]*AdapterRegistration{}
	for _, reg := range s.Registry.All() {
		if reg.Projector != nil {
			expected[reg.AdapterID] = reg
		}
	}
	if len(checkpoints) != len(expected) {
		return 0, false, fmt.Errorf("latest fold checkpoint at ledger %d is incomplete: got %d adapters, want %d", checkpoints[0].LedgerSeq, len(checkpoints), len(expected))
	}
	ledger := checkpoints[0].LedgerSeq
	for _, checkpoint := range checkpoints {
		reg, ok := expected[checkpoint.AdapterID]
		if !ok {
			return 0, false, fmt.Errorf("checkpoint contains unknown adapter %q", checkpoint.AdapterID)
		}
		if checkpoint.LedgerSeq != ledger {
			return 0, false, fmt.Errorf("checkpoint set is not atomic: ledgers %d and %d", ledger, checkpoint.LedgerSeq)
		}
		state, err := decodeLedgerState(checkpoint, fingerprint)
		if err != nil {
			return 0, false, err
		}
		delete(expected, checkpoint.AdapterID)
		// A restored accumulator carries the builds it was folded with; they
		// pass the same version gate as a gold hydrate. A refusal holds the
		// protocol from the ledger after the checkpoint.
		registerStateAssets(reg, state)
		if reg.Versions != nil {
			// The checkpoint's builds are trusted on the same terms as stored
			// builds: only when an enforcing relay folded through its ledger
			// (a checkpoint written by a non-enforcing image carries none).
			// Otherwise every watched contract is read again at the ledger.
			stored, err := s.storedBuildsAsOf(ctx, reg.Versions.Protocol(), nil, ledger)
			if err != nil {
				return 0, false, fmt.Errorf("hydrate verified builds %s: %w", reg.AdapterID, err)
			}
			if stored == nil {
				stored = versions.Builds{}
			}
			for id, b := range state.Builds {
				stored[id] = b
			}
			marker, found, err := s.buildsVerifiedThrough(ctx)
			if err != nil {
				return 0, false, fmt.Errorf("read builds marker: %w", err)
			}
			builds, recs, report, err := s.verifyBuildsAt(ctx, reg, state, stored, ledger, found && marker >= ledger, marker)
			if err != nil {
				return 0, false, err
			}
			state.Builds = builds
			reg.startBuildRecords = recs
			s.logBuildReport(report)
			// A checkpoint behind the resume point is folded forward again
			// over (ledger, atOrBefore]: the exclusions recorded there stay
			// in force (a re-fold from an older checkpoint is not a pinned
			// re-fold and readmits nothing).
			if atOrBefore > ledger {
				later, err := s.storedExclusionsAsOf(ctx, reg.Versions.Protocol(), nil, atOrBefore)
				if err != nil {
					return 0, false, fmt.Errorf("hydrate excluded contracts %s: %w", reg.AdapterID, err)
				}
				for id, r := range later {
					if _, ok := state.Excluded[id]; ok {
						continue
					}
					if state.Excluded == nil {
						state.Excluded = map[string]string{}
					}
					state.Excluded[id] = r
				}
				s.announceExclusions(reg, later)
			}
			excludedState, exclRecs, err := s.excludeRefusedAtRestore(ctx, reg, state, ledger)
			state = excludedState
			reg.startBuildRecords = append(reg.startBuildRecords, exclRecs...)
			if err != nil {
				refused, ok := asRefusal(err)
				if !ok {
					return 0, false, fmt.Errorf("check checkpoint versions %s: %w", reg.AdapterID, err)
				}
				holdAt, err := s.restoreHoldLedger(ctx, reg, ledger)
				if err != nil {
					return 0, false, err
				}
				if err := s.holdRegistration(ctx, reg, refused, holdAt, time.Time{}, time.Time{}); err != nil {
					return 0, false, err
				}
				continue
			}
			if held, err := s.holdConfiguredExcluded(ctx, reg, state.Excluded, ledger); err != nil {
				return 0, false, err
			} else if held {
				continue
			}
			if held, err := s.holdRollbackRows(ctx, reg, ledger); err != nil {
				return 0, false, err
			} else if held {
				continue
			}
		}
		reg.priorState = state
		// Seed the tombstone diff's prior-keys cache from the restored
		// accumulator — the one-time O(users) conversion that keeps the diff
		// basis exactly where previousState.Users used to leave it after a
		// restore (issue #66 Tier 2). Without this, the first dirty ledger
		// after a checkpoint restore would miss the cache and (in from-floor
		// chunks, where the gold fallback is disarmed) silently skip closes.
		reg.priorKeysByPair = priorKeysFromUsers(state.Users)
	}
	if len(expected) != 0 {
		return 0, false, fmt.Errorf("checkpoint set is missing %d registered adapters", len(expected))
	}
	return ledger, true, nil
}

func (s *Service) shouldCheckpoint(ledgerSeq, replayEnd int64) bool {
	if s.Config == nil || s.Registry == nil {
		return false
	}
	if s.Config.Mode != "replay" {
		return false
	}
	if replayEnd > 0 && ledgerSeq == replayEnd {
		return true
	}
	interval := s.Config.Replay.CheckpointIntervalLedgers
	if interval <= 0 {
		return false
	}
	anchor := s.Config.Replay.StartLedger
	if anchor <= 0 {
		anchor = s.Config.Registry.Blend.MinDeployLedgerPin()
	}
	return anchor > 0 && ledgerSeq >= anchor && (ledgerSeq-anchor+1)%interval == 0
}

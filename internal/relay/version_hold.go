package relay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lightgatehq/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/observability"
)

// Contract-version holds.
//
// Every protocol's projector runs its version gate on each ledger before the
// adapter decodes anything (state.Projector). When the gate refuses — a watched
// contract created with, or upgraded to, a build that is not on the checked-in
// allow-list for its role, or a build that cannot be identified — the protocol
// is HELD at that ledger:
//
//   - nothing of the protocol folds or is written from the refused ledger on:
//     no state, config records, discoveries, activities or snapshots;
//   - its adapter_health row reads degraded with the refusal (protocol,
//     contract, role, hash, ledger), the health endpoint lists it under
//     version_refusals and the lightgate_relay_contract_version_refused gauge
//     is 1;
//   - its own frontier — the last ledger it folded healthily — is committed
//     as a cursor row named <cursor>:version_hold:<adapter>. The relay's main
//     cursor keeps advancing for the protocols that are healthy (gold rows
//     can never sit ahead of the cursor that committed them), but the held
//     protocol's frontier does not move past the refusal;
//   - fold checkpoints are not written while any protocol is held: a
//     checkpoint is one atomic set across protocols, and the held protocol's
//     state is not the state at the checkpoint ledger.
//
// The other protocols in the same relay keep folding and writing.
//
// Recovery: approve the build (a reviewed change to the allow-list, then a new
// relay build) and restart. On a resume that hydrates from gold, each
// protocol whose hold frontier is behind the main cursor first catches up on
// its own — folded alone from frontier+1 to the main cursor by a child
// pipeline seeded from gold as of its frontier — and only then rejoins the
// shared fold. A resume that restores a fold checkpoint re-folds every
// protocol from the checkpoint, which already covers the held range. If the
// build is still not approved, the catch-up refuses at the same ledger and
// the protocol stays held.

// versionHold records why and where a protocol is held.
type versionHold struct {
	Ledger  int64
	Refusal *versions.RefusedError
}

// errCatchUpHeld stops a catch-up child whose only protocol was refused.
var errCatchUpHeld = errors.New("catch-up protocol refused")

func holdCursorName(base, adapterID string) string {
	return base + ":version_hold:" + adapterID
}

// holdBaseName is the main cursor name hold frontiers are keyed by; catch-up
// and chunk children inherit their parent's.
func (s *Service) holdBaseName() string {
	if s.holdBase != "" {
		return s.holdBase
	}
	return s.Config.Cursor.Name
}

// anyHeld reports whether any registration is held.
func (s *Service) anyHeld() bool {
	if s.Registry == nil {
		return false
	}
	for _, reg := range s.Registry.All() {
		if reg.hold != nil {
			return true
		}
	}
	return false
}

// HeldRefusals lists the refusals of every held protocol, in registration
// order.
func (s *Service) HeldRefusals() []*versions.RefusedError {
	if s.Registry == nil {
		return nil
	}
	var out []*versions.RefusedError
	for _, reg := range s.Registry.All() {
		if reg.hold != nil {
			out = append(out, reg.hold.Refusal)
		}
	}
	return out
}

// holdRegistration holds one protocol at ledger (the first ledger it may not
// fold). frontierClose is the close time of ledger-1 when known; refusedClose
// is the close time of the refused ledger when known. The frontier row needs a
// close time: the frontier ledger's own (from the fold or bronze) when there is
// one, else the refused ledger's (the first ledger of a run whose predecessor
// is not in bronze, e.g. a lake-sourced replay) — the freshness of the hold
// row only, never of the main cursor.
func (s *Service) holdRegistration(ctx context.Context, reg *AdapterRegistration, refused *versions.RefusedError, ledger int64, frontierClose, refusedClose time.Time) error {
	if reg.hold != nil {
		return nil
	}
	reg.hold = &versionHold{Ledger: ledger, Refusal: refused}
	if s.Logger != nil {
		s.Logger.Error("contract version refused: protocol held; other protocols continue",
			"adapter", reg.AdapterID, "protocol", refused.Protocol, "contract", refused.Contract,
			"role", string(refused.Role), "hash", string(refused.Executable), "ledger", refused.Ledger,
			"reason", string(refused.Reason), "held_from_ledger", ledger)
	}
	if s.Metrics != nil {
		s.Metrics.AdapterFailures.WithLabelValues(reg.AdapterID).Inc()
		s.Metrics.VersionRefused.WithLabelValues(reg.AdapterID).Set(1)
	}
	if s.Health != nil {
		s.Health.Update(func(h *observability.HealthState) {
			if h.VersionRefusals == nil {
				h.VersionRefusals = map[string]string{}
			}
			h.VersionRefusals[reg.ProtocolID] = refused.Error()
		})
	}
	s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), ledger, refused)
	frontier := ledger - 1
	if frontier <= 0 || (s.Store == nil && s.advanceCursor == nil) || s.ActivityManifestMode {
		return nil
	}
	// Commit every ledger already folded before the frontier is recorded, so
	// the frontier never claims a ledger whose rows are still in memory.
	if err := s.flushPersist(ctx); err != nil {
		return err
	}
	if frontierClose.IsZero() && s.Repo != nil {
		if b, err := s.Repo.GetRawLedgerBundle(ctx, frontier); err == nil && b != nil {
			frontierClose = b.CloseTime
		}
	}
	if frontierClose.IsZero() {
		frontierClose = refusedClose
	}
	if frontierClose.IsZero() {
		return fmt.Errorf("hold %s at ledger %d: no close time for frontier ledger %d", reg.AdapterID, ledger, frontier)
	}
	if err := s.cursorAdvancer()(ctx, holdCursorName(s.holdBaseName(), reg.AdapterID), s.Config.Cursor.Kind, frontier, frontierClose); err != nil {
		return fmt.Errorf("record version hold frontier %s at ledger %d: %w", reg.AdapterID, frontier, err)
	}
	f := frontier
	reg.holdFrontier = &f
	return nil
}

// asRefusal unwraps a contract-version refusal.
func asRefusal(err error) (*versions.RefusedError, bool) {
	var refused *versions.RefusedError
	if errors.As(err, &refused) {
		return refused, true
	}
	return nil, false
}

// advanceResolvedHoldFrontiers moves a recovered protocol's persisted hold
// frontier up with the main cursor, so a later resume does not catch it up
// over ledgers it has already folded.
func (s *Service) advanceResolvedHoldFrontiers(ctx context.Context, cursor int64, closeTime time.Time) error {
	if s.Registry == nil || (s.Store == nil && s.advanceCursor == nil) || closeTime.IsZero() {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.hold != nil || reg.holdFrontier == nil || *reg.holdFrontier >= cursor {
			continue
		}
		if err := s.cursorAdvancer()(ctx, holdCursorName(s.holdBaseName(), reg.AdapterID), s.Config.Cursor.Kind, cursor, closeTime); err != nil {
			return fmt.Errorf("advance resolved version hold %s: %w", reg.AdapterID, err)
		}
		c := cursor
		reg.holdFrontier = &c
	}
	return nil
}

// resumeHeldProtocols runs before the first fold of a resume that hydrated
// from gold at cursor. Each protocol whose persisted hold frontier is behind
// the cursor is caught up alone over (frontier, cursor] and then rejoins; one
// that is refused again stays held.
func (s *Service) resumeHeldProtocols(ctx context.Context, cursor int64) error {
	if s.Registry == nil || s.ActivityManifestMode || s.catchUpFor != "" {
		return nil
	}
	if s.holdFrontierReader == nil && s.Store == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		frontier, found, err := s.holdFrontier(ctx, reg)
		if err != nil {
			return fmt.Errorf("read version hold frontier %s: %w", reg.AdapterID, err)
		}
		if !found {
			continue
		}
		f := frontier
		reg.holdFrontier = &f
		if reg.hold != nil || frontier >= cursor {
			continue
		}
		s.Logger.Info("catching up a protocol held by a contract-version refusal",
			"adapter", reg.AdapterID, "from_ledger", frontier+1, "to_ledger", cursor)
		caught, err := s.catchUp(ctx, reg.AdapterID, frontier, cursor)
		if err != nil {
			return err
		}
		if caught.hold != nil {
			// Still refused: adopt the hold; the main fold skips it.
			reg.hold = caught.hold
			if s.Metrics != nil {
				s.Metrics.VersionRefused.WithLabelValues(reg.AdapterID).Set(1)
			}
			if s.Health != nil {
				s.Health.Update(func(h *observability.HealthState) {
					if h.VersionRefusals == nil {
						h.VersionRefusals = map[string]string{}
					}
					h.VersionRefusals[reg.ProtocolID] = caught.hold.Refusal.Error()
				})
			}
			continue
		}
		c := cursor
		caught.holdFrontier = &c
		s.Registry.replace(caught)
		s.Logger.Info("protocol caught up; rejoining the shared fold", "adapter", reg.AdapterID, "ledger", cursor)
	}
	return nil
}

// catchUp folds one protocol alone over (frontier, cursor] in a child
// pipeline whose cursor is the protocol's hold frontier, seeded from gold as
// of the frontier (the held protocol wrote nothing after it). It returns the
// child's registration: caught up to cursor, or held again.
func (s *Service) catchUp(ctx context.Context, adapterID string, frontier, cursor int64) (*AdapterRegistration, error) {
	if s.RegistryFactory == nil {
		return nil, fmt.Errorf("catch up %s: Service.RegistryFactory is required (wired in the composition root)", adapterID)
	}
	full, err := s.RegistryFactory()
	if err != nil {
		return nil, fmt.Errorf("catch up %s: build registry: %w", adapterID, err)
	}
	only, ok := full.Get(adapterID)
	if !ok {
		return nil, fmt.Errorf("catch up %s: adapter not in registry", adapterID)
	}
	registry := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	registry.add(only)
	cfg := *s.Config
	cfg.Mode = "replay"
	cfg.Replay.StartLedger = frontier + 1
	cfg.Replay.EndLedger = cursor
	cfg.Replay.ParallelChunks = 0
	cfg.Cursor.Name = holdCursorName(s.holdBaseName(), adapterID)
	child := &Service{
		Config:               &cfg,
		changeOnlyFloor:      frontier + 1,
		Repo:                 s.Repo,
		Registry:             registry,
		Router:               NewRouter(registry),
		Store:                s.Store,
		Metrics:              s.Metrics,
		Health:               &observability.HealthState{},
		Logger:               s.Logger.With("catch_up", adapterID),
		RPCURL:               s.RPCURL,
		CoverageRefreshEvery: 24 * time.Hour,
		RegistryFactory:      s.RegistryFactory,
		OpenCDPSource:        s.OpenCDPSource,
		handleBundle:         s.handleBundle,
		handleBundlePre:      s.handleBundlePre,
		decodeLedgerAhead:    s.decodeLedgerAhead,
		persistBatchFn:       s.persistBatchFn,
		advanceCursor:        s.advanceCursor,
		loadConfigFn:         s.loadConfigFn,
		holdBase:             s.holdBaseName(),
		catchUpFor:           adapterID,
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := child.seedDiscoveredContracts(cctx); err != nil {
		return nil, fmt.Errorf("catch up %s: %w", adapterID, err)
	}
	if err := child.seedConfigState(cctx, frontier); err != nil {
		return nil, fmt.Errorf("catch up %s: %w", adapterID, err)
	}
	if only.hold == nil {
		if err := child.seedPriorPositions(cctx, frontier); err != nil {
			return nil, fmt.Errorf("catch up %s: %w", adapterID, err)
		}
		if err := child.runReplay(cctx); err != nil && !errors.Is(err, errCatchUpHeld) {
			return nil, fmt.Errorf("catch up %s over (%d, %d]: %w", adapterID, frontier, cursor, err)
		}
	}
	return only, nil
}

// holdFrontier reads a protocol's persisted hold frontier.
func (s *Service) holdFrontier(ctx context.Context, reg *AdapterRegistration) (int64, bool, error) {
	read := s.holdFrontierReader
	if read == nil {
		if s.Store == nil {
			return 0, false, nil
		}
		read = s.readCursorLedger
	}
	return read(ctx, holdCursorName(s.holdBaseName(), reg.AdapterID))
}

// readCursorLedger reads a cursor row's ledger from gold.
func (s *Service) readCursorLedger(ctx context.Context, name string) (int64, bool, error) {
	return s.cursorLedgerNamed(ctx, name)
}

// bindDiscovered binds factory-discovered contracts — always pools (Blend and
// Aquarius pools, Soroswap pairs) — to the pool role on the protocol's gate.
func bindDiscovered(reg *AdapterRegistration, ids []string) error {
	if reg.Versions == nil {
		return nil
	}
	return reg.Versions.Bind(versions.RolePool, ids...)
}

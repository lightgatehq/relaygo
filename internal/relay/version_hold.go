package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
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
	return orion.HoldCursorName(base, adapterID)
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

// allHeld reports whether every registration that folds state is held: the
// relay then folds nothing, and its main cursor must not advance.
func (s *Service) allHeld() bool {
	if s.Registry == nil {
		return false
	}
	all := s.Registry.All()
	for _, reg := range all {
		// A registration without a projector writes without a gate; it is
		// never held, so the cursor keeps moving for it.
		if reg.Projector == nil || reg.hold == nil {
			return false
		}
	}
	return len(all) > 0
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
//
// The hold is durable before it takes effect: every ledger folded before the
// frontier is committed and the frontier row is written FIRST, and only then
// is the protocol marked held. If either write fails nothing is marked, the
// error stops the fold, and the refused ledger is re-folded (and refused
// again) from the last committed cursor — a transient database error can
// neither lose the hold nor let the main cursor carry the protocol past the
// refusal.
func (s *Service) holdRegistration(ctx context.Context, reg *AdapterRegistration, refused *versions.RefusedError, ledger int64, frontierClose, refusedClose time.Time) error {
	if reg.hold != nil {
		return nil
	}
	if err := s.noTrustStop(refused, "hold"); err != nil {
		return err
	}
	frontier := ledger - 1
	persisted := false
	if frontier > 0 && (s.Store != nil || s.advanceCursor != nil) && !s.ActivityManifestMode {
		// Commit every ledger already folded before the frontier is recorded,
		// so the frontier never claims a ledger whose rows are still in memory.
		if err := s.flushPersist(ctx); err != nil {
			return fmt.Errorf("hold %s at ledger %d: commit folded ledgers: %w", reg.AdapterID, ledger, err)
		}
		if frontierClose.IsZero() && s.Repo != nil {
			if b, err := s.Repo.GetRawLedgerBundle(ctx, frontier); err == nil && b != nil {
				frontierClose = b.CloseTime
			}
		}
		if frontierClose.IsZero() {
			frontierClose = refusedClose
		}
		if frontierClose.IsZero() && s.Store != nil {
			// A hold at start: the frontier is the cursor this run resumed
			// from, whose freshness row carries its close time (production
			// gold has no raw-ledger table to read it from).
			for _, name := range []string{s.holdBaseName(), holdCursorName(s.holdBaseName(), reg.AdapterID)} {
				if at, ok, err := s.Store.IndexedCloseTime(ctx, name, frontier); err == nil && ok {
					frontierClose = at
					break
				}
			}
		}
		if frontierClose.IsZero() {
			// Still unknown: the hold is recorded anyway, its freshness at the
			// epoch (as stale as it gets), rather than failing the whole
			// relay. The close time only dates the held protocol's freshness.
			frontierClose = time.Unix(0, 0).UTC()
			if s.Logger != nil {
				s.Logger.Warn("hold frontier close time unknown; the held protocol's freshness is recorded as the epoch",
					"adapter", reg.AdapterID, "frontier", frontier)
			}
		}
		if s.Store != nil {
			// The same frontier recorded again (a hold restored at start, a
			// re-fold refused at the same ledger) keeps the close time it was
			// committed with: the freshness row of one ledger is one fact,
			// and a second source for it must not read as a regression.
			if at, ok, err := s.Store.IndexedCloseTime(ctx, holdCursorName(s.holdBaseName(), reg.AdapterID), frontier); err == nil && ok {
				frontierClose = at
			}
		}
		if err := s.recordHold(ctx, reg, refused, frontier, frontierClose); err != nil {
			return fmt.Errorf("record version hold frontier %s at ledger %d: %w", reg.AdapterID, frontier, err)
		}
		persisted = true
	}
	reg.hold = &versionHold{Ledger: ledger, Refusal: refused}
	if persisted {
		f := frontier
		reg.holdFrontier = &f
	}
	reg.clearHoldAfter = nil
	s.announceHold(ctx, reg, refused, ledger)
	return nil
}

// recordHold writes the hold's frontier row, its freshness row and its
// protocol_cursor_bindings row in one gold transaction. With the test seam
// advanceCursor set, the frontier goes through it alone.
func (s *Service) recordHold(ctx context.Context, reg *AdapterRegistration, refused *versions.RefusedError, frontier int64, closeTime time.Time) error {
	name := holdCursorName(s.holdBaseName(), reg.AdapterID)
	if s.advanceCursor != nil || s.Store == nil {
		return s.cursorAdvancer()(ctx, name, s.Config.Cursor.Kind, frontier, closeTime)
	}
	meta, err := json.Marshal(map[string]any{
		"held": true, "reason": string(refused.Reason), "refused_ledger": refused.Ledger,
		"contract": refused.Contract, "role": string(refused.Role), "executable": string(refused.Executable),
	})
	if err != nil {
		return err
	}
	if err := s.Store.RecordVersionHold(ctx, orion.VersionHold{
		Protocol: reg.ProtocolID, CursorName: name, CursorKind: s.Config.Cursor.Kind,
		Frontier: frontier, CloseTime: closeTime, Metadata: meta, Records: reg.startBuildRecords,
	}); err != nil {
		return err
	}
	// The resume point's builds (verified, refused or removed) are durable
	// with the hold: a catch-up or the next start restores exactly them.
	reg.startBuildRecords = nil
	return nil
}

// announceHold makes a hold visible: the error log, the failure counter and
// the version-refused gauge, the health snapshot's version_refusals, and the
// protocol's adapter_health row (degraded, naming the refusal).
func (s *Service) announceHold(ctx context.Context, reg *AdapterRegistration, refused *versions.RefusedError, ledger int64) {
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
			if h.HeldFrontiers == nil {
				h.HeldFrontiers = map[string]int64{}
			}
			h.HeldFrontiers[reg.ProtocolID] = ledger - 1
		})
	}
	s.markAdapterFailure(ctx, reg.AdapterID, reg.ContractsTracked(), ledger, fmt.Errorf("%s: %w", holdMarker(ledger-1), refused))
}

// asRefusal unwraps a contract-version refusal.
func asRefusal(err error) (*versions.RefusedError, bool) {
	var refused *versions.RefusedError
	if errors.As(err, &refused) {
		return refused, true
	}
	return nil, false
}

// Hold reasons the relay records itself, beside the gate's refusals.
const (
	// reasonCatchUpFailed: the catch-up over the held range failed for a
	// reason other than a refusal (bronze or lake unavailable, a database
	// error). The protocol stays held at its frontier; the next start retries.
	reasonCatchUpFailed versions.Reason = "catch_up_failed"
	// reasonHoldOverrun: the protocol's gold moved past its hold frontier
	// while the hold row says it is held — a relay that does not honour the
	// hold (a rollback to a build without enforcement) folded it in the
	// meantime. Its gold over (frontier, now] may have gaps and may have come
	// from an unchecked build, so it is not caught up automatically: run a
	// pinned re-fold from the frontier.
	reasonHoldOverrun versions.Reason = "hold_overrun"
	// reasonPinnedAfterFrontier: a pinned start after a held protocol's
	// frontier+1 does not cover (frontier, start). The protocol is not folded
	// by that run and keeps its frontier; a catch-up from the frontier (the
	// next normal start), or a pinned re-fold from at or before frontier+1,
	// folds it.
	reasonPinnedAfterFrontier versions.Reason = "pinned_start_after_frontier"
	// reasonCheckpointAfterFrontier: a resume from a fold checkpoint past a
	// held protocol's frontier. The checkpoint's state for the protocol
	// covers (frontier, checkpoint] unverified; it stays held (RULE.md A2).
	reasonCheckpointAfterFrontier versions.Reason = "checkpoint_after_frontier"
)

// relayHold holds a protocol for a reason the relay itself found, without
// writing a new frontier (the persisted one stands).
func (s *Service) relayHold(ctx context.Context, reg *AdapterRegistration, reason versions.Reason, frontier int64, detail error) {
	refused := &versions.RefusedError{Protocol: reg.ProtocolID, Ledger: frontier + 1, Reason: reason}
	reg.hold = &versionHold{Ledger: frontier + 1, Refusal: refused}
	f := frontier
	reg.holdFrontier = &f
	if s.Logger != nil {
		s.Logger.Error("protocol stays held at its version-hold frontier", "adapter", reg.AdapterID, "reason", string(reason), "frontier", frontier, "error", detail)
	}
	s.announceHold(ctx, reg, refused, frontier+1)
}

// clearHold deletes a resolved hold row (and its freshness row).
func (s *Service) clearHold(ctx context.Context, reg *AdapterRegistration) error {
	name := holdCursorName(s.holdBaseName(), reg.AdapterID)
	clear := s.clearCursorFn
	if clear == nil {
		if s.Store == nil {
			return nil
		}
		clear = func(ctx context.Context, name string) error {
			return s.Store.ClearVersionHold(ctx, reg.ProtocolID, name)
		}
	}
	if err := clear(ctx, name); err != nil {
		return fmt.Errorf("clear resolved version hold %s: %w", reg.AdapterID, err)
	}
	reg.holdFrontier = nil
	reg.clearHoldAfter = nil
	if s.Metrics != nil {
		s.Metrics.VersionRefused.WithLabelValues(reg.AdapterID).Set(0)
	}
	if s.Health != nil {
		s.Health.Update(func(h *observability.HealthState) {
			delete(h.VersionRefusals, reg.ProtocolID)
			delete(h.HeldFrontiers, reg.ProtocolID)
		})
	}
	return nil
}

// adoptHoldsForPinnedRefold runs before a pinned re-fold (replay with an
// explicit start ledger). A protocol whose hold frontier is at or after the
// ledger before the start is re-folded over its whole held range by this run;
// once the run commits past the frontier with the protocol healthy, its hold
// row is deleted (clearRefoldedHolds). A frontier before start-1 is left
// alone: the run does not cover (frontier, start).
func (s *Service) adoptHoldsForPinnedRefold(ctx context.Context, startLedger int64) error {
	if s.Registry == nil || s.catchUpFor != "" || s.holdBase != "" || s.ActivityManifestMode {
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
		if frontier+1 < startLedger {
			// The run does not cover (frontier, start): folding the protocol
			// from start would leave that range unfolded, and a refusal at
			// start would move the frontier over it. It stays held at its
			// frontier for the whole run.
			s.relayHold(ctx, reg, reasonPinnedAfterFrontier, frontier,
				fmt.Errorf("pinned start %d is after the hold frontier %d + 1", startLedger, frontier))
			continue
		}
		f := frontier
		reg.clearHoldAfter = &f
	}
	return nil
}

// clearRefoldedHolds deletes the hold rows a pinned re-fold has resolved: the
// relay just committed cursor, past the protocol's frontier, with the
// protocol healthy.
func (s *Service) clearRefoldedHolds(ctx context.Context, cursor int64) error {
	if s.Registry == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.hold != nil || reg.clearHoldAfter == nil || cursor <= *reg.clearHoldAfter {
			continue
		}
		if err := s.clearHold(ctx, reg); err != nil {
			return err
		}
	}
	return nil
}

// adapterHealth reads an adapter's health row from gold.
func (s *Service) adapterHealth(ctx context.Context, adapterID string) (orion.AdapterHealthRow, bool, error) {
	if s.adapterHealthReader != nil {
		return s.adapterHealthReader(ctx, adapterID)
	}
	if s.Store == nil {
		return orion.AdapterHealthRow{}, false, nil
	}
	return s.Store.AdapterHealth(ctx, adapterID)
}

// holdMarker is the text a hold writes into the protocol's adapter_health
// error, naming its frontier. The row a hold writes is exactly: that marker,
// at the refused ledger (frontier+1).
func holdMarker(frontier int64) string {
	return fmt.Sprintf("version_hold frontier=%d", frontier)
}

// overran reports whether an adapter's health row shows the protocol was
// folded past its hold frontier by something that did not honour the hold:
// any row at a later ledger than the refused one, or at the refused ledger
// without this hold's marker. A degraded row is not enough to pass: a relay
// without the hold writes degraded rows too. A hold already recorded as an
// overrun stays one (its row names the reason), so the next start does not
// catch up over that gold either.
func overran(row orion.AdapterHealthRow, frontier int64) bool {
	if strings.Contains(row.Error, "reason="+string(reasonHoldOverrun)) {
		return true
	}
	if row.LastSyncLedger <= frontier {
		return false
	}
	return row.LastSyncLedger != frontier+1 || !strings.Contains(row.Error, holdMarker(frontier))
}

// resumeHeldProtocols runs before the first fold of a resume that hydrated
// from gold at cursor. For each protocol with a hold row:
//
//   - frontier at or past the cursor: the hold is resolved (nothing to catch
//     up); the row is deleted unless the protocol is held again right now.
//   - its adapter_health row is not the row the hold wrote (its marker, at
//     the refused ledger) and names a ledger past the frontier: something folded the protocol while
//     it was held (a rollback to a relay without the hold). It stays held
//     (hold_overrun) and is not caught up: the held range must be rebuilt by
//     a pinned re-fold.
//   - otherwise it is caught up alone over (frontier, cursor] and rejoins,
//     and its row is deleted. Refused again, it stays held at the refusal.
//     A catch-up that fails for any other reason holds only this protocol
//     (catch_up_failed); the other protocols start.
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
		if reg.hold != nil {
			continue
		}
		if frontier >= cursor {
			if err := s.clearHold(ctx, reg); err != nil {
				return err
			}
			continue
		}
		row, healthFound, err := s.adapterHealth(ctx, reg.AdapterID)
		if err != nil {
			return fmt.Errorf("read adapter health %s: %w", reg.AdapterID, err)
		}
		if healthFound && overran(row, frontier) {
			s.relayHold(ctx, reg, reasonHoldOverrun, frontier, fmt.Errorf("adapter_health is %s at ledger %d, past the hold frontier %d", row.Status, row.LastSyncLedger, frontier))
			continue
		}
		s.Logger.Info("catching up a protocol held by a contract-version refusal",
			"adapter", reg.AdapterID, "from_ledger", frontier+1, "to_ledger", cursor)
		caught, err := s.catchUp(ctx, reg.AdapterID, frontier, cursor)
		if err != nil {
			s.relayHold(ctx, reg, reasonCatchUpFailed, frontier, err)
			continue
		}
		if caught.hold != nil {
			// Still refused: adopt the hold; the main fold skips it.
			reg.hold = caught.hold
			s.announceHold(ctx, reg, caught.hold.Refusal, caught.hold.Ledger)
			continue
		}
		s.Registry.replace(caught)
		if err := s.clearHold(ctx, caught); err != nil {
			return err
		}
		s.Logger.Info("protocol caught up; rejoining the shared fold", "adapter", reg.AdapterID, "ledger", cursor)
	}
	return nil
}

// clearHoldsCoveringNothing runs on a resume from the fold checkpoint at
// ledger. It ends the holds whose frontier is at or past ledger (they hold no
// ledger after it) and keeps every other hold in force at its frontier for
// the run: the checkpoint's state past a frontier was never verified, so the
// protocol does not fold on from it (RULE.md A2). A pinned re-fold from at or
// before frontier+1 folds it.
func (s *Service) clearHoldsCoveringNothing(ctx context.Context, ledger int64) error {
	if s.Registry == nil || s.catchUpFor != "" || (s.holdFrontierReader == nil && s.Store == nil) {
		return nil
	}
	for _, reg := range s.Registry.All() {
		frontier, found, err := s.holdFrontier(ctx, reg)
		if err != nil {
			return fmt.Errorf("read version hold frontier %s: %w", reg.AdapterID, err)
		}
		if found && reg.hold == nil && frontier >= ledger {
			if err := s.clearHold(ctx, reg); err != nil {
				return err
			}
		} else if found && reg.hold == nil {
			// The checkpoint is past the frontier: folding on from it would
			// fold the protocol over a range it held over, and read healthy.
			// It stays held at its frontier for the whole run.
			s.relayHold(ctx, reg, reasonCheckpointAfterFrontier, frontier,
				fmt.Errorf("fold checkpoint %d is after the hold frontier %d", ledger, frontier))
		}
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
		BuildSeeder:          s.BuildSeeder,
		CoverageRefreshEvery: 24 * time.Hour,
		RegistryFactory:      s.RegistryFactory,
		OpenCDPSource:        s.OpenCDPSource,
		handleBundle:         s.handleBundle,
		handleBundlePre:      s.handleBundlePre,
		decodeLedgerAhead:    s.decodeLedgerAhead,
		persistBatchFn:       s.persistBatchFn,
		advanceCursor:        s.advanceCursor,
		loadConfigFn:         s.loadConfigFn,
		buildsMarkerReader:   s.buildsMarkerReader,
		holdBase:             s.holdBaseName(),
		catchUpFor:           adapterID,
		noTrustWhy:           s.noTrustWhy,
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

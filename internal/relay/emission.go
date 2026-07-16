package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// GoldActivePositionsFetcher queries gold's blend_positions_current for the
// currently-active rows of the given (address, pool) pairs. Implemented by
// internal/store/orion.Store.ActiveCurrentPositions and wired in by the
// caller (service.go); nil is a valid no-op fetcher (falls back to the
// previousState-only diff, e.g. in unit tests with no DB).
type GoldActivePositionsFetcher func(ctx context.Context, protocol string, pairs [][2]string) ([]orion.ActivePositionRow, error)

// dirtyPositionsProjector is the local, structural view of the ProjectPositions
// method blend.Adapter exposes (lidapters v0.9.0, blend/adapter.go). Kept local
// rather than imported from bindings: it is a blend-specific capability, not a
// protocol-agnostic one, and Go's structural typing lets any adapter satisfying
// this exact signature opt into dirty-mode emission without the relay importing
// the blend package here.
type dirtyPositionsProjector interface {
	ProjectPositions(state *bindings.LedgerState, dirty []bindings.DirtyPosition, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error)
}

// dirtyUserPositionsAccessor is the local, structural view of
// blend.Adapter.UserPositions (lidapters, blend/adapter.go, added alongside
// issue #67's fix): one (address, pool) pair's raw, Archived-flag-included
// position rows, in O(1) when the adapter's active state-fold strategy caches
// per-pair blocks (incremental mode). Used instead of scanning state.Users
// directly (see emitDirtyPositions' survivingByPair build below) because
// state.Users is no longer guaranteed populated on an ordinary per-ledger fold
// — incremental mode's cheap path (the default post-#67) leaves it nil, only
// materializing it at checkpoint boundaries / cold start. An adapter without
// this capability falls back to the old direct state.Users scan, which
// requires state.Users to actually be populated (true for paranoid mode and
// for any state fetched via the full-build path).
type dirtyUserPositionsAccessor interface {
	UserPositions(state *bindings.LedgerState, address, pool string) []contracts.UserReservePosition
}

const (
	positionStatusActive = "active"
	positionStatusClosed = "closed"
)

// adapterSupportsDirtyEmission reports whether the adapter implements both
// halves of the dirty-mode capability: the per-ledger dirty set
// (bindings.DirtyPositionsProvider) and the single-pair projection
// (ProjectPositions). Checked once per Transform call so the fold can strip
// the O(all users) valuation input BEFORE Transform runs (see
// stateWithoutUserScope), not after.
func adapterSupportsDirtyEmission(adapter ProtocolAdapter) bool {
	_, isProvider := adapter.(bindings.DirtyPositionsProvider)
	_, isProjector := adapter.(dirtyPositionsProjector)
	return isProvider && isProjector
}

// stateWithoutUserScope returns a shallow copy of state with the per-user
// slices (Users, Backstops) stripped. Dirty-mode emission hands THIS to
// Transform: computeState's pools loop still emits Contracts / Reserves /
// ReserveEmissions / pool-level Backstop totals (O(pools)) and the event
// decode still emits Activities/Quarantine (O(events)), but the O(all users)
// per-user valuation — the <0.1 l/s bottleneck — never runs; the dirty pairs
// are valued separately via ProjectPositions (emitDirtyPositions).
//
// Backstops are stripped alongside Users deliberately: the summary
// accumulator mixes pool-position and backstop contributions per address, so
// folding Backstops without Users would emit summaries carrying ONLY the
// backstop leg — wrong rows for every backstop holder, every event ledger.
// The cost is that per-user backstop Position rows (position_type=backstop)
// are not re-emitted in dirty mode — lidapters' dirty set tracks pool
// Positions entries only (v0.9.0 scope); see the PR notes.
func stateWithoutUserScope(state *bindings.LedgerState) *bindings.LedgerState {
	if state == nil {
		return nil
	}
	filtered := *state
	filtered.Users = nil
	filtered.Backstops = nil
	return &filtered
}

// dirtyKey identifies one (address, pool, asset_id, position_type) row.
type dirtyKey = [4]string

// dirtyPairKeys is one (address, pool) pair's currently-held on-chain keys,
// value = each key's Archived flag.
type dirtyPairKeys map[dirtyKey]bool

// emitDirtyPositions is the O(dirty) replacement for Transform's whole-state
// Positions/Summaries pass (spec item 1). It reads the adapter's most recent
// per-ledger dirty set (bindings.DirtyPositionsProvider.LastDirtyPositions,
// populated as a side effect of the DecodeState call the fold already ran this
// ledger) and projects ONLY those (address, pool) pairs via ProjectPositions,
// instead of every user in state.
//
// A genuine on-chain removal (bindings.DirtyRemoval) purges the pair from
// state.Users, so ProjectPositions itself emits nothing for it; this function
// additionally synthesizes a zero-amount, status=closed tombstone Position for
// every (asset_id, position_type) that pair held previously — see
// tombstonesForDroppedKeys.
//
// A single pass over state.Users (filtered to this ledger's dirty pairs)
// gathers both the surviving-key diff basis and each key's Archived flag —
// replacing what used to be three separate O(all state.Users) scans
// (surviving-key diff, previousState-key diff, archived-flag lookup) with
// one. The previousState-key diff itself is replaced by priorKeysCache, an
// O(dirty) cache maintained across ledgers (see AdapterRegistration.
// priorKeysByPair) instead of re-scanning the previous accumulator's Users
// slice every dirty ledger. All three scans cost O(total live positions), not
// O(dirty) — harmless while position counts are small, but they dominated
// the fold once mainnet's from-floor all-pools replay grew past ~30k live
// positions (65 l/s -> ~12 l/s over the run; see ALLPOOLS-RUN.md DIAGNOSIS).
//
// ok is false when the adapter does not implement the dirty-mode capabilities
// (bindings.DirtyPositionsProvider + ProjectPositions) at all — the caller
// falls back to Transform's own whole-state output unchanged. When ok is true
// but the dirty set is empty, positions/summaries are both nil: this ledger's
// routed events touched activities but no position moved (already covered by
// Transform's own Activities output, kept regardless of emission mode).
func emitDirtyPositions(ctx context.Context, adapter ProtocolAdapter, state *bindings.LedgerState, priorKeysCache map[[2]string]dirtyPairKeys, ledgerSeq int64, closeTime time.Time, protocol string, fetchActive GoldActivePositionsFetcher) (positions []bindings.Position, summaries []bindings.PositionSummary, ok bool, err error) {
	provider, isProvider := adapter.(bindings.DirtyPositionsProvider)
	projector, isProjector := adapter.(dirtyPositionsProjector)
	if !isProvider || !isProjector {
		return nil, nil, false, nil
	}
	dirty := provider.LastDirtyPositions()
	if len(dirty) == 0 {
		return nil, nil, true, nil
	}
	out, perr := projector.ProjectPositions(state, dirty, ledgerSeq, closeTime)
	if perr != nil {
		return nil, nil, false, perr
	}

	dirtyPairs := make(map[[2]string]struct{}, len(dirty))
	for _, d := range dirty {
		dirtyPairs[[2]string{d.Address, d.PoolContractID}] = struct{}{}
	}
	survivingByPair := make(map[[2]string]dirtyPairKeys, len(dirtyPairs))
	// Gather each dirty pair's rows (Archived flag included) directly, O(dirty)
	// total, instead of scanning state.Users: under incremental mode's cheap
	// per-ledger path (the default post-issue-#67), state.Users is nil except
	// at checkpoint/cold-start boundaries, so a state.Users scan would silently
	// find nothing on every ordinary ledger — every dirty pair's every
	// previously-held key would then look dropped, and tombstonesForDroppedKeys
	// would tombstone live positions. accessor.UserPositions reads the
	// strategy's own per-pair cache instead, which stays correct regardless of
	// whether the flat slice was materialized this ledger.
	if accessor, ok := adapter.(dirtyUserPositionsAccessor); ok {
		for pair := range dirtyPairs {
			rows := accessor.UserPositions(state, pair[0], pair[1])
			if len(rows) == 0 {
				continue
			}
			keys := dirtyPairKeys{}
			for _, u := range rows {
				keys[dirtyKey{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}] = u.Archived
			}
			survivingByPair[pair] = keys
		}
	} else if state != nil {
		for _, u := range state.Users {
			pair := [2]string{u.Address, u.PoolContractID}
			if _, ok := dirtyPairs[pair]; !ok {
				continue
			}
			keys := survivingByPair[pair]
			if keys == nil {
				keys = dirtyPairKeys{}
				survivingByPair[pair] = keys
			}
			keys[dirtyKey{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}] = u.Archived
		}
	}

	tombstones, terr := tombstonesForDroppedKeys(ctx, dirtyPairs, priorKeysCache, survivingByPair, ledgerSeq, closeTime, protocol, fetchActive)
	if terr != nil {
		return nil, nil, false, terr
	}
	positions = append(positions, annotateArchived(out.Positions, survivingByPair)...)
	positions = append(positions, tombstones...)

	// Cache maintenance: every dirty pair's on-chain key set as of THIS
	// ledger replaces its previous cache entry (or seeds a fresh one),
	// including an explicit empty map when the pair now holds nothing — the
	// O(dirty) analog of "previousState.Users next time", which used to come
	// free from state being the fold's own accumulator.
	if priorKeysCache != nil {
		for pair := range dirtyPairs {
			keys := survivingByPair[pair]
			if keys == nil {
				keys = dirtyPairKeys{}
			}
			priorKeysCache[pair] = keys
		}
	}
	return positions, out.Summaries, true, nil
}

// annotateArchived stamps Metadata["archived"]="true" on every Position whose
// matching state.Users row is archived (TTL-lapsed or network-evicted but
// still on-chain owned — see blend/contracts.UserReservePosition.Archived).
// bindings.Position carries no first-class Archived field, so the gold writer
// (blend_positions_current.archived) reads it out of this metadata key. An
// archived position is never a removal (spec item 5): it stays active here,
// just flagged. survivingByPair is the single-pass state.Users scan
// emitDirtyPositions already ran for the tombstone diff — reused here instead
// of a second full scan.
func annotateArchived(positions []bindings.Position, survivingByPair map[[2]string]dirtyPairKeys) []bindings.Position {
	if len(positions) == 0 {
		return positions
	}
	for i := range positions {
		p := &positions[i]
		keys, ok := survivingByPair[[2]string{p.Address, p.ContractID}]
		if !ok {
			continue
		}
		if !keys[dirtyKey{p.Address, p.ContractID, p.AssetID, string(p.PositionType)}] {
			continue
		}
		if p.Metadata == nil {
			p.Metadata = map[string]string{}
		}
		p.Metadata["archived"] = "true"
	}
	return positions
}

// tombstonesForDroppedKeys builds one closed, zero-amount Position row per
// (asset_id, position_type) key a dirty (address, pool) pair held previously
// but no longer holds in the freshly folded state — a per-KEY diff, applied to
// EVERY dirty pair regardless of DirtyKind. The kind alone cannot identify a
// close on Blend: closing a position usually rewrites the Positions entry
// with EMPTIED maps (the entry survives, so lidapters correctly reports an
// Upsert — 1,381 such empty-but-present entries exist on mainnet), and a
// per-asset closure (one asset fully repaid/withdrawn, others kept) drops
// that asset's map key while the entry stays nonzero. Only an explicit
// whole-entry deletion arrives as DirtyRemoval. All three shapes are the same
// thing at key granularity: the key was on-chain last ledger and is gone this
// ledger. The mainnet acceptance sweep caught exactly this — 298 in-window
// closers all of the empty-map-upsert shape, zero tombstoned by the
// kind-filtered predecessor of this function.
//
// The diff basis is state-vs-state (prior on-chain keys vs survivingByPair),
// NOT previous-state-vs-projection-output: ProjectPositions can drop a live
// key for valuation-only reasons (an unresolvable reserve on a
// config-cold-start ledger drops the leg and flags data-partial), and a
// valuation hiccup must never fabricate an on-chain close. survivingByPair is
// built from state.Users, the decoded on-chain truth; a key absent from it is
// genuinely gone.
//
// cache holds each dirty pair's on-chain keys as of the last ledger this
// process instance folded it — the only place a dropped key's shape is still
// readable, PROVIDED this process instance has itself folded that (address,
// pool) pair at least once since it started (see AdapterRegistration.
// priorKeysByPair). A pair absent from cache is either brand new or its last
// on-chain touch predates this process's boot — structurally indistinguishable
// from a genuine same-ledger open+close. For every such pair, this function
// falls back to fetchActive (gold's blend_positions_current, status='active')
// as the diff basis instead of silently treating "no prior state" as "nothing
// to close" — this is the fix for the restart-blind-spot ghost-position
// defect (SDF-VALIDATOR-INVESTIGATION.md Defect A). An archived (TTL-lapsed)
// pair keeps its rows in state.Users, so nothing diffs out — archival is
// never a close.
func tombstonesForDroppedKeys(ctx context.Context, dirtyPairs map[[2]string]struct{}, cache map[[2]string]dirtyPairKeys, survivingByPair map[[2]string]dirtyPairKeys, ledgerSeq int64, closeTime time.Time, protocol string, fetchActive GoldActivePositionsFetcher) ([]bindings.Position, error) {
	if len(dirtyPairs) == 0 {
		return nil, nil
	}
	priorByPair := make(map[[2]string]dirtyPairKeys, len(dirtyPairs))
	var missing [][2]string
	for pair := range dirtyPairs {
		if cached, ok := cache[pair]; ok {
			priorByPair[pair] = cached
			continue
		}
		missing = append(missing, pair)
	}
	if len(missing) > 0 && fetchActive != nil {
		rows, err := fetchActive(ctx, protocol, missing)
		if err != nil {
			return nil, fmt.Errorf("fetch gold active positions for restart-safe tombstone diff: %w", err)
		}
		for _, r := range rows {
			pair := [2]string{r.Address, r.ContractID}
			keys := priorByPair[pair]
			if keys == nil {
				keys = dirtyPairKeys{}
				priorByPair[pair] = keys
			}
			keys[dirtyKey{r.Address, r.ContractID, r.AssetID, r.PositionType}] = false
		}
	}

	var tombstones []bindings.Position
	for pair, priorKeys := range priorByPair {
		surviving := survivingByPair[pair]
		for key := range priorKeys {
			if _, ok := surviving[key]; ok {
				continue
			}
			tombstones = append(tombstones, bindings.Position{
				Address:      key[0],
				ContractID:   key[1],
				AssetID:      key[2],
				PositionType: contracts.PositionType(key[3]),
				ShareAmount:  "0",
				AssetAmount:  "0",
				USDValue:     "0",
				LedgerSeq:    ledgerSeq,
				Timestamp:    closeTime,
				Metadata: map[string]string{
					"status":           positionStatusClosed,
					"closed_at_ledger": fmt.Sprintf("%d", ledgerSeq),
				},
			})
		}
	}
	return tombstones, nil
}

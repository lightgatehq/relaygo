package relay

import (
	"fmt"
	"strconv"
	"time"

	"github.com/daccred/lidapters/bindings"
)

// dirtyPositionsProjector is the local, structural view of the ProjectPositions
// method blend.Adapter exposes (lidapters v0.9.0, blend/adapter.go). Kept local
// rather than imported from bindings: it is a blend-specific capability, not a
// protocol-agnostic one, and Go's structural typing lets any adapter satisfying
// this exact signature opt into dirty-mode emission without the relay importing
// the blend package here.
type dirtyPositionsProjector interface {
	ProjectPositions(state *bindings.LedgerState, dirty []bindings.DirtyPosition, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error)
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
// every (asset_id, position_type) that pair held in previousState — the state
// as folded BEFORE this ledger, the only place those rows are still visible.
//
// ok is false when the adapter does not implement the dirty-mode capabilities
// (bindings.DirtyPositionsProvider + ProjectPositions) at all — the caller
// falls back to Transform's own whole-state output unchanged. When ok is true
// but the dirty set is empty, positions/summaries are both nil: this ledger's
// routed events touched activities but no position moved (already covered by
// Transform's own Activities output, kept regardless of emission mode).
func emitDirtyPositions(adapter ProtocolAdapter, state *bindings.LedgerState, previousState *bindings.LedgerState, ledgerSeq int64, closeTime time.Time) (positions []bindings.Position, summaries []bindings.PositionSummary, ok bool, err error) {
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
	tombstones, archived := tombstonesForDroppedKeys(dirty, previousState, state, ledgerSeq, closeTime)
	positions = append(positions, annotateArchived(out.Positions, archived)...)
	positions = append(positions, tombstones...)
	positions = annotateReserveIndex(positions, state)
	return positions, out.Summaries, true, nil
}

// annotateArchived stamps Metadata["archived"]="true" on every Position whose
// matching state.Users row is archived (TTL-lapsed or network-evicted but
// still on-chain owned — see blend/contracts.UserReservePosition.Archived).
// bindings.Position carries no first-class Archived field, so the gold writer
// (blend_positions_current.archived) reads it out of this metadata key. An
// archived position is never a removal (spec item 5): it stays active here,
// just flagged.
//
// The archived flags come prebuilt from tombstonesForDroppedKeys' single
// dirty-pair-filtered state.Users pass (issue #66) rather than a second
// whole-state scan here: every projected position belongs to a dirty pair, so
// that dirty-pair-scoped map covers every key this function can stamp.
func annotateArchived(positions []bindings.Position, archived map[[4]string]bool) []bindings.Position {
	if len(positions) == 0 {
		return positions
	}
	for i := range positions {
		p := &positions[i]
		if !archived[[4]string{p.Address, p.ContractID, p.AssetID, string(p.PositionType)}] {
			continue
		}
		if p.Metadata == nil {
			p.Metadata = map[string]string{}
		}
		p.Metadata["archived"] = "true"
	}
	return positions
}

// annotateReserveIndex stamps Metadata["reserve_index"] on every Position whose
// (pool, asset) matches a reserve in state. The reserve index is the pool's
// stable per-asset slot (res_token_id = ReserveIndex*2 + side); gold and the
// API key per-asset valuation off it, but bindings.Position carries no
// first-class field, so it travels in metadata. A position with no matching
// reserve — a backstop LP leg, or a leg whose reserve isn't in state — is left
// untouched rather than given a fabricated default.
func annotateReserveIndex(positions []bindings.Position, state *bindings.LedgerState) []bindings.Position {
	if state == nil || len(positions) == 0 {
		return positions
	}
	index := make(map[[2]string]int32)
	for _, pool := range state.Pools {
		for _, r := range pool.Reserves {
			index[[2]string{pool.ContractID, r.AssetID}] = r.ReserveIndex
		}
	}
	if len(index) == 0 {
		return positions
	}
	for i := range positions {
		p := &positions[i]
		idx, ok := index[[2]string{p.ContractID, p.AssetID}]
		if !ok {
			continue
		}
		if p.Metadata == nil {
			p.Metadata = map[string]string{}
		}
		p.Metadata["reserve_index"] = strconv.Itoa(int(idx))
	}
	return positions
}

// tombstonesForDroppedKeys builds one closed, zero-amount Position row per
// (asset_id, position_type) key a dirty (address, pool) pair held in
// previousState but no longer holds in the freshly folded state — a per-KEY
// diff, applied to EVERY dirty pair regardless of DirtyKind. The kind alone
// cannot identify a close on Blend: closing a position usually rewrites the
// Positions entry with EMPTIED maps (the entry survives, so lidapters
// correctly reports an Upsert — 1,381 such empty-but-present entries exist on
// mainnet), and a per-asset closure (one asset fully repaid/withdrawn, others
// kept) drops that asset's map key while the entry stays nonzero. Only an
// explicit whole-entry deletion arrives as DirtyRemoval. All three shapes are
// the same thing at key granularity: the key was on-chain last ledger and is
// gone this ledger. The mainnet acceptance sweep caught exactly this — 298
// in-window closers all of the empty-map-upsert shape, zero tombstoned by the
// kind-filtered predecessor of this function.
//
// The diff basis is state-vs-state (previousState.Users vs state.Users), NOT
// previous-state-vs-projection-output: ProjectPositions can drop a live key
// for valuation-only reasons (an unresolvable reserve on a config-cold-start
// ledger drops the leg and flags data-partial), and a valuation hiccup must
// never fabricate an on-chain close. state.Users is the decoded on-chain
// truth; a key absent from it is genuinely gone.
//
// previousState is the fold's accumulator BEFORE this ledger's DecodeState
// call — the only place a dropped key's shape is still readable. A pair that
// never appears in previousState.Users (e.g. a same-ledger open+close)
// produces no tombstone rows, matching "there was nothing to close". An
// archived (TTL-lapsed) pair keeps its rows in state.Users, so nothing diffs
// out — archival is never a close.
//
// The single dirty-pair-filtered state.Users pass this function already runs
// to find surviving keys also carries each key's archived flag, returned as
// the archived map for annotateArchived to consume (issue #66) — folding what
// was a second, whole-state O(all users) scan into this one.
func tombstonesForDroppedKeys(dirty []bindings.DirtyPosition, previousState, state *bindings.LedgerState, ledgerSeq int64, closeTime time.Time) (tombstones []bindings.Position, archived map[[4]string]bool) {
	dirtyPairs := make(map[[2]string]struct{}, len(dirty))
	for _, d := range dirty {
		dirtyPairs[[2]string{d.Address, d.PoolContractID}] = struct{}{}
	}
	// Dirty-pair-filtered pass over state.Users, shared by both consumers: a
	// key's presence marks it surviving this ledger (suppressing its tombstone
	// below), and the bool value is its archived flag (used by annotateArchived).
	archived = make(map[[4]string]bool)
	if state != nil {
		for _, u := range state.Users {
			if _, ok := dirtyPairs[[2]string{u.Address, u.PoolContractID}]; !ok {
				continue
			}
			archived[[4]string{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}] = u.Archived
		}
	}
	if previousState == nil || len(dirty) == 0 {
		return nil, archived
	}
	for _, u := range previousState.Users {
		if _, ok := dirtyPairs[[2]string{u.Address, u.PoolContractID}]; !ok {
			continue
		}
		if _, ok := archived[[4]string{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}]; ok {
			continue
		}
		tombstones = append(tombstones, bindings.Position{
			Address:      u.Address,
			ContractID:   u.PoolContractID,
			AssetID:      u.AssetID,
			PositionType: u.PositionType,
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
	return tombstones, archived
}

package relay

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// pairKeySet is one (address, pool) pair's on-chain (asset_id, position_type)
// keys, each as the full [address, pool, asset_id, position_type] 4-tuple.
type pairKeySet map[[4]string]struct{}

// GoldActivePositionsFetcher queries gold's blend_positions_current for the
// active key rows of specific (address, pool contract) pairs — the tombstone
// diff's fallback basis for pairs never seen this process lifetime (see
// tombstonesForDroppedKeys). nil disables the fallback: a from-floor replay
// must re-derive closes from bronze, never inherit them from gold.
type GoldActivePositionsFetcher func(ctx context.Context, protocol string, pairs [][2]string) ([]bindings.Position, error)

// priorKeysFromUsers groups a Users slice into the per-pair key-set shape the
// prior-keys cache stores — the O(all users) conversion run ONCE at a
// checkpoint restore (fold_checkpoint.go) so the cache starts exactly where
// previousState.Users used to, instead of per dirty ledger.
func priorKeysFromUsers(users []contracts.UserReservePosition) map[[2]string]pairKeySet {
	out := make(map[[2]string]pairKeySet)
	for _, u := range users {
		pair := [2]string{u.Address, u.PoolContractID}
		set := out[pair]
		if set == nil {
			set = pairKeySet{}
			out[pair] = set
		}
		set[[4]string{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}] = struct{}{}
	}
	return out
}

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
//
// changes is the same per-ledger contract-data change set the fold itself
// consumed — the tombstone gate reads the raw written Positions entries out
// of it so a key still present in the written bytes can never be tombstoned
// (see tombstonesForDroppedKeys). suppressed reports every tombstone the gate
// refused; the caller surfaces them as resolution-gap warnings.
//
// priorKeys is the tombstone diff's basis cache (AdapterRegistration.
// priorKeysByPair): each dirty pair's on-chain keys as of the last ledger this
// process saw it, maintained in place here at O(dirty) per ledger — replacing
// the whole previousState.Users walk (issue #66 Tier 2). previousState is
// retained ONLY for the gate's reserve-index fallback resolution (an O(pools)
// read of previousState.Pools; its Users slice is never walked). fetchActive
// is the gold fallback for pairs absent from the cache; nil disables it (the
// from-floor replay contract).
func emitDirtyPositions(ctx context.Context, adapter ProtocolAdapter, state *bindings.LedgerState, previousState *bindings.LedgerState, priorKeys map[[2]string]pairKeySet, changes []bindings.ContractDataChange, ledgerSeq int64, closeTime time.Time, protocol string, fetchActive GoldActivePositionsFetcher) (positions []bindings.Position, summaries []bindings.PositionSummary, suppressed []suppressedTombstone, ok bool, err error) {
	provider, isProvider := adapter.(bindings.DirtyPositionsProvider)
	projector, isProjector := adapter.(dirtyPositionsProjector)
	if !isProvider || !isProjector {
		return nil, nil, nil, false, nil
	}
	dirty := provider.LastDirtyPositions()
	if len(dirty) == 0 {
		return nil, nil, nil, true, nil
	}
	out, perr := projector.ProjectPositions(state, dirty, ledgerSeq, closeTime)
	if perr != nil {
		return nil, nil, nil, false, perr
	}
	tombstones, suppressed, archived, terr := tombstonesForDroppedKeys(ctx, dirty, priorKeys, previousState, state, changes, ledgerSeq, closeTime, protocol, fetchActive)
	if terr != nil {
		return nil, nil, nil, false, terr
	}
	positions = append(positions, annotateArchived(out.Positions, archived)...)
	positions = append(positions, tombstones...)
	positions = annotateReserveIndex(positions, state)
	return positions, out.Summaries, suppressed, true, nil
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
// (asset_id, position_type) key a dirty (address, pool) pair held previously
// but no longer holds in the freshly folded state — a per-KEY diff, applied
// to EVERY dirty pair regardless of DirtyKind. The kind alone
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
// The surviving side of the diff is state.Users, NOT the projection output:
// ProjectPositions can drop a live key for valuation-only reasons (an
// unresolvable reserve on a config-cold-start ledger drops the leg and flags
// data-partial), and a valuation hiccup must never fabricate an on-chain
// close. state.Users is the decoded on-chain truth; a key absent from it is
// genuinely gone.
//
// The diff basis is priorKeys — the per-pair on-chain key cache maintained by
// this function itself (issue #66 Tier 2): each dirty pair's cache entry is
// replaced after the diff with its keys as of THIS ledger (an explicit empty
// set when the pair now holds nothing), so the next diff of that pair reads
// O(its keys) instead of re-walking the whole previous accumulator's Users
// slice — the last O(all-accumulated-positions) pass in the emission path.
// An explicit empty entry is exactly how "seen before, holds nothing" is
// told apart from "never seen": only a pair ABSENT from the cache falls back.
//
// A pair absent from the cache is either brand new this process (a same-ledger
// open+close: nothing to close) or last touched before this process booted —
// structurally indistinguishable in memory, and silently treating both as
// "nothing to close" is the ghost-position failure class (#63/#81). fetchActive
// (gold's blend_positions_current, status='active', pair-scoped) is the
// tiebreaker: gold rows for the pair are the prior basis; no gold rows means
// genuinely nothing to close. fetchActive is non-nil ONLY where gold is a
// trusted prior — the live cold start and crash/handover resume, the same
// boundary seedPriorPositions hydrates at — and nil in from-floor replays,
// where gold may sit AHEAD of the fold cursor and using it would fabricate
// closes from future state. A fetch error fails the ledger loudly: silent
// under-tombstoning is the exact defect this path exists to prevent. An
// archived (TTL-lapsed) pair keeps its rows in state.Users, so nothing diffs
// out — archival is never a close.
//
// The state-vs-state diff has one residual hazard (issue #76): the state
// builder can silently drop a key that IS present in the written entry — an
// unresolvable reserve index or unparsable amount removes it from state.Users,
// and the diff would read that as an on-chain close. So the diff is gated on
// the written entry itself: for every dirty pair whose Positions entry was
// WRITTEN this ledger (changes carries its raw value bytes), a key still
// present in those bytes is never tombstoned — it is reported as suppressed
// and the caller logs a resolution-gap warning. A pair with no written entry
// this ledger (the DirtyRemoval shape: the entry was deleted, so its change
// carries no value) is untouched by the gate. The gate applies to
// fallback-sourced keys identically: when gold says active but the written
// bytes still hold the key, the disagreement resolves to suppression, never
// to a fabricated close. A suppressed key follows previousState.Users
// semantics in the cache too: it is NOT retained (the accumulator had
// dropped it), so the suppression stays one-shot per drop, as before.
//
// The single dirty-pair-filtered state.Users pass this function already runs
// to find surviving keys also carries each key's archived flag, returned as
// the archived map for annotateArchived to consume (issue #66 Tier 1).
// previousState participates ONLY in the gate's reserve-index fallback
// resolution (O(pools)); its Users slice is never read.
func tombstonesForDroppedKeys(ctx context.Context, dirty []bindings.DirtyPosition, priorKeys map[[2]string]pairKeySet, previousState, state *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64, closeTime time.Time, protocol string, fetchActive GoldActivePositionsFetcher) (tombstones []bindings.Position, suppressed []suppressedTombstone, archived map[[4]string]bool, err error) {
	dirtyPairs := make(map[[2]string]struct{}, len(dirty))
	dirtyPools := make(map[string]struct{}, len(dirty))
	for _, d := range dirty {
		dirtyPairs[[2]string{d.Address, d.PoolContractID}] = struct{}{}
		dirtyPools[d.PoolContractID] = struct{}{}
	}
	// Dirty-pair-filtered pass over state.Users, shared by all consumers: a
	// key's presence marks it surviving this ledger (suppressing its tombstone
	// below), the bool value is its archived flag (used by annotateArchived),
	// and the per-pair grouping becomes the pair's next cache entry.
	archived = make(map[[4]string]bool)
	survivingByPair := make(map[[2]string]pairKeySet, len(dirtyPairs))
	if state != nil {
		for _, u := range state.Users {
			pair := [2]string{u.Address, u.PoolContractID}
			if _, ok := dirtyPairs[pair]; !ok {
				continue
			}
			key := [4]string{u.Address, u.PoolContractID, u.AssetID, string(u.PositionType)}
			archived[key] = u.Archived
			set := survivingByPair[pair]
			if set == nil {
				set = pairKeySet{}
				survivingByPair[pair] = set
			}
			set[key] = struct{}{}
		}
	}
	if len(dirty) == 0 {
		return nil, nil, archived, nil
	}

	// The prior basis: the cache entry for pairs this process has seen, the
	// gold fallback for pairs it hasn't (when enabled).
	basisByPair := make(map[[2]string]pairKeySet, len(dirtyPairs))
	var missing [][2]string
	for pair := range dirtyPairs {
		if cached, ok := priorKeys[pair]; ok {
			basisByPair[pair] = cached
			continue
		}
		missing = append(missing, pair)
	}
	if len(missing) > 0 && fetchActive != nil {
		sort.Slice(missing, func(i, j int) bool {
			return missing[i][0] < missing[j][0] || (missing[i][0] == missing[j][0] && missing[i][1] < missing[j][1])
		})
		rows, ferr := fetchActive(ctx, protocol, missing)
		if ferr != nil {
			return nil, nil, nil, fmt.Errorf("gold prior-keys fallback for %d unseen dirty pairs: %w", len(missing), ferr)
		}
		for _, r := range rows {
			pair := [2]string{r.Address, r.ContractID}
			set := basisByPair[pair]
			if set == nil {
				set = pairKeySet{}
				basisByPair[pair] = set
			}
			set[[4]string{r.Address, r.ContractID, r.AssetID, string(r.PositionType)}] = struct{}{}
		}
	}

	// Deterministic emission order: the old code followed previousState.Users
	// slice order; map iteration would jitter it, so sort the basis keys.
	var droppedKeys [][4]string
	for pair, basis := range basisByPair {
		surviving := survivingByPair[pair]
		for key := range basis {
			if _, ok := surviving[key]; ok {
				continue
			}
			droppedKeys = append(droppedKeys, key)
		}
	}
	sort.Slice(droppedKeys, func(i, j int) bool {
		for c := 0; c < 4; c++ {
			if droppedKeys[i][c] != droppedKeys[j][c] {
				return droppedKeys[i][c] < droppedKeys[j][c]
			}
		}
		return false
	})

	written := writtenPositionEntries(changes, dirtyPools)
	for _, key := range droppedKeys {
		u := contracts.UserReservePosition{
			Address:        key[0],
			PoolContractID: key[1],
			AssetID:        key[2],
			PositionType:   contracts.PositionType(key[3]),
		}
		if reason, keep := writtenEntryHoldsKey(written, u, state, previousState); keep {
			suppressed = append(suppressed, suppressedTombstone{
				Address:        u.Address,
				PoolContractID: u.PoolContractID,
				AssetID:        u.AssetID,
				PositionType:   u.PositionType,
				Reason:         reason,
			})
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

	// Cache maintenance: every dirty pair's entry is replaced with its keys as
	// of THIS ledger — an explicit empty set when it now holds nothing — the
	// O(dirty) analog of "previousState.Users next time", which used to come
	// free from the accumulator advancing. Pairs that missed both cache and
	// fallback get the empty entry too: gold is consulted at most once per
	// pair per process lifetime.
	if priorKeys != nil {
		for pair := range dirtyPairs {
			set := survivingByPair[pair]
			if set == nil {
				set = pairKeySet{}
			}
			priorKeys[pair] = set
		}
	}
	return tombstones, suppressed, archived, nil
}

// suppressedTombstone describes a close the tombstone gate refused to emit:
// the key vanished from the folded state, but the raw written Positions entry
// still holds it — a state-builder resolution gap, not an on-chain close.
type suppressedTombstone struct {
	Address        string
	PoolContractID string
	AssetID        string
	PositionType   contracts.PositionType
	Reason         string
}

// positionsBucketField maps a position type to its field name inside the
// on-chain Positions entry value (a map of three bucket maps keyed by
// reserve index).
func positionsBucketField(positionType contracts.PositionType) string {
	if positionType == contracts.PositionTypeLiability {
		return "liabilities"
	}
	return string(positionType)
}

// writtenEntryKeys is the raw per-bucket reserve-index key set decoded from
// one written Positions entry — presence in the entry's own bytes, before any
// index-to-asset resolution.
type writtenEntryKeys struct {
	buckets map[string]map[int32]struct{}
}

// writtenPositionEntries decodes, for every dirty pool, the raw bucket key
// sets of the Positions entries WRITTEN this ledger, keyed by (address, pool).
// Only entries carrying value bytes participate (a removal/eviction has none).
// A bucket key with a provably zero amount is treated as absent — the chain
// never stores zero-amount keys, and the state builder correctly drops them —
// while an unparsable amount keeps the key present: uncertainty must gate
// toward "still open", never toward a fabricated close.
func writtenPositionEntries(changes []bindings.ContractDataChange, pools map[string]struct{}) map[[2]string]writtenEntryKeys {
	var written map[[2]string]writtenEntryKeys
	for _, change := range changes {
		if _, ok := pools[change.ContractID]; !ok || change.ValueXDR == nil {
			continue
		}
		var key xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(change.KeyXDR, &key); err != nil {
			continue
		}
		vec, ok := key.GetVec()
		if !ok || vec == nil || len(*vec) < 2 {
			continue
		}
		sym, ok := (*vec)[0].GetSym()
		if !ok || string(sym) != "Positions" {
			continue
		}
		scAddr, ok := (*vec)[1].GetAddress()
		if !ok {
			continue
		}
		address, err := scAddr.String()
		if err != nil {
			continue
		}
		var value xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(*change.ValueXDR, &value); err != nil {
			continue
		}
		entry := writtenEntryKeys{buckets: map[string]map[int32]struct{}{}}
		valueMap, ok := value.GetMap()
		if !ok || valueMap == nil {
			continue
		}
		for _, field := range *valueMap {
			name, ok := field.Key.GetSym()
			if !ok {
				continue
			}
			bucket, ok := field.Val.GetMap()
			if !ok || bucket == nil {
				continue
			}
			set := map[int32]struct{}{}
			for _, e := range *bucket {
				idx, ok := e.Key.GetU32()
				if !ok {
					continue
				}
				if amount, ok := e.Val.GetI128(); ok && amount.Hi == 0 && amount.Lo == 0 {
					continue
				}
				set[int32(idx)] = struct{}{}
			}
			entry.buckets[string(name)] = set
		}
		if written == nil {
			written = map[[2]string]writtenEntryKeys{}
		}
		// Last write wins when the entry is rewritten more than once this ledger.
		written[[2]string{address, change.ContractID}] = entry
	}
	return written
}

// writtenEntryHoldsKey reports whether the dropped key u is still present in
// its pair's written Positions entry this ledger. keep=true means the
// tombstone must be suppressed. The dropped asset's reserve index is resolved
// through the folded state's pool reserve list (falling back to the previous
// state's — the mapping that named the asset in the first place); when the
// index cannot be resolved at all, a non-empty written bucket suppresses
// conservatively, since absence from the written bytes cannot be proven and
// the exact failure being gated is an index-resolution gap.
func writtenEntryHoldsKey(written map[[2]string]writtenEntryKeys, u contracts.UserReservePosition, state, previousState *bindings.LedgerState) (reason string, keep bool) {
	entry, ok := written[[2]string{u.Address, u.PoolContractID}]
	if !ok {
		return "", false
	}
	bucket := entry.buckets[positionsBucketField(u.PositionType)]
	if len(bucket) == 0 {
		return "", false
	}
	index, resolved := resolveReserveIndex(state, u.PoolContractID, u.AssetID)
	if !resolved {
		index, resolved = resolveReserveIndex(previousState, u.PoolContractID, u.AssetID)
	}
	if !resolved {
		return "reserve index unresolvable for dropped key; written bucket non-empty", true
	}
	if _, present := bucket[index]; present {
		return "key present in written entry bytes", true
	}
	return "", false
}

// resolveReserveIndex maps an asset to its reserve index through a state's
// pool reserve list.
func resolveReserveIndex(state *bindings.LedgerState, pool, assetID string) (int32, bool) {
	if state == nil {
		return 0, false
	}
	for _, p := range state.Pools {
		if p.ContractID != pool {
			continue
		}
		for _, reserve := range p.Reserves {
			if reserve.AssetID == assetID {
				return reserve.ReserveIndex, true
			}
		}
	}
	return 0, false
}

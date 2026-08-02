package relay

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// AMM gold emission is WRITE-DRIVEN, not change-only-by-value: a row lands in
// gold exactly when the chain wrote the state behind it this ledger. That is
// the discipline the reference engine's window fold uses (a pool snapshot per
// pool-instance write, a position row per share-balance / range-position
// entry write, a reward row per UserRewardData checkpoint write), and the
// cross-engine gate compares row SETS, so the emission trigger has to be the
// entry write, not a value diff — the chain legitimately rewrites entries
// with unchanged decoded values, and those rewrites are part of the record.
//
// The adapter's Transform is a whole-state emitter (every pool and every
// position, every call). This layer filters its output down to the ledger's
// dirty set, derived from three signals:
//
//  1. pool-instance entry writes (the ScvLedgerKeyContractInstance key on an
//     owned pool) -> pool snapshot rows, enriched from the folded pool state
//     with the reward machinery and concentrated fee-growth accumulators the
//     neutral AMMPool output shape does not carry;
//  2. position state deltas (shares / liquidity / principal / pending-fee /
//     lifecycle) plus decoded share-token Balance and concentrated
//     Position(owner, lo, hi) entry writes -> position component rows;
//  3. UserRewardData(owner) checkpoint signals -> reward rows, with the
//     amount read from the folded state's CHECKPOINTED to_claim (never the
//     accrual projection — the chain wrote the checkpoint, and accrual would
//     make every ledger dirty).
//
// Two classes of row the adapter cannot produce are synthesized here, because
// the chain wrote them and the fold owes them to gold:
//
//   - tombstones for PRE-WINDOW holdings: a Balance/Position entry removed
//     (or written to zero) whose creation predates the folded window never
//     entered the adapter's state, so its zero terminal rows come from the
//     entry KEY (owner, pool, tick bounds) — refusing to guess amounts, all
//     zeros, exactly what the chain said;
//   - the zero leg of an out-of-range concentrated position: the position is
//     live (liquidity > 0) but the current price puts one token's principal
//     at exactly zero; the absent-not-zero discipline in the adapter elides
//     the leg, but here zero IS the on-chain-derived value, so the missing
//     leg is completed with an explicit zero row.

type ammPositionKey struct {
	address string
	pool    string
	lo, hi  int32
}

// ammBookkeeping is the AMM emission's cross-ledger memory, held on the
// registration edge (like priorState; single-goroutine per Service.Run).
type ammBookkeeping struct {
	// zeroLP holds (owner, pool) classic-LP holdings whose zero terminal rows
	// were synthesized from entry keys (pre-window holdings). They stay part
	// of the book — the window-end snapshot re-emits them, mirroring the
	// reference fold's balance ledger, which keeps zeroed balances.
	zeroLP map[ammPositionKey]struct{}
	// removedRanges holds concentrated positions whose entry was REMOVED
	// on-chain. A removed range position is gone — the window-end snapshot
	// must not resurrect it (unlike a position merely written to zero).
	removedRanges map[ammPositionKey]struct{}
	// lastActiveLedger/lastActiveClose track the last ledger that produced
	// any AMM emission or routed protocol event — the ledger the window-end
	// snapshot stamps, so aquarius_positions_current reads end-of-window
	// truth without inventing a ledger the protocol never touched.
	lastActiveLedger int64
	lastActiveClose  time.Time
}

func newAMMBookkeeping() *ammBookkeeping {
	return &ammBookkeeping{
		zeroLP:        map[ammPositionKey]struct{}{},
		removedRanges: map[ammPositionKey]struct{}{},
	}
}

// ammEmission is one ledger's shaped AMM write set for one adapter.
type ammEmission struct {
	pools      []bindings.AMMPool
	components []bindings.AMMPositionComponent
	rewards    []bindings.AMMReward
}

func (e *ammEmission) empty() bool {
	return len(e.pools) == 0 && len(e.components) == 0 && len(e.rewards) == 0
}

// shapeAMMEmission computes the write-driven AMM rows for one folded ledger
// and advances the registration's AMM bookkeeping. prior/next are the
// adapter's accumulator before/after this ledger's fold; changes is the same
// per-ledger contract-data change set the fold consumed; transform produces
// the adapter's whole-state decomposition (called at most once, with no
// events — activities are not this path's concern).
func shapeAMMEmission(
	reg *AdapterRegistration,
	prior, next *bindings.LedgerState,
	changes []bindings.ContractDataChange,
	transform func() (*bindings.TransformOutput, error),
	ledgerSeq int64,
	closeTime time.Time,
) (*ammEmission, error) {
	out := &ammEmission{}
	if next == nil || len(next.AMMPools) == 0 {
		return out, nil
	}
	if reg.ammBook == nil {
		reg.ammBook = newAMMBookkeeping()
	}
	book := reg.ammBook

	nextPools := make(map[string]bindings.AMMPoolState, len(next.AMMPools))
	for _, p := range next.AMMPools {
		nextPools[p.ContractID] = p
	}

	// Dirty scoping (#66): an adapter reporting its per-fold touched position
	// identities (bindings.AMMDirtyPositionsProvider) lets every prior/next
	// diff below run over ONLY those identities, via binary search on the
	// key-sorted AMMPositions slices (DecodeState sorts by positionKey on
	// exit, and the checkpoint JSON round-trip preserves that order) — the
	// quiet-ledger cost drops from O(all accumulated positions) to
	// O(this ledger's changes). Without the capability the original full
	// scans run unchanged; that path doubles as the reference the dirty
	// equivalence test pins against.
	dirtyProvider, dirtyScoped := reg.Adapter.(bindings.AMMDirtyPositionsProvider)
	var priorPositions map[ammPositionKey]bindings.AMMPositionState
	var priorAt func(k ammPositionKey) (bindings.AMMPositionState, bool)
	if dirtyScoped {
		priorAt = func(k ammPositionKey) (bindings.AMMPositionState, bool) {
			if prior == nil {
				return bindings.AMMPositionState{}, false
			}
			return findAMMPosition(prior.AMMPositions, k)
		}
	} else {
		priorPositions = map[ammPositionKey]bindings.AMMPositionState{}
		if prior != nil {
			for _, p := range prior.AMMPositions {
				priorPositions[ammPositionKey{p.Address, p.PoolContractID, p.TickLower, p.TickUpper}] = p
			}
		}
		priorAt = func(k ammPositionKey) (bindings.AMMPositionState, bool) {
			p, ok := priorPositions[k]
			return p, ok
		}
	}

	// Signal pass over the raw entry writes.
	dirtyInstances := map[string]struct{}{}
	dirtyPositions := map[ammPositionKey]struct{}{}
	zeroLPCandidates := map[ammPositionKey]struct{}{}
	zeroRangeCandidates := map[ammPositionKey]struct{}{}
	type rewardWrite struct {
		address string
		pool    string
	}
	rewardWrites := []rewardWrite{}
	rewardSeen := map[rewardWrite]struct{}{}
	markReward := func(w rewardWrite) {
		if _, dup := rewardSeen[w]; !dup {
			rewardSeen[w] = struct{}{}
			rewardWrites = append(rewardWrites, w)
		}
	}
	for _, change := range changes {
		var key xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(change.KeyXDR, &key); err != nil {
			continue
		}
		if key.Type == xdr.ScValTypeScvLedgerKeyContractInstance {
			if _, isPool := nextPools[change.ContractID]; isPool {
				dirtyInstances[change.ContractID] = struct{}{}
			}
			continue
		}
		items, ok := scValVec(key)
		if !ok || len(items) == 0 {
			continue
		}
		sym, ok := items[0].GetSym()
		if !ok {
			continue
		}
		switch string(sym) {
		case "Balance":
			// LP share balances live on the share-token contract; the
			// curated token->pool map attributes them.
			poolID, isShare := reg.AMMShareTokens[change.ContractID]
			if !isShare {
				continue
			}
			var owner string
			for _, item := range items[1:] {
				if addr, ok := scValAddress(item); ok {
					owner = addr
					break
				}
			}
			if owner == "" {
				continue
			}
			k := ammPositionKey{owner, poolID, 0, 0}
			dirtyPositions[k] = struct{}{}
			if isOnChainRemoval(change.ChangeType) || scValAmountIsZero(change.ValueXDR) {
				zeroLPCandidates[k] = struct{}{}
			}
		case "Position":
			// Concentrated range position: (owner, tick_lower, tick_upper)
			// on the pool's own contract.
			if len(items) != 4 {
				continue
			}
			owner, ok := scValAddress(items[1])
			if !ok {
				continue
			}
			lo, okLo := items[2].GetI32()
			hi, okHi := items[3].GetI32()
			if !okLo || !okHi {
				continue
			}
			k := ammPositionKey{owner, change.ContractID, int32(lo), int32(hi)}
			dirtyPositions[k] = struct{}{}
			if isOnChainRemoval(change.ChangeType) {
				zeroRangeCandidates[k] = struct{}{}
				book.removedRanges[k] = struct{}{}
			} else {
				delete(book.removedRanges, k)
			}
		case "UserRewardData":
			if _, isPool := nextPools[change.ContractID]; !isPool {
				continue
			}
			var owner string
			for _, item := range items[1:] {
				if addr, ok := scValAddress(item); ok {
					owner = addr
					break
				}
			}
			if owner != "" {
				markReward(rewardWrite{owner, change.ContractID})
			}
		}
	}

	// Position state deltas (covers signals whose entry decode lives in the
	// adapter, e.g. value-changing balance writes the raw pass above also
	// caught, and reward checkpoints hydrated from config state).
	positionDirtyFields := func(a, b bindings.AMMPositionState) bool {
		return a.SharesRaw != b.SharesRaw ||
			a.LiquidityRaw != b.LiquidityRaw ||
			a.Principal0Raw != b.Principal0Raw ||
			a.Principal1Raw != b.Principal1Raw ||
			a.PendingFee0Raw != b.PendingFee0Raw ||
			a.PendingFee1Raw != b.PendingFee1Raw ||
			a.HadShares != b.HadShares
	}
	rewardCheckpointChanged := func(a, b bindings.AMMPositionState) bool {
		return a.PendingRewardRaw != b.PendingRewardRaw ||
			a.RewardPoolAccumulatedRaw != b.RewardPoolAccumulatedRaw
	}
	deltaStep := func(p bindings.AMMPositionState) {
		k := ammPositionKey{p.Address, p.PoolContractID, p.TickLower, p.TickUpper}
		before, existed := priorAt(k)
		if !existed || positionDirtyFields(before, p) {
			dirtyPositions[k] = struct{}{}
		}
		if (!existed && (p.PendingRewardRaw != "" || p.RewardPoolAccumulatedRaw != "")) ||
			(existed && rewardCheckpointChanged(before, p)) {
			markReward(rewardWrite{p.Address, p.PoolContractID})
		}
		// A holding that regained shares is no longer a zeroed pre-window
		// tombstone — stop re-emitting it at window end.
		if p.TickLower == 0 && p.TickUpper == 0 && p.SharesRaw != "" && p.SharesRaw != "0" {
			delete(book.zeroLP, ammPositionKey{p.Address, p.PoolContractID, 0, 0})
		}
	}
	if dirtyScoped {
		// Visit only the fold's touched identities, in the exact order the
		// full scan visits them (ascending positionKey), so markReward's
		// append order — and with it the emitted reward row order — is
		// byte-identical to the reference path. An untouched position cannot
		// pass either delta test (before == p field for field), so scoping
		// the visit to the touched superset changes nothing but cost. A
		// touched key absent from next (an instance-level pool teardown)
		// contributes no delta — its removal signals came from the raw
		// change pass above. The zeroLP delete only fires for visited keys;
		// a stale zeroLP entry whose holding is live again is filtered at
		// window end by its kept components (shapeAMMWindowEnd), so the
		// emitted rows stay identical there too.
		for _, k := range dedupedSortedDirtyKeys(dirtyProvider.LastDirtyAMMPositions()) {
			if p, ok := findAMMPosition(next.AMMPositions, k); ok {
				deltaStep(p)
			}
		}
	} else {
		for _, p := range next.AMMPositions {
			deltaStep(p)
		}
	}

	if len(dirtyInstances) == 0 && len(dirtyPositions) == 0 && len(rewardWrites) == 0 {
		return out, nil
	}

	decomposed, err := transform()
	if err != nil {
		return nil, err
	}

	for _, pool := range decomposed.AMMPools {
		if _, dirty := dirtyInstances[pool.ContractID]; !dirty {
			continue
		}
		out.pools = append(out.pools, enrichAMMPool(pool, nextPools[pool.ContractID]))
	}

	emitted := map[ammPositionKey][]bindings.AMMPositionComponent{}
	for _, c := range decomposed.AMMComponents {
		k := componentKey(c)
		if _, dirty := dirtyPositions[k]; dirty {
			emitted[k] = append(emitted[k], c)
		}
	}
	out.components = flattenComponents(emitted, nextPools)

	// Pre-window tombstones: a zero candidate that produced no component has
	// no state behind it — synthesize the zero terminal rows from the key.
	for k := range zeroLPCandidates {
		if len(emitted[k]) > 0 {
			book.zeroLP[k] = struct{}{}
			continue
		}
		rows := synthesizeZeroComponents(k, "lp_principal", nextPools, reg.ProtocolID, ledgerSeq, closeTime)
		if len(rows) > 0 {
			out.components = append(out.components, rows...)
			book.zeroLP[k] = struct{}{}
		}
	}
	for k := range zeroRangeCandidates {
		if len(emitted[k]) > 0 {
			continue
		}
		out.components = append(out.components,
			synthesizeZeroComponents(k, "range_principal", nextPools, reg.ProtocolID, ledgerSeq, closeTime)...)
	}

	// Reward rows come from state, not from the transform output: the
	// transform projects the ACCRUED pending reward, while the gold row is
	// the checkpointed to_claim the chain wrote.
	var nextByPair map[rewardWrite][]bindings.AMMPositionState
	if !dirtyScoped {
		nextByPair = map[rewardWrite][]bindings.AMMPositionState{}
		for _, p := range next.AMMPositions {
			pair := rewardWrite{p.Address, p.PoolContractID}
			nextByPair[pair] = append(nextByPair[pair], p)
		}
	}
	for _, w := range rewardWrites {
		var candidates []bindings.AMMPositionState
		if dirtyScoped {
			// The key-sorted slice keeps one (pool, address) pair's positions
			// contiguous; the range scan yields them in the same order the
			// full nextByPair build would.
			candidates = ammPairPositions(next.AMMPositions, w.address, w.pool)
		} else {
			candidates = nextByPair[w]
		}
		var chosen *bindings.AMMPositionState
		for i := range candidates {
			c := candidates[i]
			if c.PendingRewardRaw == "" && c.RewardPoolAccumulatedRaw == "" {
				continue
			}
			k := ammPositionKey{c.Address, c.PoolContractID, c.TickLower, c.TickUpper}
			before, existed := priorAt(k)
			if !existed || rewardCheckpointChanged(before, c) {
				chosen = &candidates[i]
				break
			}
			if chosen == nil {
				chosen = &candidates[i]
			}
		}
		if chosen == nil || chosen.PendingRewardRaw == "" {
			continue
		}
		rewardToken := strings.TrimSpace(chosen.RewardTokenID)
		if rewardToken == "" {
			rewardToken = strings.TrimSpace(nextPools[w.pool].RewardTokenID)
		}
		if rewardToken == "" {
			rewardToken = reg.AMMRewardAsset
		}
		if rewardToken == "" {
			// No pinned fallback and the window never named the token:
			// refuse rather than fabricate a NOT NULL reward_token.
			continue
		}
		out.rewards = append(out.rewards, bindings.AMMReward{
			ID:             chosen.Address + "|" + w.pool + "|" + rewardToken,
			Address:        chosen.Address,
			Protocol:       reg.ProtocolID,
			PoolContractID: w.pool,
			RewardTokenID:  rewardToken,
			RewardKind:     "aqua",
			AmountRaw:      chosen.PendingRewardRaw,
			LedgerSeq:      ledgerSeq,
			Timestamp:      closeTime.UTC(),
		})
	}

	if !out.empty() {
		book.lastActiveLedger = ledgerSeq
		book.lastActiveClose = closeTime.UTC()
	}
	return out, nil
}

// shapeAMMWindowEnd emits the window-end snapshot: every live holding at the
// last active ledger, so the positions-current view reads end-of-window truth
// rather than each holding's last write. Removed range positions stay gone;
// zeroed pre-window LP holdings are re-emitted (their zero IS the current
// truth). Idempotent against rows already written at that ledger — the
// persist upserts on the row identity.
func shapeAMMWindowEnd(reg *AdapterRegistration) (*ammEmission, int64, time.Time, error) {
	out := &ammEmission{}
	book := reg.ammBook
	state := reg.priorState
	if book == nil || book.lastActiveLedger == 0 || state == nil || len(state.AMMPools) == 0 {
		return out, 0, time.Time{}, nil
	}
	decomposed, err := reg.Adapter.Transform(bindings.TransformInput{
		LedgerSeq: book.lastActiveLedger,
		CloseTime: book.lastActiveClose,
		State:     state,
	})
	if err != nil {
		return nil, 0, time.Time{}, err
	}
	pools := make(map[string]bindings.AMMPoolState, len(state.AMMPools))
	for _, p := range state.AMMPools {
		pools[p.ContractID] = p
	}
	kept := map[ammPositionKey][]bindings.AMMPositionComponent{}
	for _, c := range decomposed.AMMComponents {
		k := componentKey(c)
		if _, removed := book.removedRanges[k]; removed {
			continue
		}
		kept[k] = append(kept[k], c)
	}
	out.components = flattenComponents(kept, pools)
	for k := range book.zeroLP {
		if len(kept[k]) > 0 {
			continue
		}
		out.components = append(out.components,
			synthesizeZeroComponents(k, "lp_principal", pools, reg.ProtocolID, book.lastActiveLedger, book.lastActiveClose)...)
	}
	return out, book.lastActiveLedger, book.lastActiveClose, nil
}

// ammSortKey renders a position identity in the exact form the adapters'
// positionKey functions sort AMMPositions by on DecodeState exit —
// "pool|address|lo|hi" with %d-formatted ticks. Binary searches over those
// slices MUST compare with this same string form: tick ordering under it is
// lexicographic ("10" sorts before "2"), not numeric, and matching the
// producer's comparator is what makes the searches sound. Soroswap sorts by
// "pool|address" without the tick suffix, which orders identically because
// contract IDs and addresses are fixed-width strkeys (no prefix collisions)
// and every soroswap position carries (0, 0) bounds.
func ammSortKey(pool, address string, lo, hi int32) string {
	return fmt.Sprintf("%s|%s|%d|%d", pool, address, lo, hi)
}

// findAMMPosition binary-searches a positionKey-sorted AMMPositions slice for
// one identity. O(log n) per lookup, allocation-light — the dirty-scoped
// replacement for building a full map over the slice every ledger.
func findAMMPosition(list []bindings.AMMPositionState, k ammPositionKey) (bindings.AMMPositionState, bool) {
	target := ammSortKey(k.pool, k.address, k.lo, k.hi)
	i := sort.Search(len(list), func(i int) bool {
		p := list[i]
		return ammSortKey(p.PoolContractID, p.Address, p.TickLower, p.TickUpper) >= target
	})
	if i < len(list) {
		p := list[i]
		if p.PoolContractID == k.pool && p.Address == k.address && p.TickLower == k.lo && p.TickUpper == k.hi {
			return p, true
		}
	}
	return bindings.AMMPositionState{}, false
}

// ammPairPositions returns the contiguous run of positions one (address,
// pool) pair holds in a positionKey-sorted slice — every tick range of a
// concentrated owner, or the single classic holding. O(log n + hits).
func ammPairPositions(list []bindings.AMMPositionState, address, pool string) []bindings.AMMPositionState {
	prefix := pool + "|" + address + "|"
	start := sort.Search(len(list), func(i int) bool {
		p := list[i]
		return ammSortKey(p.PoolContractID, p.Address, p.TickLower, p.TickUpper) >= prefix
	})
	end := start
	for end < len(list) && list[end].PoolContractID == pool && list[end].Address == address {
		end++
	}
	return list[start:end]
}

// dedupedSortedDirtyKeys collapses an adapter's per-fold dirty set (which may
// carry duplicates — one identity touched by several writes in one ledger)
// into unique ammPositionKeys ordered ascending by the slices' sort key, the
// order the reference full scan visits positions in.
func dedupedSortedDirtyKeys(dirty []bindings.DirtyAMMPosition) []ammPositionKey {
	if len(dirty) == 0 {
		return nil
	}
	seen := make(map[ammPositionKey]struct{}, len(dirty))
	keys := make([]ammPositionKey, 0, len(dirty))
	for _, d := range dirty {
		k := ammPositionKey{d.Address, d.PoolContractID, d.TickLower, d.TickUpper}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return ammSortKey(keys[i].pool, keys[i].address, keys[i].lo, keys[i].hi) <
			ammSortKey(keys[j].pool, keys[j].address, keys[j].lo, keys[j].hi)
	})
	return keys
}

// componentKey maps a decomposed component back to its position identity.
func componentKey(c bindings.AMMPositionComponent) ammPositionKey {
	k := ammPositionKey{c.Address, c.PoolContractID, 0, 0}
	if c.TickLower != nil {
		k.lo = *c.TickLower
	}
	if c.TickUpper != nil {
		k.hi = *c.TickUpper
	}
	return k
}

// flattenComponents orders the per-position component groups and completes
// the zero leg of out-of-range concentrated positions: a live range position
// always carries BOTH token legs in gold — when the current price zeroes one
// side, that zero is chain-derived truth, not an absent value.
func flattenComponents(groups map[ammPositionKey][]bindings.AMMPositionComponent, pools map[string]bindings.AMMPoolState) []bindings.AMMPositionComponent {
	var outRows []bindings.AMMPositionComponent
	for k, rows := range groups {
		var rangeLegs []bindings.AMMPositionComponent
		for _, c := range rows {
			if c.ComponentKind == "range_principal" {
				rangeLegs = append(rangeLegs, c)
			}
		}
		if len(rangeLegs) == 1 {
			pool, ok := pools[k.pool]
			if ok && len(pool.Tokens) >= 2 {
				present := rangeLegs[0]
				for _, t := range pool.Tokens[:2] {
					if t.AssetID == present.AssetID {
						continue
					}
					missing := present
					missing.AssetID = t.AssetID
					missing.AmountRaw = "0"
					rows = append(rows, missing)
				}
			}
		}
		outRows = append(outRows, rows...)
	}
	return outRows
}

// synthesizeZeroComponents builds the zero terminal rows for a holding whose
// entry the chain removed (or zeroed) but whose creation predates the folded
// window — no state exists, so the rows carry exactly what the key names:
// the owner, the pool's tokens, the tick bounds, and zero.
func synthesizeZeroComponents(k ammPositionKey, kind string, pools map[string]bindings.AMMPoolState, protocol string, ledgerSeq int64, closeTime time.Time) []bindings.AMMPositionComponent {
	pool, ok := pools[k.pool]
	if !ok || len(pool.Tokens) == 0 {
		// The pool itself never folded — without its token list even a zero
		// row would be a guess. Refuse; the reference skips these too.
		return nil
	}
	tokens := pool.Tokens
	if kind == "range_principal" && len(tokens) > 2 {
		tokens = tokens[:2]
	}
	var lower, upper *int32
	if kind == "range_principal" {
		lo, hi := k.lo, k.hi
		lower, upper = &lo, &hi
	}
	rows := make([]bindings.AMMPositionComponent, 0, len(tokens))
	for _, t := range tokens {
		rows = append(rows, bindings.AMMPositionComponent{
			Address:        k.address,
			Protocol:       protocol,
			PoolContractID: k.pool,
			ComponentKind:  kind,
			AssetID:        t.AssetID,
			AmountRaw:      "0",
			ShareAmountRaw: "0",
			TickLower:      lower,
			TickUpper:      upper,
			LedgerSeq:      ledgerSeq,
			Timestamp:      closeTime.UTC(),
			Metadata:       map[string]string{"closed": "true", "pre_window_holding": "true"},
		})
	}
	return rows
}

// enrichAMMPool lifts the pool-state columns the neutral AMMPool output shape
// does not carry (reward machinery, concentrated fee-growth accumulators)
// into the row's Metadata, where the persist collector reads them back out
// into their dedicated gold columns.
func enrichAMMPool(pool bindings.AMMPool, state bindings.AMMPoolState) bindings.AMMPool {
	meta := map[string]string{}
	for k, v := range pool.Metadata {
		meta[k] = v
	}
	set := func(key, value string) {
		if strings.TrimSpace(value) != "" {
			meta[key] = value
		}
	}
	set("fee_growth_global_0_x128", state.FeeGrowthGlobal0X128)
	set("fee_growth_global_1_x128", state.FeeGrowthGlobal1X128)
	set("reward_tps", state.RewardTpsRaw)
	set("reward_expired_at", state.RewardExpiredAtRaw)
	set("reward_accumulated", state.RewardAccumulatedRaw)
	set("reward_last_time", state.RewardLastTimeRaw)
	set("working_supply", state.WorkingSupplyRaw)
	set("reward_token", state.RewardTokenID)
	pool.Metadata = meta
	return pool
}

// isOnChainRemoval reports whether a ChangeType names a genuine CAP-23
// LEDGER_ENTRY_REMOVED (the extract threads the xdr enum's .String() form,
// "LedgerEntryChangeTypeLedgerEntryRemoved"; fixtures use the short
// "Removed"). TTL lapses and evictions are NOT removals — the holder still
// owns the entry.
func isOnChainRemoval(changeType string) bool {
	return strings.HasSuffix(changeType, "Removed")
}

// scValAmountIsZero reports whether a base64 ScVal is a token-amount zero
// (i128 or u128). Undecodable or differently shaped values report false —
// only an explicit on-chain zero may become a tombstone signal.
func scValAmountIsZero(valueXDR *string) bool {
	if valueXDR == nil {
		return false
	}
	var v xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(*valueXDR, &v); err != nil {
		return false
	}
	if parts, ok := v.GetI128(); ok {
		return parts.Lo == 0 && parts.Hi == 0
	}
	if parts, ok := v.GetU128(); ok {
		return parts.Lo == 0 && parts.Hi == 0
	}
	return false
}

// recoverAquariusAdminActivities rescues vocabulary-approved admin events the
// adapter quarantined for lacking a user address (reason
// aquarius_event_missing_user): pool-global and router-admin operations carry
// no wallet, and the activity feed attributes them to the emitting contract
// itself. Only the payload-free admin names are recovered — an event whose
// row would need a decoded asset or amount stays quarantined.
func recoverAquariusAdminActivities(output *bindings.TransformOutput, closeTime time.Time) {
	adminNames := map[string]struct{}{
		"config_rewards":  {},
		"add_pool":        {},
		"update_reserves": {},
		"pool_state":      {},
	}
	keptQuarantine := output.Quarantine[:0]
	for _, q := range output.Quarantine {
		if q.Reason != "aquarius_event_missing_user" {
			keptQuarantine = append(keptQuarantine, q)
			continue
		}
		var event xdr.ContractEvent
		name := ""
		if err := xdr.SafeUnmarshal(q.RawEvent, &event); err == nil {
			if v0, ok := event.Body.GetV0(); ok && len(v0.Topics) > 0 {
				if sym, ok := v0.Topics[0].GetSym(); ok {
					name = string(sym)
				}
			}
		}
		if _, admin := adminNames[name]; !admin {
			keptQuarantine = append(keptQuarantine, q)
			continue
		}
		output.Activities = append(output.Activities, bindings.Activity{
			Address:      q.ContractID,
			ActivityType: contracts.ActivityType(name),
			ContractID:   q.ContractID,
			TxHash:       q.TxHash,
			LedgerSeq:    q.LedgerSeq,
			EventIndex:   q.EventIndex,
			Timestamp:    closeTime.UTC(),
			Metadata:     map[string]string{"attributed_to_contract": "true"},
		})
	}
	output.Quarantine = keptQuarantine
}

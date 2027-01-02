package relay

// Entry-write enrollment (Refs #81). Gold visibility for position holders is
// leg-driven: buildUserPositionsForPending explodes a Positions entry into
// per-(asset, position_type) legs, and an entry whose maps are all empty at
// every ledger close yields ZERO legs — the holder never enters
// LedgerState.Users, so no snapshot/current/summary row ever names it. The
// fold's per-ledger dirty set (bindings.DirtyPositionsProvider) reports every
// (address, pool) whose Positions ENTRY was touched, empty-map writes
// included; this file turns that set into blend_position_entries rows so
// entry-holders-without-legs finally have a gold surface.

import (
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/stellar/go-stellar-sdk/xdr"
)

const (
	entryStatusLive     = "live"
	entryStatusArchived = "archived"
	entryStatusRemoved  = "removed"
)

// positionEntryWrites adjudicates each dirty (address, pool) pair against the
// freshly folded state: pair present with Archived=false -> 'live'; present
// with Archived=true (TTL lapse / network eviction — restorable, still owned)
// -> 'archived'; absent (an explicit on-chain LEDGER_ENTRY_REMOVED purge) ->
// 'removed'. next.PendingUserPositions is the adjudication basis — it is the
// raw ENTRY carry, retaining empty-map holders that never reach next.Users.
//
// Partial-state caveat: when the fold starts from carried state that predates
// an entry's creation, an eviction of that never-seen pair reports as a
// Removal (lidapters blend applyDelete marks the pair dirty before its
// hadPrior check), so the entry records 'removed' where ground truth is
// 'archived'. A full-history fold never hits this, and a later RESTORE of the
// entry flips it back to 'live'.
//
// The builder emits PendingUserPositions sorted by (Address, PoolContractID)
// (blend's build()), and the fold-checkpoint round-trip preserves order, so
// lookup is a binary search: O(dirty * log entries). Output is sorted by
// (address, contract) for deterministic persist order.
func positionEntryWrites(dirty []bindings.DirtyPosition, next *bindings.LedgerState, protocol string, ledgerSeq int64) []orion.PositionEntryWrite {
	if len(dirty) == 0 {
		return nil
	}
	var pending []contracts.PendingUserPosition
	if next != nil {
		pending = next.PendingUserPositions
	}
	out := make([]orion.PositionEntryWrite, 0, len(dirty))
	for _, d := range dirty {
		status := entryStatusRemoved
		i := sort.Search(len(pending), func(i int) bool {
			if pending[i].Address != d.Address {
				return pending[i].Address >= d.Address
			}
			return pending[i].PoolContractID >= d.PoolContractID
		})
		if i < len(pending) && pending[i].Address == d.Address && pending[i].PoolContractID == d.PoolContractID {
			if pending[i].Archived {
				status = entryStatusArchived
			} else {
				status = entryStatusLive
			}
		}
		out = append(out, orion.PositionEntryWrite{
			Address:   d.Address,
			Protocol:  protocol,
			Contract:  d.PoolContractID,
			LedgerSeq: ledgerSeq,
			Status:    status,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Address != out[j].Address {
			return out[i].Address < out[j].Address
		}
		return out[i].Contract < out[j].Contract
	})
	return out
}

// PositionsKeyAddress decodes a contract-data key and, when it is a Blend user
// Positions key — Vec[Symbol("Positions"), Address] — returns the holder's
// address. Shared by the backfill tool (cmd/backfill-entries) and the golden
// fixture tests; the live fold never needs it (lidapters decodes the key
// itself and reports the pair through the dirty set).
func PositionsKeyAddress(keyXDR string) (string, bool) {
	var key xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(keyXDR, &key); err != nil {
		return "", false
	}
	vec, ok := key.GetVec()
	if !ok || vec == nil || len(*vec) != 2 {
		return "", false
	}
	sym, ok := (*vec)[0].GetSym()
	if !ok || string(sym) != "Positions" {
		return "", false
	}
	addr, ok := (*vec)[1].GetAddress()
	if !ok {
		return "", false
	}
	encoded, err := addr.String()
	if err != nil {
		return "", false
	}
	return encoded, true
}

// PositionEntryStatusFromChange adjudicates one raw Positions-entry change the
// same way lidapters' fold disposes of it (blend/state.go apply/applyDelete):
// a live write is 'live'; an explicit on-chain delete (ChangeType ending in
// "Removed") is 'removed'; anything else not-live — a synthesized "evicted"
// change or a TTL-lapsed write — is 'archived'. The backfill's status machine.
func PositionEntryStatusFromChange(change bindings.ContractDataChange, ledgerSeq int64) string {
	live := change.Live && change.ValueXDR != nil
	if change.LiveUntilLedgerSeq != nil && int64(*change.LiveUntilLedgerSeq) < ledgerSeq {
		live = false
	}
	if live {
		return entryStatusLive
	}
	if strings.HasSuffix(change.ChangeType, "Removed") {
		return entryStatusRemoved
	}
	return entryStatusArchived
}

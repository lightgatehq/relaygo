package relay

import (
	"log/slog"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/observability"
)

// temporaryStateProjector is the local, structural view of the
// ProjectTemporaryStateChanges method blend.Adapter exposes (lidapters
// V1-04). Kept local rather than imported from bindings for the same reason
// as dirtyPositionsProjector (emission.go): it is a blend-specific
// capability, and Go's structural typing lets any adapter satisfying this
// exact signature opt in without the relay importing the blend package here.
type temporaryStateProjector interface {
	ProjectTemporaryStateChanges(state *bindings.LedgerState, changes []bindings.TemporaryStateChange, ledgerSeq int64, closeTime time.Time) *bindings.TransformOutput
}

// emitTemporaryStateChanges reads the adapter's most recent per-ledger
// auction/queued-reserve transition set
// (bindings.TemporaryStateChangesProvider.LastTemporaryStateChanges,
// populated as a side effect of the DecodeState call the fold already ran
// this ledger) and projects it into lifecycle rows against the freshly folded
// state: active rows carry the payload, removals carry stable identity with
// no payload (the adapter records not-live, never a fabricated outcome).
//
// The transitions come from the changed ledger keys, never from diffing
// complete previous/current state slices — a removal is reportable even when
// the replay never observed the entry's create (the bounded-replay case).
//
// ok is false when the adapter implements neither half of the capability; the
// caller then emits nothing for the entity (older adapters keep their
// pre-V1-04 behavior: no temporary-state gold at all).
func emitTemporaryStateChanges(adapter ProtocolAdapter, state *bindings.LedgerState, ledgerSeq int64, closeTime time.Time) (auctions []bindings.AuctionLifecycle, queued []bindings.QueuedReserveLifecycle, ok bool) {
	provider, isProvider := adapter.(bindings.TemporaryStateChangesProvider)
	projector, isProjector := adapter.(temporaryStateProjector)
	if !isProvider || !isProjector {
		return nil, nil, false
	}
	changes := provider.LastTemporaryStateChanges()
	if len(changes) == 0 {
		return nil, nil, true
	}
	out := projector.ProjectTemporaryStateChanges(state, changes, ledgerSeq, closeTime)
	if out == nil {
		return nil, nil, true
	}
	return out.AuctionLifecycle, out.QueuedReserveLifecycle, true
}

// emitDecodeDiagnostics consumes the adapter's most recent skipped-leg
// diagnostics (bindings.DecodeDiagnosticsProvider.LastDecodeDiagnostics,
// populated by the same DecodeState call) IMMEDIATELY after the fold, before
// the next ledger overwrites them: one structured WARN per record and one
// increment of lightgate_relay_position_legs_unmapped_reserve_total per
// (adapter, reason). Pool/address/index stay log fields, never metric labels
// — the label cardinality stays bounded no matter how many distinct pools or
// users hit the gap.
func emitDecodeDiagnostics(logger *slog.Logger, metrics *observability.RelayMetrics, adapter ProtocolAdapter, adapterID string) {
	provider, ok := adapter.(bindings.DecodeDiagnosticsProvider)
	if !ok {
		return
	}
	for _, d := range provider.LastDecodeDiagnostics() {
		logger.Warn("position leg skipped: reserve index unresolvable",
			"adapter", adapterID,
			"reason", d.Code,
			"ledger", d.LedgerSeq,
			"pool", d.PoolContractID,
			"address", d.Address,
			"position_type", d.PositionType,
			"reserve_index", d.ReserveIndex,
			"amount_raw", d.AmountRaw,
			"candidate_asset_ids", d.CandidateAssetIDs)
		if metrics != nil && metrics.PositionLegsUnmappedReserve != nil {
			metrics.PositionLegsUnmappedReserve.WithLabelValues(adapterID, d.Code).Inc()
		}
	}
}

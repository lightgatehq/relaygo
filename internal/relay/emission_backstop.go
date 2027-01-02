package relay

import (
	"fmt"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
)

// The affected-backstop dirty seam (V1-09 D-10, relay#60, lidapters#31):
// dirty mode strips state.Backstops before Transform (stateWithoutUserScope),
// so without this seam a backstop position is re-emitted only in full mode —
// a Comet reserve/supply write, a linked BLND/USDC price tick, or a backstop
// balance write would never revalue the holder's gold row. emitDirtyBackstops
// projects exactly the adapter-reported affected pairs (O(affected holders))
// and leaves every other position alone: a lending reserve tick emits nothing
// here, and a Comet/price tick emits no lending rows.

// dirtyBackstopsProjector is the local, structural view of the
// ProjectBackstopPositions method blend.Adapter exposes. Kept local rather
// than imported from bindings for the same reason as dirtyPositionsProjector:
// it is a blend-specific capability, and Go's structural typing lets any
// adapter satisfying this exact signature opt in.
type dirtyBackstopsProjector interface {
	ProjectBackstopPositions(state *bindings.LedgerState, dirty []bindings.DirtyBackstop, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error)
}

// adapterSupportsDirtyBackstopEmission reports whether the adapter implements
// both halves of the affected-backstop capability: the per-ledger dirty set
// (bindings.DirtyBackstopsProvider) and the per-pair projection
// (ProjectBackstopPositions).
func adapterSupportsDirtyBackstopEmission(adapter ProtocolAdapter) bool {
	_, isProvider := adapter.(bindings.DirtyBackstopsProvider)
	_, isProjector := adapter.(dirtyBackstopsProjector)
	return isProvider && isProjector
}

// emitDirtyBackstops projects the adapter's most recent affected-backstop set
// (populated as a side effect of the DecodeState the fold already ran this
// ledger) into gold Position rows. Only Positions are consumed from the
// projection: a PositionSummary computed from a backstop-only state would
// carry just the backstop leg of each address — a mixed-vintage total that
// must never reach gold (D-06), so lidapters drops Summaries from the
// projection and this function does not resurrect them.
//
// A DirtyRemoval pair has no row in the freshly folded state, so the
// projection emits nothing for it; this function synthesizes the same
// zero-amount, status=closed tombstone shape emitDirtyPositions uses, keyed
// by the stable backstop leg identity (address, pool, blend_backstop_lp,
// backstop) — the only key a backstop pair can hold.
//
// ok is false when the adapter does not implement the capability; the caller
// then skips the seam entirely (older adapters keep today's behavior).
func emitDirtyBackstops(adapter ProtocolAdapter, state *bindings.LedgerState, ledgerSeq int64, closeTime time.Time, protocol string) (positions []bindings.Position, ok bool, err error) {
	provider, isProvider := adapter.(bindings.DirtyBackstopsProvider)
	projector, isProjector := adapter.(dirtyBackstopsProjector)
	if !isProvider || !isProjector {
		return nil, false, nil
	}
	dirty := provider.LastDirtyBackstops()
	if len(dirty) == 0 {
		return nil, true, nil
	}
	out, perr := projector.ProjectBackstopPositions(state, dirty, ledgerSeq, closeTime)
	if perr != nil {
		return nil, false, perr
	}
	positions = append(positions, out.Positions...)
	for _, d := range dirty {
		if d.Kind != bindings.DirtyRemoval {
			continue
		}
		positions = append(positions, bindings.Position{
			Address:      d.Address,
			Protocol:     protocol,
			ContractID:   d.PoolContractID,
			AssetID:      "blend_backstop_lp",
			PositionType: contracts.PositionTypeBackstop,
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
	return positions, true, nil
}

package relay

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/lightgatehq/lidapters/bindings"
	"github.com/lightgatehq/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/prometheus/client_golang/prometheus"
)

// foldScriptedBackstopAdapter extends the lending-dirty scripted adapter with
// the affected-backstop capability (V1-09 D-10): scripted per-ledger
// DirtyBackstop sets plus a ProjectBackstopPositions that re-projects exactly
// the scripted pairs from state.Backstops.
type foldScriptedBackstopAdapter struct {
	foldScriptedAdapter
	dirtyBackstopsByLedger map[int64][]bindings.DirtyBackstop
	lastDirtyBackstops     []bindings.DirtyBackstop
	projectedBackstopDirty [][]bindings.DirtyBackstop
}

func (a *foldScriptedBackstopAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	a.lastDirtyBackstops = a.dirtyBackstopsByLedger[ledgerSeq]
	return a.foldScriptedAdapter.DecodeState(prior, changes, ledgerSeq)
}

func (a *foldScriptedBackstopAdapter) LastDirtyBackstops() []bindings.DirtyBackstop {
	return a.lastDirtyBackstops
}

func (a *foldScriptedBackstopAdapter) ProjectBackstopPositions(state *bindings.LedgerState, dirty []bindings.DirtyBackstop, ledgerSeq int64, closeTime time.Time) (*bindings.TransformOutput, error) {
	a.projectedBackstopDirty = append(a.projectedBackstopDirty, dirty)
	out := &bindings.TransformOutput{LedgerSeq: ledgerSeq}
	if state == nil {
		return out, nil
	}
	want := map[[2]string]struct{}{}
	for _, d := range dirty {
		if d.Kind != bindings.DirtyUpsert {
			continue
		}
		want[[2]string{d.Address, d.PoolContractID}] = struct{}{}
	}
	for _, b := range state.Backstops {
		if _, ok := want[[2]string{b.Address, b.PoolContractID}]; !ok {
			continue
		}
		out.Positions = append(out.Positions, bindings.Position{
			Address:      b.Address,
			Protocol:     "blend",
			ContractID:   b.PoolContractID,
			AssetID:      "blend_backstop_lp",
			PositionType: contracts.PositionTypeBackstop,
			ShareAmount:  b.UserSharesRaw,
			AssetAmount:  b.UserSharesRaw,
			LedgerSeq:    ledgerSeq,
			Timestamp:    closeTime,
		})
	}
	return out, nil
}

func positionsAtLedger(persisted []orion.LedgerPersist, ledger int64) []bindings.Position {
	var out []bindings.Position
	for _, lp := range persisted {
		if lp.LedgerSeq != ledger {
			continue
		}
		for _, w := range lp.Writes {
			if w.Output != nil {
				out = append(out, w.Output.Positions...)
			}
		}
	}
	return out
}

// backstopEmissionTestService is dirtyEmissionTestService for the
// backstop-capable scripted adapter (the lending harness takes the embedded
// base type concretely, so it cannot be reused directly).
func backstopEmissionTestService(t *testing.T, adapter *foldScriptedBackstopAdapter, emissionMode string) (*Service, *[]orion.LedgerPersist) {
	t.Helper()
	registry := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	registry.add(&AdapterRegistration{
		ProtocolID: "blend",
		AdapterID:  "blend",
		Adapter:    adapter,
		Projector:  state.NewProjector(adapter, "test"),
	})
	persisted := &[]orion.LedgerPersist{}
	svc := &Service{
		Config: &config.RelayConfig{
			Mode:         "replay",
			EmissionMode: emissionMode,
			Replay:       config.RelayReplayConfig{StartLedger: 10, EndLedger: 13, BatchSize: 10},
			Cursor:       config.RelayCursorConfig{Name: "test", Kind: "event_backfill"},
		},
		Registry: registry,
		Router:   NewRouter(registry),
		Metrics:  observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:   &observability.HealthState{},
		Logger:   slog.New(slog.DiscardHandler),
		persistBatchFn: func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
			*persisted = append(*persisted, batch...)
			return nil
		},
	}
	return svc, persisted
}

// TestDirtyBackstopEmission pins the D-10 fan-out contract at the service
// level, driving the REAL processBundlePre:
//
//   - a Comet/price tick (backstop-dirty only, lending set empty) emits
//     exactly the linked holders' backstop rows — as a state-only write on an
//     event-less ledger — and NO lending positions;
//   - a reserve-only tick (both sets empty) emits nothing;
//   - a holder balance write emits one holder; a removal emits the closed
//     tombstone keyed by the stable backstop leg identity;
//   - emission_mode: full emits nothing from the seam on event-less ledgers.
func TestDirtyBackstopEmission(t *testing.T) {
	t.Parallel()
	const cpool = "CPOOL"
	holderA := contracts.BackstopPosition{Address: "GHOLDERA", PoolContractID: cpool, UserSharesRaw: "500"}
	holderB := contracts.BackstopPosition{Address: "GHOLDERB", PoolContractID: cpool, UserSharesRaw: "100"}

	adapter := &foldScriptedBackstopAdapter{
		foldScriptedAdapter: foldScriptedAdapter{
			statesByLedger: map[int64]*bindings.LedgerState{
				10: {Backstops: []contracts.BackstopPosition{holderA, holderB}},
				11: {Backstops: []contracts.BackstopPosition{holderA, holderB}},
				12: {Backstops: []contracts.BackstopPosition{holderA}},
				// Ledger 13: holder B's UserBalance removed on-chain.
				13: {Backstops: []contracts.BackstopPosition{holderA}},
			},
			dirtyByLedger: map[int64][]bindings.DirtyPosition{
				// No ledger touches a lending pair: the whole point is that a
				// Comet/price tick never fans out to lending positions.
			},
		},
		dirtyBackstopsByLedger: map[int64][]bindings.DirtyBackstop{
			// Comet reserve/supply write: every linked holder.
			10: {
				{Address: "GHOLDERA", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
				{Address: "GHOLDERB", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
			},
			// 11: a reserve-only tick — nothing backstop-dirty.
			// 12: one holder's own UserBalance write.
			12: {
				{Address: "GHOLDERA", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
			},
			// 13: holder B's entry removed on-chain.
			13: {
				{Address: "GHOLDERB", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
			},
		},
	}

	svc, persisted := backstopEmissionTestService(t, adapter, "")

	for seq := int64(10); seq <= 13; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", seq, err)
		}
	}

	// Ledger 10 (Comet tick): exactly the two linked holders' backstop rows,
	// no lending rows, no other pairs.
	got := positionsAtLedger(*persisted, 10)
	if len(got) != 2 {
		t.Fatalf("ledger 10 must emit exactly the two linked holders, got %+v", got)
	}
	for _, p := range got {
		if p.PositionType != contracts.PositionTypeBackstop || p.AssetID != "blend_backstop_lp" {
			t.Fatalf("ledger 10 emitted a non-backstop row: %+v", p)
		}
		if p.Metadata["status"] == "closed" {
			t.Fatalf("ledger 10 emitted a tombstone for a live holder: %+v", p)
		}
	}

	// Ledger 11 (reserve-only tick): nothing at all.
	if got := positionsAtLedger(*persisted, 11); len(got) != 0 {
		t.Fatalf("ledger 11 must emit nothing, got %+v", got)
	}

	// Ledger 12 (one holder's balance write): exactly that holder.
	got = positionsAtLedger(*persisted, 12)
	if len(got) != 1 || got[0].Address != "GHOLDERA" {
		t.Fatalf("ledger 12 must emit only GHOLDERA, got %+v", got)
	}

	// Ledger 13 (removal): the closed tombstone at the stable backstop leg
	// identity, zero-amount, closed_at_ledger stamped.
	got = positionsAtLedger(*persisted, 13)
	if len(got) != 1 {
		t.Fatalf("ledger 13 must emit exactly the removal tombstone, got %+v", got)
	}
	tomb := got[0]
	if tomb.Address != "GHOLDERB" || tomb.AssetID != "blend_backstop_lp" || tomb.PositionType != contracts.PositionTypeBackstop {
		t.Fatalf("tombstone identity wrong: %+v", tomb)
	}
	if tomb.Metadata["status"] != "closed" || tomb.ShareAmount != "0" || tomb.Metadata["closed_at_ledger"] != "13" {
		t.Fatalf("tombstone shape wrong: %+v", tomb)
	}

	// emission_mode: full — the seam stays silent on event-less ledgers (the
	// whole-state Transform owns backstop rows there).
	adapterFull := &foldScriptedBackstopAdapter{
		foldScriptedAdapter: foldScriptedAdapter{
			statesByLedger: adapter.statesByLedger,
			dirtyByLedger:  adapter.dirtyByLedger,
		},
		dirtyBackstopsByLedger: adapter.dirtyBackstopsByLedger,
	}
	svcFull, persistedFull := backstopEmissionTestService(t, adapterFull, "full")
	for seq := int64(10); seq <= 13; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svcFull.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre (full) ledger %d: %v", seq, err)
		}
	}
	for _, lp := range *persistedFull {
		for _, w := range lp.Writes {
			if w.Output != nil && len(w.Output.Positions) > 0 {
				t.Fatalf("emission_mode full must not emit from the backstop seam, got %+v", w.Output.Positions)
			}
		}
	}
}

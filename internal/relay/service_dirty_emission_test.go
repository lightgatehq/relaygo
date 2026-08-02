package relay

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/prometheus/client_golang/prometheus"
)

// foldScriptedAdapter is a full bindings.ProtocolAdapter whose per-ledger fold
// results and dirty sets are scripted — enough to drive the REAL
// processBundlePre (projector fold -> per-ledger dirty emission -> persist
// buffering) without a database or real close-meta.
type foldScriptedAdapter struct {
	scriptedEmissionAdapter
	statesByLedger map[int64]*bindings.LedgerState
	dirtyByLedger  map[int64][]bindings.DirtyPosition
}

func (a *foldScriptedAdapter) OwnsContract(string) bool { return true }

func (a *foldScriptedAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	a.dirty = a.dirtyByLedger[ledgerSeq]
	if next, ok := a.statesByLedger[ledgerSeq]; ok {
		return next, nil
	}
	a.dirty = nil
	return prior, nil
}

func dirtyEmissionTestService(t *testing.T, adapter *foldScriptedAdapter, emissionMode string) (*Service, *[]orion.LedgerPersist) {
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
			Replay:       config.RelayReplayConfig{StartLedger: 10, EndLedger: 11, BatchSize: 10},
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

// TestDirtyEmissionEmitsOnEventlessLedger pins the cadence fix at the service
// level: a TTL lapse or an explicit on-chain close is a ledger-entry change
// with NO contract event, so its dirty set must be emitted from the fold of
// that very ledger — as a state-only write committed with the same cursor
// advance — not deferred to the next event ledger (by which point the
// adapter's LastDirtyPositions has been overwritten by the next fold).
func TestDirtyEmissionEmitsOnEventlessLedger(t *testing.T) {
	t.Parallel()
	const cpool = "CPOOL"
	dormant := userRow("GDORMANT", cpool, "CASSET2", contracts.PositionTypeCollateral, "10766")
	closer := userRow("GCLOSER", cpool, "CUSDC", contracts.PositionTypeSupply, "300")
	archivedDormant := dormant
	archivedDormant.Archived = true
	archivedDormant.ArchivedLedgerSeq = 11

	adapter := &foldScriptedAdapter{
		statesByLedger: map[int64]*bindings.LedgerState{
			10: {Users: []contracts.UserReservePosition{dormant, closer}},
			// Ledger 11: the dormant holder's entry TTL-lapses (archived, an
			// UPSERT) AND the closer's entry is explicitly removed on-chain —
			// no contract events either way.
			11: {Users: []contracts.UserReservePosition{archivedDormant}},
		},
		dirtyByLedger: map[int64][]bindings.DirtyPosition{
			10: {
				{Address: "GDORMANT", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
				{Address: "GCLOSER", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
			},
			11: {
				{Address: "GDORMANT", PoolContractID: cpool, Kind: bindings.DirtyUpsert},
				{Address: "GCLOSER", PoolContractID: cpool, Kind: bindings.DirtyRemoval},
			},
		},
	}

	svc, persisted := dirtyEmissionTestService(t, adapter, "")
	for seq := int64(10); seq <= 11; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", seq, err)
		}
	}

	positionsAt := func(ledger int64) []bindings.Position {
		var out []bindings.Position
		for _, lp := range *persisted {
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

	// Ledger 10 (event-less, two dirty upserts): both rows emitted.
	if got := positionsAt(10); len(got) != 2 {
		t.Fatalf("ledger 10 must emit both dirty positions from a state-only write, got %d: %+v", len(got), got)
	}

	// Ledger 11 (event-less lapse + close): the archived upsert row AND the
	// closer's tombstone must both land in THIS ledger's write set.
	got := positionsAt(11)
	if len(got) != 2 {
		t.Fatalf("ledger 11 must emit the archived upsert + the close tombstone, got %d: %+v", len(got), got)
	}
	var sawArchived, sawTombstone bool
	for _, p := range got {
		switch p.Address {
		case "GDORMANT":
			if p.Metadata["archived"] == "true" && p.ShareAmount == "10766" {
				sawArchived = true
			}
		case "GCLOSER":
			if p.Metadata["status"] == "closed" && p.ShareAmount == "0" && p.Metadata["closed_at_ledger"] == "11" {
				sawTombstone = true
			}
		}
	}
	if !sawArchived || !sawTombstone {
		t.Fatalf("ledger 11 emission missing archived=%v tombstone=%v: %+v", sawArchived, sawTombstone, got)
	}

	// emission_mode: full keeps the pre-fix behavior — an event-less ledger
	// emits nothing at all.
	adapterFull := &foldScriptedAdapter{statesByLedger: adapter.statesByLedger, dirtyByLedger: adapter.dirtyByLedger}
	svcFull, persistedFull := dirtyEmissionTestService(t, adapterFull, "full")
	for seq := int64(10); seq <= 11; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svcFull.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre (full) ledger %d: %v", seq, err)
		}
	}
	for _, lp := range *persistedFull {
		for _, w := range lp.Writes {
			if w.Output != nil && len(w.Output.Positions) > 0 {
				t.Fatalf("emission_mode full must not emit positions on an event-less ledger, got %+v", w.Output.Positions)
			}
		}
	}
}

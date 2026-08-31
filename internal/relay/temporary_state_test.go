package relay

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/lightgatehq/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// tempScriptedAdapter is a minimal ProtocolAdapter +
// bindings.TemporaryStateChangesProvider + ProjectTemporaryStateChanges +
// bindings.DecodeDiagnosticsProvider whose per-ledger transition sets and
// skipped-leg diagnostics are scripted — enough to drive the REAL
// processBundlePre (fold -> per-ledger lifecycle emission + diagnostics
// consumption -> persist buffering) without a database or real close-meta.
// Its projection mirrors blend.Adapter.ProjectTemporaryStateChanges'
// contract: upserts resolve against the folded state, removals emit
// identity-only inactive rows.
type tempScriptedAdapter struct {
	changesByLedger     map[int64][]bindings.TemporaryStateChange
	diagnosticsByLedger map[int64][]bindings.DecodeDiagnostic
	statesByLedger      map[int64]*bindings.LedgerState
	lastChanges         []bindings.TemporaryStateChange
	lastDiagnostics     []bindings.DecodeDiagnostic
}

func (a *tempScriptedAdapter) ID() string               { return "blend" }
func (a *tempScriptedAdapter) Protocol() string         { return "blend" }
func (a *tempScriptedAdapter) OwnsContract(string) bool { return true }

func (a *tempScriptedAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	a.lastChanges = a.changesByLedger[ledgerSeq]
	a.lastDiagnostics = a.diagnosticsByLedger[ledgerSeq]
	if next, ok := a.statesByLedger[ledgerSeq]; ok {
		return next, nil
	}
	return prior, nil
}

func (a *tempScriptedAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	return &bindings.TransformOutput{LedgerSeq: input.LedgerSeq}, nil
}

func (a *tempScriptedAdapter) LastTemporaryStateChanges() []bindings.TemporaryStateChange {
	return a.lastChanges
}

func (a *tempScriptedAdapter) LastDecodeDiagnostics() []bindings.DecodeDiagnostic {
	return a.lastDiagnostics
}

// ProjectTemporaryStateChanges mirrors the blend contract: a removal needs
// identity only (never a state-slice diff); an upsert resolves against the
// freshly folded state and emits nothing when the identity is absent there.
func (a *tempScriptedAdapter) ProjectTemporaryStateChanges(folded *bindings.LedgerState, changes []bindings.TemporaryStateChange, ledgerSeq int64, closeTime time.Time) *bindings.TransformOutput {
	out := &bindings.TransformOutput{LedgerSeq: ledgerSeq}
	for _, change := range changes {
		switch change.Kind {
		case bindings.TemporaryAuction:
			if change.Action == bindings.DirtyRemoval {
				out.AuctionLifecycle = append(out.AuctionLifecycle, bindings.AuctionLifecycle{
					Auction: bindings.Auction{
						Protocol:    "blend",
						ContractID:  change.PoolContractID,
						UserAddress: change.UserAddress,
						AuctionType: "user_liquidation",
						LedgerSeq:   ledgerSeq,
						Timestamp:   closeTime,
					},
					Active: false,
				})
				continue
			}
			if folded != nil {
				for _, auction := range folded.Auctions {
					if auction.PoolContractID == change.PoolContractID && auction.UserAddress == change.UserAddress && auction.AuctionType == change.AuctionType {
						out.AuctionLifecycle = append(out.AuctionLifecycle, bindings.AuctionLifecycle{
							Auction: bindings.Auction{
								Protocol:    "blend",
								ContractID:  auction.PoolContractID,
								UserAddress: auction.UserAddress,
								AuctionType: "user_liquidation",
								Block:       auction.Block,
								LedgerSeq:   ledgerSeq,
								Timestamp:   closeTime,
							},
							Active: true,
						})
					}
				}
			}
		case bindings.TemporaryQueuedReserve:
			if change.Action == bindings.DirtyRemoval {
				out.QueuedReserveLifecycle = append(out.QueuedReserveLifecycle, bindings.QueuedReserveLifecycle{
					QueuedReserve: bindings.QueuedReserve{
						Protocol:   "blend",
						ContractID: change.PoolContractID,
						AssetID:    change.AssetID,
						LedgerSeq:  ledgerSeq,
						Timestamp:  closeTime,
					},
					Active: false,
				})
				continue
			}
			if folded != nil {
				for _, queued := range folded.QueuedReserves {
					if queued.PoolContractID == change.PoolContractID && queued.AssetID == change.AssetID {
						out.QueuedReserveLifecycle = append(out.QueuedReserveLifecycle, bindings.QueuedReserveLifecycle{
							QueuedReserve: bindings.QueuedReserve{
								Protocol:      "blend",
								ContractID:    queued.PoolContractID,
								AssetID:       queued.AssetID,
								UnlockTimeRaw: queued.UnlockTimeRaw,
								LedgerSeq:     ledgerSeq,
								Timestamp:     closeTime,
							},
							Active: true,
						})
					}
				}
			}
		}
	}
	return out
}

// TestTemporaryStateEmission_EventlessRemovalCommitsAtRemovalLedger pins the
// cadence gate at the service level: an auction fill is a ledger-entry change
// with NO routed contract event, so its inactive lifecycle row must persist
// in THIS ledger's batch — as a state-only write committed with the same
// cursor advance — not wait for the next event ledger (by which point the
// adapter's LastTemporaryStateChanges has been overwritten).
func TestTemporaryStateEmission_EventlessRemovalCommitsAtRemovalLedger(t *testing.T) {
	t.Parallel()
	const cpool = "CPOOL"
	adapter := &tempScriptedAdapter{
		changesByLedger: map[int64][]bindings.TemporaryStateChange{
			11: {
				{Kind: bindings.TemporaryAuction, Action: bindings.DirtyRemoval, PoolContractID: cpool, UserAddress: "GUSER", AuctionType: 0},
				{Kind: bindings.TemporaryQueuedReserve, Action: bindings.DirtyRemoval, PoolContractID: cpool, AssetID: "CASSET"},
			},
		},
	}

	svc, persisted := dirtyEmissionTestService(t, &foldScriptedAdapter{}, "")
	// Swap in the temporary-state adapter: same harness, different capability.
	svc.Registry = &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	svc.Registry.add(&AdapterRegistration{
		ProtocolID: "blend",
		AdapterID:  "blend",
		Adapter:    adapter,
		Projector:  state.NewProjector(adapter, "test"),
	})
	svc.Router = NewRouter(svc.Registry)

	for seq := int64(10); seq <= 11; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", seq, err)
		}
	}

	var batchLedger, cursorLedger int64 = -1, -1
	var auctions []bindings.AuctionLifecycle
	var queued []bindings.QueuedReserveLifecycle
	for _, lp := range *persisted {
		for _, w := range lp.Writes {
			if w.Output == nil {
				continue
			}
			if len(w.Output.AuctionLifecycle) > 0 || len(w.Output.QueuedReserveLifecycle) > 0 {
				batchLedger = lp.LedgerSeq
				auctions = append(auctions, w.Output.AuctionLifecycle...)
				queued = append(queued, w.Output.QueuedReserveLifecycle...)
			}
		}
		cursorLedger = lp.LedgerSeq
	}
	if batchLedger != 11 {
		t.Fatalf("lifecycle rows committed at ledger %d, want the removal ledger 11", batchLedger)
	}
	if cursorLedger != 11 {
		t.Fatalf("cursor advanced to %d, want 11 (atomic with the removal write)", cursorLedger)
	}
	if len(auctions) != 1 || auctions[0].Active || auctions[0].UserAddress != "GUSER" || auctions[0].Lot != nil {
		t.Fatalf("auction lifecycle = %+v, want one inactive identity-only row", auctions)
	}
	if len(queued) != 1 || queued[0].Active || queued[0].AssetID != "CASSET" || queued[0].NewConfig != nil {
		t.Fatalf("queued lifecycle = %+v, want one inactive identity-only row", queued)
	}
}

// TestTemporaryStateEmission_DoesNotDiffFullSnapshots pins the D-05 contract:
// a removal is emitted from the changed-key transition set even when the
// folded state holds nothing for the identity — no comparison of complete
// previous/current state slices is involved anywhere in the path.
func TestTemporaryStateEmission_DoesNotDiffFullSnapshots(t *testing.T) {
	t.Parallel()
	adapter := &tempScriptedAdapter{
		changesByLedger: map[int64][]bindings.TemporaryStateChange{
			50: {{Kind: bindings.TemporaryAuction, Action: bindings.DirtyRemoval, PoolContractID: "CPOOL", UserAddress: "GUSER", AuctionType: 0}},
		},
	}
	adapter.DecodeState(nil, nil, 50)

	// The folded state is EMPTY (the create preceded the replay floor): a
	// diff-based consumer would emit nothing; the transition set must still
	// yield the inactive identity row.
	auctions, _, ok := emitTemporaryStateChanges(adapter, &bindings.LedgerState{}, 50, time.Unix(1_700_000_050, 0).UTC())
	if !ok {
		t.Fatal("adapter capability not detected")
	}
	if len(auctions) != 1 || auctions[0].Active || auctions[0].UserAddress != "GUSER" {
		t.Fatalf("auctions = %+v, want one inactive row from the transition set alone", auctions)
	}
}

// TestTemporaryStateEmission_RemovalWithoutPrior pins the bounded-replay
// shape at the projection seam: with no prior state at all (first folded
// ledger IS the removal), the inactive row still carries the stable identity
// from the removed ledger key.
func TestTemporaryStateEmission_RemovalWithoutPrior(t *testing.T) {
	t.Parallel()
	adapter := &tempScriptedAdapter{
		changesByLedger: map[int64][]bindings.TemporaryStateChange{
			50: {
				{Kind: bindings.TemporaryAuction, Action: bindings.DirtyRemoval, PoolContractID: "CPOOL", UserAddress: "GUSER", AuctionType: 1},
				{Kind: bindings.TemporaryQueuedReserve, Action: bindings.DirtyRemoval, PoolContractID: "CPOOL", AssetID: "CASSET"},
			},
		},
	}
	adapter.DecodeState(nil, nil, 50)

	auctions, queued, ok := emitTemporaryStateChanges(adapter, nil, 50, time.Unix(1_700_000_050, 0).UTC())
	if !ok {
		t.Fatal("adapter capability not detected")
	}
	if len(auctions) != 1 || auctions[0].Active || auctions[0].AuctionType != "user_liquidation" || auctions[0].ContractID != "CPOOL" {
		t.Fatalf("auctions = %+v, want one inactive identity row", auctions)
	}
	if len(queued) != 1 || queued[0].Active || queued[0].AssetID != "CASSET" || queued[0].UnlockTimeRaw != "" {
		t.Fatalf("queued = %+v, want one inactive identity row", queued)
	}
}

// TestDecodeDiagnosticWarnAndMetric pins the diagnostics cadence at the
// service level: the adapter's per-ledger skipped-leg records are consumed
// immediately after the fold — one structured WARN per record, one counter
// increment per (adapter, reason) — before the next fold overwrites them.
func TestDecodeDiagnosticWarnAndMetric(t *testing.T) {
	t.Parallel()
	adapter := &tempScriptedAdapter{
		diagnosticsByLedger: map[int64][]bindings.DecodeDiagnostic{
			10: {
				{
					Code:              bindings.DecodeDiagnosticUnmappedReserveIndex,
					LedgerSeq:         10,
					PoolContractID:    "CPOOL",
					Address:           "GUSER",
					PositionType:      "supply",
					ReserveIndex:      0,
					AmountRaw:         "777",
					CandidateAssetIDs: []string{"CASSET"},
				},
			},
		},
	}

	var logBuf bytes.Buffer
	svc, _ := dirtyEmissionTestService(t, &foldScriptedAdapter{}, "")
	svc.Registry = &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	svc.Registry.add(&AdapterRegistration{
		ProtocolID: "blend",
		AdapterID:  "blend",
		Adapter:    adapter,
		Projector:  state.NewProjector(adapter, "test"),
	})
	svc.Router = NewRouter(svc.Registry)
	svc.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))

	for seq := int64(10); seq <= 11; seq++ {
		bundle := &db.RawLedgerBundle{LedgerSeq: seq, CloseTime: time.Unix(1_700_000_000+seq, 0).UTC(), RawMeta: []byte{1}}
		if err := svc.processBundlePre(context.Background(), bundle, &predecodedLedger{closeTime: bundle.CloseTime}); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", seq, err)
		}
	}

	logs := logBuf.String()
	for _, want := range []string{
		"position leg skipped: reserve index unresolvable",
		"reason=unmapped_reserve_index",
		"pool=CPOOL",
		"address=GUSER",
		"amount_raw=777",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("WARN log missing %q; got:\n%s", want, logs)
		}
	}
	if strings.Count(logs, "position leg skipped") != 1 {
		t.Errorf("expected exactly one diagnostic WARN (ledger 10 only), got:\n%s", logs)
	}
	got := testutil.ToFloat64(svc.Metrics.PositionLegsUnmappedReserve.WithLabelValues("blend", bindings.DecodeDiagnosticUnmappedReserveIndex))
	if got != 1 {
		t.Errorf("metric lightgate_relay_position_legs_unmapped_reserve_total{blend,unmapped_reserve_index} = %v, want 1", got)
	}
}

// TestReplayFloorWarningNamesReserveIndexRisk pins the extended pinned-start
// warning: a replay floor above the derived deploy pin must name the
// reserve-index incompleteness and the temporary-state coverage floor, not
// only the null HF/USD risk.
func TestReplayFloorWarningNamesReserveIndexRisk(t *testing.T) {
	t.Parallel()
	var logBuf bytes.Buffer
	svc, _ := dirtyEmissionTestService(t, &foldScriptedAdapter{}, "")
	svc.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	svc.Config.Registry.Blend.ContractIDs = []config.ContractRef{{ID: "CPOOL", DeployLedgerPin: 5}}

	svc.warnIfFlooredAboveDeployPins()

	logs := logBuf.String()
	for _, want := range []string{"reserve-index", "auction/queued-reserve coverage"} {
		if !strings.Contains(logs, want) {
			t.Errorf("replay-floor warning missing %q; got:\n%s", want, logs)
		}
	}
}

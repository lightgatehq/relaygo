package relay

import (
	"context"
	"fmt"
	"testing"

	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/support/datastore"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
)

// stickyCDPBackend models the SDK's buffered backend: once a GetLedger
// fails, every later call returns that error (the failure a long-lived
// live reader keeps).
type stickyCDPBackend struct {
	fakeCDPBackend
	failed error
}

func (b *stickyCDPBackend) GetLedger(ctx context.Context, seq uint32) (xdr.LedgerCloseMeta, error) {
	if b.failed != nil {
		return xdr.LedgerCloseMeta{}, b.failed
	}
	meta, err := b.fakeCDPBackend.GetLedger(ctx, seq)
	if err != nil {
		b.failed = err
	}
	return meta, err
}

func (b *stickyCDPBackend) PrepareRange(ctx context.Context, r ledgerbackend.Range) error {
	return b.fakeCDPBackend.PrepareRange(ctx, r)
}

// The #183 line has no CDP live arm; its CDP replay opens one source per
// run and closes it when the run ends, on error too. So a lake object
// uploaded late fails one run, and the next run reads it on a fresh
// backend: the failed backend is never asked again.
func TestCDPReplayLateObjectNeedsOnlyTheNextRun(t *testing.T) {
	t.Parallel()
	const start, end, late = int64(3), int64(8), uint32(5)
	svc := cdpReplayService(t, start, end, 4)
	all := metasRange(t, start, end)
	missing := make(map[uint32]xdr.LedgerCloseMeta)
	for k, v := range all {
		if k != late {
			missing[k] = v
		}
	}
	var opened []*stickyCDPBackend
	lake := missing
	svc.OpenCDPSource = func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
		b := &stickyCDPBackend{fakeCDPBackend: fakeCDPBackend{metas: lake}}
		opened = append(opened, b)
		return &CDPSource{
			Backend: b,
			Schema:  datastore.DataStoreSchema{LedgersPerFile: 64, FilesPerPartition: 10, FileExtension: ".xdr.zst"},
		}, nil
	}
	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err == nil {
		t.Fatalf("run with ledger %d missing: want an error", late)
	}
	if len(opened) != 1 || !opened[0].closed {
		t.Fatalf("the failed run must close its source: opened %d", len(opened))
	}
	lake = all // the lake uploads the late object
	folded = nil
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("next run after the upload: %v", err)
	}
	if len(opened) != 2 || opened[1] == opened[0] {
		t.Fatalf("the next run must open a fresh source: opened %d", len(opened))
	}
	if fmt.Sprint(folded) != fmt.Sprint([]int64{3, 4, 5, 6, 7, 8}) {
		t.Fatalf("folded %v", folded)
	}
}

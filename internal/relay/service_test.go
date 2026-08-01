package relay

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
)

// The blend-state-coverage gate (capReplayEndLedgerToBlendState /
// capReplayEndLedgerForCoverage / liveCoverageRetryDelay) was retired in the
// in-process projector cut-over: replay folds bronze raw_meta in process, so
// there is no cross-process checkpoint to cap against and no live coverage-retry
// to back off. Their unit tests are removed with the functions.

// fakeBronzeRepo satisfies the BronzeRepository seam without a database: it
// serves a fixed set of raw-ledger bundles by range. Pool() returns nil, which
// ComputeLedgerCoverage handles by skipping its COUNT(*) queries — the RPC tip
// lookup still fires, which is what the coverage spy below counts.
type fakeBronzeRepo struct {
	bundles []*db.RawLedgerBundle
}

func (f *fakeBronzeRepo) LatestRawLedger(ctx context.Context) (int64, bool, error) {
	if len(f.bundles) == 0 {
		return 0, false, nil
	}
	return f.bundles[len(f.bundles)-1].LedgerSeq, true, nil
}

func (f *fakeBronzeRepo) ListRawLedgerBundlesWithOptions(ctx context.Context, fromLedger, toLedger int64, limit int, opts db.RawLedgerBundleOptions) ([]*db.RawLedgerBundle, error) {
	out := make([]*db.RawLedgerBundle, 0, limit)
	for _, b := range f.bundles {
		if b.LedgerSeq < fromLedger || (toLedger > 0 && b.LedgerSeq > toLedger) {
			continue
		}
		out = append(out, b)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakeBronzeRepo) GetRawLedgerBundle(ctx context.Context, ledgerSeq int64) (*db.RawLedgerBundle, error) {
	for _, b := range f.bundles {
		if b.LedgerSeq == ledgerSeq {
			return b, nil
		}
	}
	return nil, pgx.ErrNoRows
}

func (f *fakeBronzeRepo) CatchupChunkState(ctx context.Context, ledgerSeq int64) (bool, bool, error) {
	return false, false, nil
}

func (f *fakeBronzeRepo) Pool() *pgxpool.Pool { return nil }

// TestReplayDoesNotRefreshCoveragePerLedger pins the fix for the fold-side
// coverage cadence: refreshCoverage runs O(rows) COUNT(*) scans over
// raw_ledgers (one over the whole ledger_seq <= cursor prefix), and calling it
// once per folded ledger makes a mainnet replay O(N²) — the same class of
// regression the ingest side fixed after a bounded backfill decayed from 51 to
// 7 l/s. Coverage must refresh only on runReplay's startup call and the
// watchCoverage ticker.
//
// The spy: every refreshCoverage with a non-empty RPCURL performs exactly one
// RPC tip lookup, so an HTTP test server counts refreshes. Folding N bundles
// through a stubbed per-ledger handler must leave the count at exactly 1 (the
// startup refresh; the ticker is parked at 1h). The regression would make it
// 1+N.
func TestReplayDoesNotRefreshCoveragePerLedger(t *testing.T) {
	var refreshes atomic.Int64
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refreshes.Add(1)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"sequence":9999}}`)
	}))
	defer rpc.Close()

	const ledgers = 5
	repo := &fakeBronzeRepo{}
	for seq := int64(1); seq <= ledgers; seq++ {
		repo.bundles = append(repo.bundles, &db.RawLedgerBundle{LedgerSeq: seq})
	}

	var folded atomic.Int64
	svc := &Service{
		Config: &config.RelayConfig{
			Mode:   "replay",
			Replay: config.RelayReplayConfig{StartLedger: 1, EndLedger: ledgers, BatchSize: 2},
		},
		Repo:                 repo,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		RPCURL:               rpc.URL,
		CoverageRefreshEvery: time.Hour, // park the ticker so only loop-driven refreshes could count
		handleBundle: func(ctx context.Context, bundle *db.RawLedgerBundle) error {
			folded.Add(1)
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // stop the watchCoverage goroutine

	if err := svc.runReplay(ctx); err != nil {
		t.Fatalf("runReplay: %v", err)
	}

	if got := folded.Load(); got != ledgers {
		t.Fatalf("folded %d bundles, want %d", got, ledgers)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("coverage refreshed %d times over %d folded ledgers, want exactly 1 (startup only); a per-ledger refresh re-introduces the O(N²) replay", got, ledgers)
	}
}

package relay

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// decodeAheadService wires a Service for pipeline tests: fake bronze repo,
// stubbed decode and fold seams, no database, ticker parked.
func decodeAheadService(t *testing.T, ledgers int64, workers, lookahead int) (*Service, *fakeBronzeRepo) {
	t.Helper()
	repo := &fakeBronzeRepo{}
	for seq := int64(1); seq <= ledgers; seq++ {
		repo.bundles = append(repo.bundles, &db.RawLedgerBundle{LedgerSeq: seq})
	}
	svc := &Service{
		Config: &config.RelayConfig{
			Mode: "replay",
			Replay: config.RelayReplayConfig{
				StartLedger:     1,
				EndLedger:       ledgers,
				BatchSize:       3,
				DecodeWorkers:   workers,
				DecodeLookahead: lookahead,
			},
		},
		Repo:                 repo,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		CoverageRefreshEvery: time.Hour,
	}
	return svc, repo
}

// TestDecodeAheadFoldsInOrder pins the pipeline's central invariant: however
// out-of-order the decodes complete, the fold consumes ledgers strictly in
// bronze order. The stub decoder inverts completion order (later ledgers
// finish first) to force the worst case.
func TestDecodeAheadFoldsInOrder(t *testing.T) {
	t.Parallel()
	const ledgers = 40
	svc, _ := decodeAheadService(t, ledgers, 8, 4)

	svc.decodeLedgerAhead = func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
		// Later ledgers decode faster: an in-flight window of k workers
		// completes in strictly reverse order.
		time.Sleep(time.Duration(ledgers-bundle.LedgerSeq) * time.Millisecond)
		return &predecodedLedger{}, nil
	}
	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq) // fold thread only — no lock needed
		return nil
	}

	if err := svc.runReplay(context.Background()); err != nil {
		t.Fatalf("runReplay: %v", err)
	}
	if int64(len(folded)) != ledgers {
		t.Fatalf("folded %d ledgers, want %d", len(folded), ledgers)
	}
	for i, seq := range folded {
		if seq != int64(i+1) {
			t.Fatalf("fold order broken at position %d: got ledger %d, want %d (full order: %v)", i, seq, i+1, folded)
		}
	}
}

// TestDecodeAheadBoundsLookahead pins the backpressure: with the fold thread
// stalled, no more than lookahead+2 decodes may ever start (the queue's
// capacity, the producer's held future, and the consumer's dequeued one).
// Without the bound the producer would decode the whole range into memory.
func TestDecodeAheadBoundsLookahead(t *testing.T) {
	t.Parallel()
	const ledgers = 60
	const lookahead = 4
	svc, _ := decodeAheadService(t, ledgers, 8, lookahead)

	var started atomic.Int64
	svc.decodeLedgerAhead = func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
		started.Add(1)
		return &predecodedLedger{}, nil
	}
	release := make(chan struct{})
	firstFold := make(chan struct{})
	var once atomic.Bool
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		if once.CompareAndSwap(false, true) {
			close(firstFold)
			<-release // stall the fold thread with the pipeline full
		}
		return nil
	}

	done := make(chan error, 1)
	go func() { done <- svc.runReplay(context.Background()) }()

	<-firstFold
	// Let the producer saturate the window, then check the bound held.
	time.Sleep(200 * time.Millisecond)
	if got := started.Load(); got > lookahead+2 {
		t.Errorf("decodes started while fold stalled = %d, want <= %d (lookahead %d + producer-held + consumer-held)", got, lookahead+2, lookahead)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("runReplay: %v", err)
	}
	if got := started.Load(); got != ledgers {
		t.Fatalf("decoded %d ledgers total, want %d", got, ledgers)
	}
}

// TestDecodeAheadPropagatesDecodeErrorInOrder pins error semantics: a decode
// failure surfaces exactly where the serial loop would hit it — after every
// prior ledger folded, none after.
func TestDecodeAheadPropagatesDecodeErrorInOrder(t *testing.T) {
	t.Parallel()
	const ledgers = 20
	const failAt = 7
	svc, _ := decodeAheadService(t, ledgers, 8, 4)

	svc.decodeLedgerAhead = func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
		if bundle.LedgerSeq == failAt {
			return nil, errors.New("synthetic decode failure")
		}
		return &predecodedLedger{}, nil
	}
	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}

	err := svc.runReplay(context.Background())
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("ledger %d", failAt)) {
		t.Fatalf("runReplay error = %v, want decode failure attributed to ledger %d", err, failAt)
	}
	if int64(len(folded)) != failAt-1 {
		t.Fatalf("folded %d ledgers before the failure, want %d (every ledger before the failed one, none after)", len(folded), failAt-1)
	}
}

// TestDecodeAheadCancellation pins prompt teardown: with a decode wedged
// forever, canceling the context must return promptly instead of hanging the
// fold thread on the wedged future.
func TestDecodeAheadCancellation(t *testing.T) {
	t.Parallel()
	svc, _ := decodeAheadService(t, 10, 2, 2)

	wedged := make(chan struct{})
	t.Cleanup(func() { close(wedged) }) // release the wedged goroutine at test end
	svc.decodeLedgerAhead = func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
		if bundle.LedgerSeq == 3 {
			<-wedged
		}
		return &predecodedLedger{}, nil
	}
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.runReplay(ctx) }()
	time.Sleep(50 * time.Millisecond) // let the fold reach the wedged future
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("runReplay after cancel = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runReplay did not return within 2s of cancellation")
	}
}

// TestDecodeAheadMatchesSerialDecode pins input equivalence on REAL ledger
// meta: for every ledger, the pipeline must hand the fold exactly what the
// serial path's own extraction produces — same changes, same close time,
// paired with the right bundle. Equal per-ledger inputs into the same
// (deterministic, pure-reducer) fold code is what makes the pipelined replay's
// gold/silver output identical to the serial run's; the production
// cross-check is the silver snapshot hash at the same pin.
func TestDecodeAheadMatchesSerialDecode(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("state/testdata/eviction_ttl_restore_closemeta.json")
	if err != nil {
		t.Fatalf("read close-meta fixtures: %v", err)
	}
	var fx struct {
		Scenarios []struct {
			Scenario   string `json:"scenario"`
			Network    string `json:"network"`
			RawMetaB64 string `json:"raw_meta_b64"`
		} `json:"scenarios"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatalf("parse close-meta fixtures: %v", err)
	}
	if len(fx.Scenarios) == 0 {
		t.Fatal("no close-meta scenarios in fixture")
	}

	repo := &fakeBronzeRepo{}
	network := fx.Scenarios[0].Network
	for i, sc := range fx.Scenarios {
		meta, err := base64.StdEncoding.DecodeString(sc.RawMetaB64)
		if err != nil {
			t.Fatalf("decode scenario %s meta: %v", sc.Scenario, err)
		}
		repo.bundles = append(repo.bundles, &db.RawLedgerBundle{LedgerSeq: int64(i + 1), RawMeta: meta})
	}

	run := func() map[int64]*predecodedLedger {
		svc, _ := decodeAheadService(t, int64(len(repo.bundles)), 4, 2)
		svc.Repo = repo
		svc.Config.NetworkPassphrase = network
		got := map[int64]*predecodedLedger{}
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			got[bundle.LedgerSeq] = pre
			return nil
		}
		if err := svc.runReplay(context.Background()); err != nil {
			t.Fatalf("runReplay: %v", err)
		}
		return got
	}

	first := run()
	for _, bundle := range repo.bundles {
		pre := first[bundle.LedgerSeq]
		if pre == nil {
			t.Fatalf("ledger %d never folded", bundle.LedgerSeq)
		}
		changes, closeTime, err := state.ExtractContractDataChanges(network, bundle.RawMeta)
		if err != nil {
			t.Fatalf("serial extract ledger %d: %v", bundle.LedgerSeq, err)
		}
		if !reflect.DeepEqual(pre.changes, changes) {
			t.Errorf("ledger %d: pipelined changes differ from the serial extraction", bundle.LedgerSeq)
		}
		if !pre.closeTime.Equal(closeTime) {
			t.Errorf("ledger %d: pipelined close time %v != serial %v", bundle.LedgerSeq, pre.closeTime, closeTime)
		}
	}

	// Run-twice determinism of the pipeline itself.
	second := run()
	if !reflect.DeepEqual(first, second) {
		t.Fatal("two pipelined runs over the same bronze produced different decoded inputs")
	}
}

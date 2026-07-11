package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/models"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// persistFlush records one batched gold commit as the persist seam saw it.
type persistFlush struct {
	cursorLedger int64
	entryLedgers []int64
}

// persistBatchService wires a Service that drives the REAL processBundlePre
// (empty registry, no database) with the persist seam recording every flush.
func persistBatchService(t *testing.T, ledgers int64, batchLedgers, decodeWorkers int) (*Service, *[]persistFlush) {
	t.Helper()
	repo := &fakeBronzeRepo{}
	for seq := int64(1); seq <= ledgers; seq++ {
		repo.bundles = append(repo.bundles, &db.RawLedgerBundle{LedgerSeq: seq})
	}
	registry := &Registry{}
	flushes := &[]persistFlush{}
	svc := &Service{
		Config: &config.RelayConfig{
			Mode: "replay",
			Replay: config.RelayReplayConfig{
				StartLedger:         1,
				EndLedger:           ledgers,
				BatchSize:           3,
				DecodeWorkers:       decodeWorkers,
				PersistBatchLedgers: batchLedgers,
			},
			Cursor: config.RelayCursorConfig{Name: "test", Kind: "event_tail"},
		},
		Repo:                 repo,
		Registry:             registry,
		Router:               NewRouter(registry),
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		CoverageRefreshEvery: time.Hour,
		persistBatchFn: func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
			f := persistFlush{cursorLedger: cursorLedger}
			for _, lp := range batch {
				f.entryLedgers = append(f.entryLedgers, lp.LedgerSeq)
			}
			*flushes = append(*flushes, f)
			return nil
		},
	}
	return svc, flushes
}

func flushCursors(flushes []persistFlush) []int64 {
	out := make([]int64, 0, len(flushes))
	for _, f := range flushes {
		out = append(out, f.cursorLedger)
	}
	return out
}

// TestPersistBatchCommitsAtBoundaries pins the batching contract on the real
// fold path: with persist_batch_ledgers=4 over 10 ledgers, gold commits land
// at exactly 4, 8, and (final flush) 10 — each carrying the cursor of the last
// folded ledger, never an intermediate one. Runs both the serial and the
// decode-ahead replay loops: batching semantics must not depend on the loop.
func TestPersistBatchCommitsAtBoundaries(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{0, 2} {
		workers := workers
		t.Run(fmt.Sprintf("decode_workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			svc, flushes := persistBatchService(t, 10, 4, workers)
			if err := svc.runReplay(context.Background()); err != nil {
				t.Fatalf("runReplay: %v", err)
			}
			got := flushCursors(*flushes)
			want := []int64{4, 8, 10}
			if len(got) != len(want) {
				t.Fatalf("flush cursors = %v, want %v", got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("flush cursors = %v, want %v", got, want)
				}
			}
		})
	}
}

// TestPersistBatchDefaultIsPerLedger pins the default: persist_batch_ledgers
// unset (0) commits once per folded ledger with that ledger as the cursor —
// byte-for-byte today's behavior.
func TestPersistBatchDefaultIsPerLedger(t *testing.T) {
	t.Parallel()
	svc, flushes := persistBatchService(t, 5, 0, 0)
	if err := svc.runReplay(context.Background()); err != nil {
		t.Fatalf("runReplay: %v", err)
	}
	got := flushCursors(*flushes)
	want := []int64{1, 2, 3, 4, 5}
	if len(got) != len(want) {
		t.Fatalf("flush cursors = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("flush cursors = %v, want %v", got, want)
		}
	}
}

// TestPersistBatchBuffersOnlyNonEmptyLedgers pins the event-empty economics:
// only ledgers that produced gold writes contribute batch entries (here,
// ledger 6's quarantined Blend-shaped event); event-empty ledgers ride the
// cursor advance alone, in order.
func TestPersistBatchBuffersOnlyNonEmptyLedgers(t *testing.T) {
	t.Parallel()
	svc, flushes := persistBatchService(t, 10, 4, 0)
	// A Blend-shaped event no registered adapter owns quarantines through the
	// router — a real, non-empty gold write set with no adapter or DB needed.
	repo := svc.Repo.(*fakeBronzeRepo)
	repo.bundles[5].ContractEvents = []models.RawContractEvent{{
		TransactionHash: "tx-6", EventIndex: 0, ContractID: "CCSUPPLY", Topic: "supply", Raw: []byte("supply"),
	}}

	if err := svc.runReplay(context.Background()); err != nil {
		t.Fatalf("runReplay: %v", err)
	}
	fl := *flushes
	if len(fl) != 3 {
		t.Fatalf("flushes = %+v, want 3", fl)
	}
	if len(fl[0].entryLedgers) != 0 || len(fl[2].entryLedgers) != 0 {
		t.Errorf("event-empty batches carried entries: %+v", fl)
	}
	if len(fl[1].entryLedgers) != 1 || fl[1].entryLedgers[0] != 6 {
		t.Errorf("batch [5..8] entries = %v, want exactly [6]", fl[1].entryLedgers)
	}
	if fl[1].cursorLedger != 8 {
		t.Errorf("batch [5..8] cursor = %d, want 8", fl[1].cursorLedger)
	}
}

// TestSprintModeSkipsGoldWrites pins the checkpoint sprint (gold_writes=false)
// on the real fold path: a bundle whose Blend-shaped event WOULD quarantine
// (ledger 6, same fixture as the batching test above) buffers nothing — every
// flush carries zero LedgerPersist entries, only cursor advances — while the
// cursor targets are identical to the normal mode's. Stage isolation: the
// sprint persists the ordered fold's checkpoints + cursor and nothing else.
func TestSprintModeSkipsGoldWrites(t *testing.T) {
	t.Parallel()
	run := func(goldWrites bool) []persistFlush {
		svc, flushes := persistBatchService(t, 10, 4, 0)
		if !goldWrites {
			off := false
			svc.Config.Replay.GoldWrites = &off
		}
		repo := svc.Repo.(*fakeBronzeRepo)
		repo.bundles[5].ContractEvents = []models.RawContractEvent{{
			TransactionHash: "tx-6", EventIndex: 0, ContractID: "CCSUPPLY", Topic: "supply", Raw: []byte("supply"),
		}}
		if err := svc.runReplay(context.Background()); err != nil {
			t.Fatalf("runReplay (gold_writes=%v): %v", goldWrites, err)
		}
		return *flushes
	}

	normal := run(true)
	sprint := run(false)

	// Sanity on the fixture: normal mode DOES buffer ledger 6's quarantine.
	if len(normal) != 3 || len(normal[1].entryLedgers) != 1 || normal[1].entryLedgers[0] != 6 {
		t.Fatalf("normal-mode flushes = %+v, want ledger 6 buffered in the middle batch", normal)
	}
	// Sprint: zero entries everywhere — the batches carry the cursor alone.
	for i, f := range sprint {
		if len(f.entryLedgers) != 0 {
			t.Errorf("sprint flush %d carried entries %v, want none", i, f.entryLedgers)
		}
	}
	// Cursor targets unchanged vs normal mode: the fold's cadence is identical.
	gotCursors, wantCursors := flushCursors(sprint), flushCursors(normal)
	if len(gotCursors) != len(wantCursors) {
		t.Fatalf("sprint flush cursors = %v, want %v", gotCursors, wantCursors)
	}
	for i := range wantCursors {
		if gotCursors[i] != wantCursors[i] {
			t.Fatalf("sprint flush cursors = %v, want %v", gotCursors, wantCursors)
		}
	}
}

// TestPersistBatchFlushesBeforeSnapshotPin pins the snapshot interaction: the
// pin flushes the open batch FIRST (cursor exactly at the pin), and only then
// does the dump write — asserted by the persist seam observing no snapshot
// file at flush time. The dump still lands exactly at its ledger.
func TestPersistBatchFlushesBeforeSnapshotPin(t *testing.T) {
	t.Parallel()
	const pin = 7
	path := filepath.Join(t.TempDir(), "silver.json")
	svc, flushes := persistBatchService(t, 10, 4, 0)
	svc.Config.Snapshot = config.RelaySnapshotConfig{DumpAtLedger: pin, Path: path}

	inner := svc.persistBatchFn
	svc.persistBatchFn = func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
		if cursorLedger == pin {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("snapshot file already exists when the pin batch flushes — dump must follow the commit, not precede it")
			}
		}
		return inner(ctx, cursorLedger, batch)
	}

	if err := svc.runReplay(context.Background()); err != nil {
		t.Fatalf("runReplay: %v", err)
	}

	got := flushCursors(*flushes)
	want := []int64{4, 7, 10}
	if len(got) != len(want) {
		t.Fatalf("flush cursors = %v, want %v (pin at %d must force a flush)", got, want, pin)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("flush cursors = %v, want %v", got, want)
		}
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("snapshot not dumped at pin: %v", err)
	}
	var doc struct {
		Header struct {
			Ledger int64 `json:"ledger"`
		} `json:"header"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse snapshot: %v", err)
	}
	if doc.Header.Ledger != pin {
		t.Fatalf("snapshot dumped at ledger %d, want the pin %d", doc.Header.Ledger, pin)
	}
}

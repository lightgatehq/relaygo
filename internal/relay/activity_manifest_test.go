package relay

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
	"github.com/prometheus/client_golang/prometheus"
)

func manifestService(start, end int64) *Service {
	return &Service{
		Config: &config.RelayConfig{
			Mode: "replay",
			Replay: config.RelayReplayConfig{
				Source: config.ReplaySourceBronze, EventSource: "raw_meta",
				StartLedger: start, EndLedger: end, BatchSize: 2,
			},
		},
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               slog.New(slog.DiscardHandler),
		ActivityManifestMode: true,
		ActivityManifestSink: func(string, bindings.Activity) error { return nil },
	}
}

func TestActivityManifestRequiresExactRangeAndSeed(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		start int64
		end   int64
		seed  int64
		want  string
	}{
		{"missing bounds", 0, 10, 0, "exact positive"},
		{"missing seed", 10, 20, 0, "checkpoint seed at 9"},
		{"wrong seed", 10, 20, 8, "checkpoint seed at 9"},
		{"seed at genesis", 1, 20, 1, "rejects a checkpoint"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			svc := manifestService(tt.start, tt.end)
			svc.ActivityManifestSeedLedger = tt.seed
			if tt.seed > 0 {
				svc.ActivityManifestSeedCursor = "relay_blend_live"
			}
			if err := svc.prepareActivityManifest(context.Background()); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error=%v, want substring %q", err, tt.want)
			}
		})
	}

	svc := manifestService(10, 20)
	svc.ActivityManifestSeedLedger = 9
	svc.ActivityManifestSeedCursor = "activity_recovery_v1_06"
	if err := svc.prepareActivityManifest(context.Background()); err == nil || !strings.Contains(err.Error(), "non-recovery") {
		t.Fatalf("dedicated recovery cursor accepted as seed source: %v", err)
	}
}

func TestActivityManifestRestoresLiveCursorCheckpointAtFloorMinusOne(t *testing.T) {
	t.Parallel()
	svc := manifestService(10, 20)
	svc.ActivityManifestSeedLedger = 9
	svc.ActivityManifestSeedCursor = "relay_blend_live"
	svc.restoreCheckpointNamedFn = func(_ context.Context, cursor string, ledger int64) (int64, bool, error) {
		if cursor != "relay_blend_live" || ledger != 9 {
			t.Fatalf("restore source=%q ledger=%d, want live cursor/9", cursor, ledger)
		}
		return 9, true, nil
	}
	if err := svc.prepareActivityManifest(context.Background()); err != nil {
		t.Fatalf("live-cursor floor-1 seed rejected: %v", err)
	}
}

func TestActivityManifestBronzeGapFailsAndNeverPersists(t *testing.T) {
	t.Parallel()
	svc := manifestService(1, 3)
	svc.Repo = &fakeBronzeRepo{bundles: []*db.RawLedgerBundle{
		{LedgerSeq: 1}, {LedgerSeq: 3},
	}}
	svc.handleBundle = func(context.Context, *db.RawLedgerBundle) error { return nil }
	var persists atomic.Int64
	svc.persistBatchFn = func(context.Context, int64, []orion.LedgerPersist) error {
		persists.Add(1)
		return nil
	}
	err := svc.runReplay(context.Background())
	if err == nil || !strings.Contains(err.Error(), "gap") {
		t.Fatalf("expected strict bronze coverage failure, got %v", err)
	}
	if persists.Load() != 0 {
		t.Fatalf("manifest generation called gold persistence %d times", persists.Load())
	}
}

func TestActivityManifestCompleteBronzeRangeDoesNotPersistOrRefresh(t *testing.T) {
	t.Parallel()
	svc := manifestService(1, 3)
	svc.Repo = &fakeBronzeRepo{bundles: []*db.RawLedgerBundle{
		{LedgerSeq: 1}, {LedgerSeq: 2}, {LedgerSeq: 3},
	}}
	var folded, persists atomic.Int64
	svc.handleBundle = func(context.Context, *db.RawLedgerBundle) error {
		folded.Add(1)
		return nil
	}
	svc.persistBatchFn = func(context.Context, int64, []orion.LedgerPersist) error {
		persists.Add(1)
		return nil
	}
	if err := svc.runReplay(context.Background()); err != nil {
		t.Fatal(err)
	}
	if folded.Load() != 3 || persists.Load() != 0 {
		t.Fatalf("folded=%d persists=%d, want 3/0", folded.Load(), persists.Load())
	}
}

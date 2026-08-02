package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadRelayDefaultsBlendStateSourceToDB(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}

	cfg, err := LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}

	if cfg.Registry.Blend.StateSource != "db" {
		t.Fatalf("expected default blend state source db, got %q", cfg.Registry.Blend.StateSource)
	}
	if cfg.Registry.Blend.StateSyncPipeline != "" {
		t.Fatalf("expected no default blend state sync pipeline, got %q", cfg.Registry.Blend.StateSyncPipeline)
	}
	if cfg.Registry.Blend.DiscoveryRefreshInterval != 30*time.Second {
		t.Fatalf("expected default discovery refresh interval 30s, got %s", cfg.Registry.Blend.DiscoveryRefreshInterval)
	}
	if cfg.Replay.EventSource != "table" {
		t.Fatalf("expected default replay event source table, got %q", cfg.Replay.EventSource)
	}
	if cfg.Replay.CheckpointIntervalLedgers != 200_000 {
		t.Fatalf("unexpected replay performance defaults: %+v", cfg.Replay)
	}
	if cfg.Replay.WaitPollInterval != 2*time.Second {
		t.Fatalf("wait poll interval = %s, want 2s", cfg.Replay.WaitPollInterval)
	}
}

func TestLoadRelayRejectsOversizedGoldBatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
replay:
  batch_size: 1001
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	if _, err := LoadRelay(path); err == nil {
		t.Fatal("expected batch size above 1000 to fail")
	}
}

func TestLoadRelayRequiresFixedEndWhenWaitingForBronze(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
replay:
  wait_for_bronze: true
  end_ledger: 0
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	if _, err := LoadRelay(path); err == nil {
		t.Fatal("wait-for-bronze replay without a fixed end should fail")
	}
}

func TestLoadRelayAcceptsRawMetaEventSource(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
replay:
  event_source: raw_meta
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}

	cfg, err := LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}
	if cfg.Replay.EventSource != "raw_meta" {
		t.Fatalf("event source = %q, want raw_meta", cfg.Replay.EventSource)
	}
}

func TestLoadRelayRejectsUnknownEventSource(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
replay:
  event_source: nowhere
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}

	if _, err := LoadRelay(path); err == nil {
		t.Fatalf("expected invalid event source error")
	}
}

// TestLoadRelayPriceFeeds pins the price_feeds registration surface: the
// Reflector feed contracts parse like every other ContractRef list, and their
// deploy pins are excluded from the derived ingest floor — the feeds re-publish
// every round, so their 2024 create ledgers must never drag the floor down.
func TestLoadRelayPriceFeeds(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
registry:
  blend:
    enabled: true
    oracle_contracts:
      - id: CCVTVW2CVA7JLH4ROQGP3CU4T3EXVCK66AZGSM4MUQPXAI4QHCZPOATS
        deploy_ledger_pin: 56569289
    price_feeds:
      - id: CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN
        deploy_ledger_pin: 50818021
      - CALI2BYU2JE6WVRUFYTS6MSBNEHGJ35P4AVCZYF3B6QOE3QKOB2PLE6M
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}

	cfg, err := LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}

	feeds := cfg.Registry.Blend.PriceFeeds
	if len(feeds) != 2 {
		t.Fatalf("expected 2 price feeds, got %d", len(feeds))
	}
	if feeds[0].ID != "CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN" || feeds[0].DeployLedgerPin != 50818021 {
		t.Fatalf("feed[0] = %+v, want the object form with its pin", feeds[0])
	}
	if feeds[1].ID != "CALI2BYU2JE6WVRUFYTS6MSBNEHGJ35P4AVCZYF3B6QOE3QKOB2PLE6M" || feeds[1].DeployLedgerPin != 0 {
		t.Fatalf("feed[1] = %+v, want the scalar back-compat form", feeds[1])
	}

	// The floor derives from the oracle pin, NOT the older feed pin.
	if got := cfg.Registry.Blend.MinDeployLedgerPin(); got != 56569289 {
		t.Fatalf("MinDeployLedgerPin = %d, want 56569289 (price feed pins must not gate the floor)", got)
	}
}

func TestLoadRelayEmissionModeDefaultsToDirty(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	base := `
mode: replay
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`
	if err := os.WriteFile(path, []byte(base), 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	cfg, err := LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}
	if cfg.EmissionMode != "dirty" || !cfg.EmissionModeDirty() {
		t.Fatalf("emission_mode must default to dirty, got %q", cfg.EmissionMode)
	}

	if err := os.WriteFile(path, []byte(base+"emission_mode: full\n"), 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	cfg, err = LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config with emission_mode full: %v", err)
	}
	if cfg.EmissionModeDirty() {
		t.Fatalf("emission_mode: full must select the legacy full-projection path")
	}

	if err := os.WriteFile(path, []byte(base+"emission_mode: bogus\n"), 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	if _, err := LoadRelay(path); err == nil {
		t.Fatalf("unknown emission_mode must be rejected at load time")
	}
}

// writeRelayConfig is the CDP validation tests' fixture helper.
func writeRelayConfig(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}
	return path
}

// A pre-CDP config (no replay.source key) must resolve exactly to the bronze
// source and keep requiring the bronze DSN — the rollback gate: existing
// configs are behaviorally unchanged.
func TestLoadRelaySourceDefaultsToBronze(t *testing.T) {
	t.Parallel()

	cfg, err := LoadRelay(writeRelayConfig(t, `
mode: replay
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`))
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}
	if cfg.Replay.Source != ReplaySourceBronze {
		t.Fatalf("replay.source must default to bronze, got %q", cfg.Replay.Source)
	}

	if _, err := LoadRelay(writeRelayConfig(t, `
mode: replay
storage:
  postgres: {}
`)); err == nil {
		t.Fatal("bronze source must keep requiring storage.postgres.connection_string")
	}
}

func TestLoadRelayRejectsUnknownSource(t *testing.T) {
	t.Parallel()
	_, err := LoadRelay(writeRelayConfig(t, `
mode: replay
replay:
  source: tape
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
`))
	if err == nil || !strings.Contains(err.Error(), "replay.source must be bronze or cdp") {
		t.Fatalf("unknown replay.source must be rejected, got %v", err)
	}
}

// A fully pinned CDP config loads: gold DSN explicit, end pinned, raw_meta
// events, no bronze DSN at all. The CDP block's datastore defaults resolve to
// the public pubnet lake with a manifest-driven schema (zeros).
func TestLoadRelayAcceptsValidCDPConfig(t *testing.T) {
	t.Parallel()

	cfg, err := LoadRelay(writeRelayConfig(t, `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 63000000
  end_ledger: 63001000
  cdp:
    buffer_size: 32
    num_workers: 8
    retry_limit: 3
    retry_wait: 5s
    prepare_chunk_ledgers: 512
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
`))
	if err != nil {
		t.Fatalf("load valid cdp config: %v", err)
	}
	if cfg.Replay.Source != ReplaySourceCDP {
		t.Fatalf("source = %q, want cdp", cfg.Replay.Source)
	}
	if cfg.Replay.CDP.DatastoreType != "S3" {
		t.Fatalf("datastore_type default = %q, want S3", cfg.Replay.CDP.DatastoreType)
	}
	if cfg.Replay.CDP.DestinationBucketPath != "aws-public-blockchain/v1.1/stellar/ledgers/pubnet" {
		t.Fatalf("bucket default = %q", cfg.Replay.CDP.DestinationBucketPath)
	}
	if cfg.Replay.CDP.Region != "us-east-2" {
		t.Fatalf("region default = %q, want us-east-2", cfg.Replay.CDP.Region)
	}
	if cfg.Replay.CDP.BufferSize != 32 || cfg.Replay.CDP.NumWorkers != 8 ||
		cfg.Replay.CDP.RetryLimit != 3 || cfg.Replay.CDP.RetryWait != 5*time.Second ||
		cfg.Replay.CDP.PrepareChunkLedgers != 512 {
		t.Fatalf("cdp block did not round-trip: %+v", cfg.Replay.CDP)
	}
	if cfg.Replay.CDP.LedgersPerBatch != 0 || cfg.Replay.CDP.BatchesPerPartition != 0 {
		t.Fatalf("schema must stay manifest-resolved (zeros), got %+v", cfg.Replay.CDP)
	}
}

// Zero start_ledger is legal at load time — it means resume; the runtime
// fails it when the named gold cursor/checkpoint does not exist.
func TestLoadRelayCDPAllowsZeroStartForResume(t *testing.T) {
	t.Parallel()
	cfg, err := LoadRelay(writeRelayConfig(t, `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 0
  end_ledger: 63001000
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
`))
	if err != nil {
		t.Fatalf("zero start with pinned end must load (resume-only at runtime): %v", err)
	}
	if cfg.Replay.StartLedger != 0 {
		t.Fatalf("start = %d, want 0", cfg.Replay.StartLedger)
	}
}

// Every CDP contract breach fails with a specific message.
func TestLoadRelayCDPValidation(t *testing.T) {
	t.Parallel()

	const valid = `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 63000000
  end_ledger: 63001000
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
`
	cases := []struct {
		name    string
		mutate  func(string) string
		wantErr string
	}{
		{
			name:    "live mode is rejected: cdp is replay-only",
			mutate:  func(c string) string { return strings.Replace(c, "mode: replay", "mode: live", 1) },
			wantErr: "replay-only",
		},
		{
			name:    "table event source is rejected: no bronze event table exists",
			mutate:  func(c string) string { return strings.Replace(c, "event_source: raw_meta", "event_source: table", 1) },
			wantErr: "requires replay.event_source raw_meta",
		},
		{
			name: "missing gold dsn is rejected: gold never aliases bronze",
			mutate: func(c string) string {
				return strings.Replace(c, "gold_dsn: postgres://user:pass@localhost:5432/gold", "", 1)
			},
			wantErr: "requires an explicit storage.postgres.gold_dsn",
		},
		{
			name:    "missing end ledger is rejected: the end is never resolved from a tip",
			mutate:  func(c string) string { return strings.Replace(c, "end_ledger: 63001000", "", 1) },
			wantErr: "requires an explicit replay.end_ledger",
		},
		{
			name: "wait_for_bronze is rejected",
			mutate: func(c string) string {
				return strings.Replace(c, "event_source: raw_meta", "event_source: raw_meta\n  wait_for_bronze: true", 1)
			},
			wantErr: "rejects wait_for_bronze",
		},
		{
			name: "transaction child-table reads are rejected",
			mutate: func(c string) string {
				return strings.Replace(c, "event_source: raw_meta", "event_source: raw_meta\n  include_transactions: true", 1)
			},
			wantErr: "rejects include_transactions/include_operations",
		},
		{
			name: "operation child-table reads are rejected",
			mutate: func(c string) string {
				return strings.Replace(c, "event_source: raw_meta", "event_source: raw_meta\n  include_operations: true", 1)
			},
			wantErr: "rejects include_transactions/include_operations",
		},
		{
			name: "parallel chunk mode is rejected",
			mutate: func(c string) string {
				return strings.Replace(c, "event_source: raw_meta", "event_source: raw_meta\n  parallel_chunks: 4", 1)
			},
			wantErr: "rejects parallel_chunks",
		},
		{
			name: "decode-ahead workers are rejected",
			mutate: func(c string) string {
				return strings.Replace(c, "event_source: raw_meta", "event_source: raw_meta\n  decode_workers: 8", 1)
			},
			wantErr: "rejects decode_workers",
		},
		{
			name:    "end before start is rejected",
			mutate:  func(c string) string { return strings.Replace(c, "end_ledger: 63001000", "end_ledger: 62000000", 1) },
			wantErr: "end_ledger must be >= replay.start_ledger",
		},
		{
			name:    "range must fit uint32 ledger sequences",
			mutate:  func(c string) string { return strings.Replace(c, "end_ledger: 63001000", "end_ledger: 5000000000", 1) },
			wantErr: "uint32",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadRelay(writeRelayConfig(t, tc.mutate(valid)))
			if err == nil {
				t.Fatalf("expected load to fail with %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestLoadRelayCometContracts(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relay.yaml")
	content := []byte(`
mode: replay
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/lightgate
registry:
  blend:
    enabled: true
    oracle_contracts:
      - id: CCVTVW2CVA7JLH4ROQGP3CU4T3EXVCK66AZGSM4MUQPXAI4QHCZPOATS
        deploy_ledger_pin: 56569289
    comet_contracts:
      - id: CAS3FL6TLZKDGGSISDBWGGPXT3NRR4DYTZD7YOD3HMYO6LTJUVGRVEAM
        deploy_ledger_pin: 50000000
      - CDUQO4R2V4WJX6FHKJQSHLXVM6SZ3FKBHQFQVLS4TVD2N6FK7LZJ43R4
`)
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatalf("write relay config: %v", err)
	}

	cfg, err := LoadRelay(path)
	if err != nil {
		t.Fatalf("load relay config: %v", err)
	}

	comets := cfg.Registry.Blend.CometContracts
	if len(comets) != 2 {
		t.Fatalf("expected 2 comet contracts, got %d", len(comets))
	}
	if comets[0].ID != "CAS3FL6TLZKDGGSISDBWGGPXT3NRR4DYTZD7YOD3HMYO6LTJUVGRVEAM" || comets[0].DeployLedgerPin != 50000000 {
		t.Fatalf("comet[0] = %+v, want the object form with its pin", comets[0])
	}
	if comets[1].ID != "CDUQO4R2V4WJX6FHKJQSHLXVM6SZ3FKBHQFQVLS4TVD2N6FK7LZJ43R4" || comets[1].DeployLedgerPin != 0 {
		t.Fatalf("comet[1] = %+v, want the scalar back-compat form", comets[1])
	}

	// The comet pin participates in the floor (V1-09: the fold must reach the
	// Comet's bootstrap writes in-window), unlike the price-feed exclusion.
	if got := cfg.Registry.Blend.MinDeployLedgerPin(); got != 50000000 {
		t.Fatalf("MinDeployLedgerPin = %d, want 50000000 (the comet pin must gate the floor)", got)
	}
}

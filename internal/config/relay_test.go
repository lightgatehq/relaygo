package config

import (
	"os"
	"path/filepath"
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

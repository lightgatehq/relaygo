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
	if cfg.Registry.Blend.StateSyncPipeline != "lightgate-blend-state-sync" {
		t.Fatalf("expected default blend state sync pipeline, got %q", cfg.Registry.Blend.StateSyncPipeline)
	}
	if cfg.Registry.Blend.DiscoveryRefreshInterval != 30*time.Second {
		t.Fatalf("expected default discovery refresh interval 30s, got %s", cfg.Registry.Blend.DiscoveryRefreshInterval)
	}
}

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
)

// stubLock satisfies cursorLock without a database.
type stubLock struct {
	released bool
}

func (l *stubLock) Release(ctx context.Context) error {
	l.released = true
	return nil
}

// compositionProbe records which pool configs a composition opens, whether the
// gold cursor lock was taken, and which pools reached service construction.
// Pools are identified by pointer identity: the opener hands back distinct
// zero-value repositories and runService sees the same pointers.
type compositionProbe struct {
	openedDSNs  []string
	goldRepo    *db.Repository
	bronzeRepo  *db.Repository
	lockCursor  string
	lockHeld    bool
	sawBronze   bool
	sawGold     bool
	lockRelease *stubLock
}

func (p *compositionProbe) composition() *relayComposition {
	return &relayComposition{
		openDB: func(ctx context.Context, cfg config.PostgresConfig) (*db.Repository, error) {
			p.openedDSNs = append(p.openedDSNs, cfg.ConnectionString)
			repo := &db.Repository{}
			if strings.Contains(cfg.ConnectionString, "gold") {
				p.goldRepo = repo
			} else {
				p.bronzeRepo = repo
			}
			return repo, nil
		},
		tryCursorLock: func(ctx context.Context, gold *db.Repository, cursorName string) (cursorLock, bool, error) {
			p.lockCursor = cursorName
			p.lockHeld = true
			p.lockRelease = &stubLock{}
			return p.lockRelease, true, nil
		},
		runService: func(ctx context.Context, cfg *config.RelayConfig, bronze, gold *db.Repository) error {
			p.sawBronze = bronze != nil && bronze == p.bronzeRepo
			p.sawGold = gold != nil && gold == p.goldRepo
			return nil
		},
	}
}

func writeMainConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.yaml")
	// The config generation this image runs (relay-release.sh pairs them).
	content = fmt.Sprintf("config_generation: %d\n", config.ImageConfigGeneration) + content
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// The no-raw-write property is structural: a CDP composition opens exactly one
// pool (gold) and constructs the service with NO bronze repository.
func TestCDPCompositionOpensGoldOnly(t *testing.T) {
	t.Parallel()
	probe := &compositionProbe{}
	path := writeMainConfig(t, `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 63000000
  end_ledger: 63001000
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
cursor:
  name: relay_blend_cdp_test
`)
	if err := runRelayComposition(path, probe.composition()); err != nil {
		t.Fatalf("run cdp composition: %v", err)
	}
	if len(probe.openedDSNs) != 1 || probe.openedDSNs[0] != "postgres://user:pass@localhost:5432/gold" {
		t.Fatalf("cdp composition must open gold exactly once and bronze zero times, opened %v", probe.openedDSNs)
	}
	if probe.sawBronze {
		t.Fatal("cdp composition must construct the service with a nil bronze repository")
	}
	if !probe.sawGold {
		t.Fatal("cdp composition must construct the service with the gold repository")
	}
	if !probe.lockHeld || probe.lockCursor != "relay_blend_cdp_test" {
		t.Fatalf("gold cursor lock must be acquired for the configured cursor, got held=%v cursor=%q", probe.lockHeld, probe.lockCursor)
	}
	if !probe.lockRelease.released {
		t.Fatal("cursor lock must be released on composition exit")
	}
}

// The default path is unchanged: bronze and gold pools both open (gold falling
// back to the bronze DSN in single-DB mode), and the service sees both.
func TestBronzeCompositionUnchanged(t *testing.T) {
	t.Parallel()
	probe := &compositionProbe{}
	path := writeMainConfig(t, `
mode: replay
replay:
  start_ledger: 1
  end_ledger: 100
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/bronze
    gold_dsn: postgres://user:pass@localhost:5432/gold
cursor:
  name: relay_blend
`)
	if err := runRelayComposition(path, probe.composition()); err != nil {
		t.Fatalf("run bronze composition: %v", err)
	}
	want := []string{
		"postgres://user:pass@localhost:5432/bronze",
		"postgres://user:pass@localhost:5432/gold",
	}
	if len(probe.openedDSNs) != 2 || probe.openedDSNs[0] != want[0] || probe.openedDSNs[1] != want[1] {
		t.Fatalf("bronze composition must open bronze then gold, opened %v", probe.openedDSNs)
	}
	if !probe.sawBronze || !probe.sawGold {
		t.Fatalf("bronze composition must hand both pools to the service, bronze=%v gold=%v", probe.sawBronze, probe.sawGold)
	}
}

// The gold cursor lock stays mandatory in both sources: a held lock aborts
// before any service construction.
func TestCompositionRequiresCursorLock(t *testing.T) {
	t.Parallel()
	for name, cfgBody := range map[string]string{
		"bronze": `
mode: replay
replay:
  start_ledger: 1
  end_ledger: 100
storage:
  postgres:
    connection_string: postgres://user:pass@localhost:5432/bronze
cursor:
  name: relay_blend
`,
		"cdp": `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 63000000
  end_ledger: 63001000
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
cursor:
  name: relay_blend
`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			serviceRan := false
			comp := &relayComposition{
				openDB: func(ctx context.Context, cfg config.PostgresConfig) (*db.Repository, error) {
					return nil, nil
				},
				tryCursorLock: func(ctx context.Context, gold *db.Repository, cursorName string) (cursorLock, bool, error) {
					return nil, false, nil
				},
				runService: func(ctx context.Context, cfg *config.RelayConfig, bronze, gold *db.Repository) error {
					serviceRan = true
					return nil
				},
			}
			err := runRelayComposition(writeMainConfig(t, cfgBody), comp)
			if err == nil || !strings.Contains(err.Error(), "already owned by another writer") {
				t.Fatalf("unacquired cursor lock must fail the composition, got %v", err)
			}
			if serviceRan {
				t.Fatal("service must not run without the cursor lock")
			}
		})
	}
}

// A lock acquisition error (not just contention) also aborts the composition.
func TestCompositionPropagatesCursorLockError(t *testing.T) {
	t.Parallel()
	comp := &relayComposition{
		openDB: func(ctx context.Context, cfg config.PostgresConfig) (*db.Repository, error) {
			return nil, nil
		},
		tryCursorLock: func(ctx context.Context, gold *db.Repository, cursorName string) (cursorLock, bool, error) {
			return nil, false, errors.New("gold unreachable")
		},
		runService: func(ctx context.Context, cfg *config.RelayConfig, bronze, gold *db.Repository) error {
			t.Fatal("service must not run when the cursor lock errors")
			return nil
		},
	}
	path := writeMainConfig(t, `
mode: replay
replay:
  source: cdp
  event_source: raw_meta
  start_ledger: 63000000
  end_ledger: 63001000
storage:
  postgres:
    gold_dsn: postgres://user:pass@localhost:5432/gold
cursor:
  name: relay_blend
`)
	if err := runRelayComposition(path, comp); err == nil || !strings.Contains(err.Error(), "acquire relay cursor lock") {
		t.Fatalf("lock error must propagate, got %v", err)
	}
}

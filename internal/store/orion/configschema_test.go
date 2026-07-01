package orion

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/daccred/lidapters"
	"github.com/daccred/lidapters/contracts"
)

// blendSchemas returns the blend adapter's declared config schema — the single
// source the migration is rendered from.
func blendSchemas(t *testing.T) []contracts.ConfigTableSchema {
	t.Helper()
	adapter, err := lidapters.New(lidapters.Config{AllowUnknownV2: true})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	cs, ok := any(adapter).(contracts.ConfigStateful)
	if !ok {
		t.Fatal("blend adapter is not ConfigStateful")
	}
	return cs.ConfigSchema()
}

// TestConfigDDLMatchesCommittedMigration is the manifest->migration drift guard:
// the committed 007 migration must equal the DDL rendered from the live adapter
// manifest, so the analytics generated columns / indexes can never silently drift
// from what the adapter declares.
func TestConfigDDLMatchesCommittedMigration(t *testing.T) {
	want := RenderConfigDDL(blendSchemas(t))
	path := filepath.Join("..", "..", "..", "migrations", "007_blend_config.sql")
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read committed migration: %v", err)
	}
	if string(got) != want {
		t.Fatalf("committed 007_blend_config.sql has drifted from the adapter ConfigSchema manifest.\n"+
			"Regenerate it from orion.RenderConfigDDL(reg.ConfigSchemas()).\n--- want (manifest) ---\n%s\n--- got (committed) ---\n%s", want, string(got))
	}
}

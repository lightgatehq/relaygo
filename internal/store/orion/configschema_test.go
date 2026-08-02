package orion

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/aquarius"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
)

// blendSchemas returns the blend adapter's declared config schema — the single
// source the migration is rendered from.
func blendSchemas(t *testing.T) []bindings.ConfigTableSchema {
	t.Helper()
	adapter, err := blend.New(blend.Config{AllowUnknownV2: true})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	cs, ok := any(adapter).(bindings.ConfigStateful)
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
	want := RenderConfigDDL("007", blendSchemas(t))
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

// aquariusSchemas returns the aquarius adapter's declared config schema.
func aquariusSchemas(t *testing.T) []bindings.ConfigTableSchema {
	t.Helper()
	adapter, err := aquarius.NewWithConfig(aquarius.Config{})
	if err != nil {
		t.Fatalf("new aquarius adapter: %v", err)
	}
	cs, ok := any(adapter).(bindings.ConfigStateful)
	if !ok {
		t.Fatal("aquarius adapter is not ConfigStateful")
	}
	return cs.ConfigSchema()
}

// TestAquariusConfigDDLMatchesCommittedMigration is the same manifest->migration
// drift guard for the aquarius config tables (022).
func TestAquariusConfigDDLMatchesCommittedMigration(t *testing.T) {
	want := RenderConfigDDL("022", aquariusSchemas(t))
	path := filepath.Join("..", "..", "..", "migrations", "022_aquarius_config.sql")
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read committed migration: %v", err)
	}
	if string(got) != want {
		t.Fatalf("committed 022_aquarius_config.sql has drifted from the adapter ConfigSchema manifest.\n"+
			"Regenerate it from orion.RenderConfigDDL(reg.ConfigSchemas()).\n--- want (manifest) ---\n%s\n--- got (committed) ---\n%s", want, string(got))
	}
}

package orion

import (
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"os"
	"path/filepath"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/aquarius"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/soroswap"
)

// blendSchemas returns the blend adapter's declared config schema — the single
// source the migration is rendered from.
func blendSchemas(t *testing.T) []bindings.ConfigTableSchema {
	t.Helper()
	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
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
	adapter, err := aquarius.NewWithConfig(aquarius.Config{PoolWasmHashes: map[string]string{cvtest.FixtureBuild: "constant_product"}})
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
// drift guard for the aquarius config tables (024).
func TestAquariusConfigDDLMatchesCommittedMigration(t *testing.T) {
	want := RenderConfigDDL("024", aquariusSchemas(t))
	path := filepath.Join("..", "..", "..", "migrations", "024_aquarius_config.sql")
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read committed migration: %v", err)
	}
	if string(got) != want {
		t.Fatalf("committed 024_aquarius_config.sql has drifted from the adapter ConfigSchema manifest.\n"+
			"Regenerate it from orion.RenderConfigDDL(reg.ConfigSchemas()).\n--- want (manifest) ---\n%s\n--- got (committed) ---\n%s", want, string(got))
	}
}

// TestContractBuildDDLMatchesCommittedMigration is the drift guard for the
// relay's own verified-build table (030).
func TestContractBuildDDLMatchesCommittedMigration(t *testing.T) {
	want := RenderConfigDDL("030", []bindings.ConfigTableSchema{state.BuildSchema, state.ExclusionSchema})
	path := filepath.Join("..", "..", "..", "migrations", "030_contract_builds.sql")
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read committed migration: %v", err)
	}
	if string(got) != want {
		t.Fatalf("committed 030_contract_builds.sql has drifted from state.BuildSchema and state.ExclusionSchema.\n--- want ---\n%s\n--- got ---\n%s", want, string(got))
	}
}

// soroswapSchemas returns the soroswap adapter's declared config schema.
func soroswapSchemas(t *testing.T) []bindings.ConfigTableSchema {
	t.Helper()
	adapter, err := soroswap.NewWithConfig(soroswap.Config{PairWasmHashes: map[string]struct{}{"00": {}}})
	if err != nil {
		t.Fatal(err)
	}
	cs, ok := any(adapter).(bindings.ConfigStateful)
	if !ok {
		t.Fatal("soroswap adapter is not ConfigStateful")
	}
	return cs.ConfigSchema()
}

// TestSoroswapConfigDDLMatchesCommittedMigration is the drift guard for the
// soroswap pair config table (031). The adapter persists soroswap.pair
// records since lidapters v0.16.3; without the table a restart's config load
// fails.
func TestSoroswapConfigDDLMatchesCommittedMigration(t *testing.T) {
	want := RenderConfigDDL("031", soroswapSchemas(t))
	path := filepath.Join("..", "..", "..", "migrations", "031_soroswap_pair_config.sql")
	got, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatalf("read committed migration: %v", err)
	}
	if string(got) != want {
		t.Fatalf("committed 031_soroswap_pair_config.sql has drifted from the soroswap adapter manifest.\n--- want ---\n%s\n--- got ---\n%s", want, string(got))
	}
}

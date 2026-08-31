package orion

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func TestMigrationInventoryKeepsDeployedV1NumbersAndRenumbersAMM(t *testing.T) {
	t.Parallel()
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, path := range paths {
		names = append(names, filepath.Base(path))
	}
	sort.Strings(names)
	required := []string{
		"019_blend_temporary_state_snapshots.sql",
		"020_valuation_projection_inputs.sql",
		"021_aquarius_gold.sql",
		"022_soroswap_gold.sql",
		"023_fxdao_gold.sql",
		"024_aquarius_config.sql",
		"025_activity_recovery_runs.sql",
	}
	for _, want := range required {
		if !containsMigration(names, want) {
			t.Fatalf("required migration %s missing from %v", want, names)
		}
	}
	for _, stale := range []string{
		"019_aquarius_gold.sql",
		"020_soroswap_gold.sql",
		"021_fxdao_gold.sql",
		"022_aquarius_config.sql",
	} {
		if containsMigration(names, stale) {
			t.Fatalf("stale canary migration name still present: %s", stale)
		}
	}
	for _, name := range required {
		data, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), "-- "+name[:3]) {
			t.Fatalf("%s does not identify its final migration number", name)
		}
	}
}

func containsMigration(names []string, want string) bool {
	i := sort.SearchStrings(names, want)
	return i < len(names) && names[i] == want
}

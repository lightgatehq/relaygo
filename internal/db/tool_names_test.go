package db

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/config"
)

// toolNames is every cmd/ program that opens a database, with the fixed
// application_name its sessions carry. The load that ends an exclusion
// proves the writers absent by these names; an unnamed lightgate session is
// an API read.
var toolNames = []struct{ dir, ref, name string }{
	{"lightgate-relay", "db.New(", "lightgate-relay"},
	{"seed-gold", "db.AppSeedGold", "lightgate-seed-gold"},
	{"backfill-entries", "db.AppBackfillEntries", "lightgate-backfill-entries"},
	{"recover-activities", "db.AppRecoverActivities", "lightgate-recover-activities"},
	{"schema-drift", "db.AppSchemaDrift", "lightgate-schema-drift"},
}

// opens are the ways a program reaches a database without a name.
var opens = []string{"pgxpool.New(", "pgxpool.NewWithConfig(", "pgx.Connect(", "pgx.ConnectConfig(", "sql.Open("}

// Every cmd/ program that opens a database is in toolNames, opens it only
// through this package with its own name, and never directly.
func TestEveryToolOpensItsDatabaseUnderItsOwnName(t *testing.T) {
	dirs, err := os.ReadDir(filepath.Join("..", "..", "cmd"))
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]string{}
	for _, tn := range toolNames {
		known[tn.dir] = tn.ref
	}
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		files, _ := filepath.Glob(filepath.Join("..", "..", "cmd", d.Name(), "*.go"))
		var src strings.Builder
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			src.Write(b)
		}
		text := src.String()
		for _, o := range opens {
			if strings.Contains(text, o) {
				t.Errorf("cmd/%s opens a database with %s: open it through internal/db with its own application_name", d.Name(), o)
			}
		}
		if d.Name() != "lightgate-relay" && strings.Contains(text, "db.New(") {
			t.Errorf("cmd/%s opens a database with db.New (the relay's own name): use db.NewNamed", d.Name())
		}
		usesDB := strings.Contains(text, "db.New") || strings.Contains(text, "db.Open") || strings.Contains(text, "db.Connect")
		ref, ok := known[d.Name()]
		switch {
		case usesDB && !ok:
			t.Errorf("cmd/%s opens a database but has no application_name in toolNames", d.Name())
		case ok && !strings.Contains(text, ref):
			t.Errorf("cmd/%s does not open its database under its name (%s)", d.Name(), ref)
		}
	}
}

// Each name in toolNames is what pg_stat_activity reports for a session
// opened under it, through the pool and the config-driven repository.
func TestEachToolNameIsTheSessionsApplicationName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := withParam(testDSN(t), "application_name=psql")
	for _, tn := range toolNames {
		t.Run(tn.dir, func(t *testing.T) {
			pool, err := OpenPool(ctx, dsn, tn.name)
			if err != nil {
				t.Fatalf("OpenPool: %v", err)
			}
			defer pool.Close()
			var name string
			if err := pool.QueryRow(ctx, sessionName).Scan(&name); err != nil {
				t.Fatalf("read application_name: %v", err)
			}
			if name != tn.name {
				t.Fatalf("OpenPool session reports %q, want %q", name, tn.name)
			}
			repo, err := NewNamed(ctx, config.PostgresConfig{ConnectionString: dsn, MaxConns: 1}, tn.name)
			if err != nil {
				t.Fatalf("NewNamed: %v", err)
			}
			defer repo.Close()
			if err := repo.Pool().QueryRow(ctx, sessionName).Scan(&name); err != nil {
				t.Fatalf("read application_name: %v", err)
			}
			if name != tn.name {
				t.Fatalf("NewNamed session reports %q, want %q", name, tn.name)
			}
		})
	}
}

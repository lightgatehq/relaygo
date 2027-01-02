package db

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/config"
)

// sessionName is the application_name pg_stat_activity reports for the
// backend serving the query.
const sessionName = `SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()`

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed application_name test")
	}
	return dsn
}

// The relay's own sessions are named, so a stopped relay can be proven from
// pg_stat_activity: no session of ApplicationName is left. A DSN that names
// itself something else (or nothing) does not change it.
func TestRelayPoolSessionsCarryTheRelayApplicationName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, dsn := range []string{testDSN(t), withParam(testDSN(t), "application_name=psql")} {
		repo, err := New(ctx, config.PostgresConfig{ConnectionString: dsn, MaxConns: 2, MinConns: 0})
		if err != nil {
			t.Fatalf("db.New: %v", err)
		}
		var name string
		if err := repo.Pool().QueryRow(ctx, sessionName).Scan(&name); err != nil {
			repo.Close()
			t.Fatalf("read application_name: %v", err)
		}
		repo.Close()
		if name != "lightgate-relay" {
			t.Fatalf("a relay pool session reports application_name %q, want %q", name, "lightgate-relay")
		}
	}
}

func withParam(dsn, kv string) string {
	for i := 0; i < len(dsn); i++ {
		if dsn[i] == '?' {
			return dsn + "&" + kv
		}
	}
	return dsn + "?" + kv
}

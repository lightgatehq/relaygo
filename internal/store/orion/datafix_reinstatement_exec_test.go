package orion

// Executable (DB-backed) negative tests for the V1-01 reinstatement repair
// artifacts, run against the pinned timescale/timescaledb:2.28.1-pg17 image.
// Docker-gated: the whole file skips cleanly when no working docker
// CLI/daemon is available — the text-level pins in
// datafix_reinstatement_test.go run everywhere, and this file EXECUTES the
// same artifacts against a scratch Postgres so the guards are proven, not
// just parsed.
//
// Covered:
//   - happy path: the real reinstatement-full-rows.csv loads end-to-end via
//     operator-identical `psql -f` and inserts exactly 52 rows;
//   - wrong input count aborts and writes nothing;
//   - one pre-existing target identity aborts (conflict refusal) and writes
//     nothing;
//   - a rerun against an already-repaired database aborts (idempotence by
//     refusal) and changes nothing;
//   - the ghost-absence artifact passes when the 6 ghosts are absent and
//     aborts when one is inserted.
//
// The scratch table reproduces the production column set of
// blend_position_snapshots (migrations/001 + the 008 rename) exactly; the
// hypertable/index extras are irrelevant to guard semantics and omitted.

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const datafixExecImage = "timescale/timescaledb:2.28.1-pg17"

const snapshotSchemaSQL = `
CREATE TYPE position_type AS ENUM ('collateral', 'supply', 'liability', 'lp', 'backstop', 'vault');
CREATE TABLE blend_position_snapshots (
    time TIMESTAMPTZ NOT NULL,
    address TEXT NOT NULL,
    protocol TEXT NOT NULL,
    contract TEXT NOT NULL,
    asset_id TEXT NOT NULL,
    position_type position_type NOT NULL,
    share_amount NUMERIC(40, 0),
    asset_amount NUMERIC(40, 0),
    usd_value NUMERIC(40, 18),
    apy NUMERIC(12, 8),
    ledger BIGINT,
    metadata JSONB
);`

// requireDockerExec skips unless a docker CLI and a responsive daemon are
// both present; a DB-backed guard proof silently degrading to nothing would
// be worse than an explicit skip.
func requireDockerExec(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("docker CLI not available: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "info", "--format", "{{.ServerVersion}}").CombinedOutput(); err != nil {
		t.Skipf("docker daemon not available: %v (%s)", err, strings.TrimSpace(string(out)))
	}
}

func dockerExecCmd(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// datafixContainer starts one Timescale container with the real
// migrations/data-fixes directory bind-mounted read-only at /datafixes (and
// any staged variant directory at /staging), and returns the container name.
func datafixContainer(t *testing.T, stagingDir string) string {
	t.Helper()
	requireDockerExec(t)

	name := fmt.Sprintf("datafix-exec-test-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	absFix, err := filepath.Abs(dataFixDir)
	if err != nil {
		t.Fatalf("abs data-fixes dir: %v", err)
	}
	args := []string{"run", "-d",
		"--name", name,
		"-e", "POSTGRES_PASSWORD=integration-test",
		"-p", "127.0.0.1::5432",
		"-v", absFix + ":/datafixes:ro"}
	if stagingDir != "" {
		args = append(args, "-v", stagingDir+":/staging:ro")
	}
	args = append(args, datafixExecImage)
	if out, err := dockerExecCmd(ctx, args...); err != nil {
		t.Fatalf("docker run %s: %v (%s)", datafixExecImage, err, out)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if out, err := dockerExecCmd(cleanupCtx, "rm", "-f", name); err != nil {
			t.Logf("docker rm -f %s: %v (%s)", name, err, out)
		}
	})

	// Wait for Postgres to accept TCP connections (the entrypoint's initdb
	// phase answers pg_isready on the unix socket only; -h localhost forces
	// the TCP check so the gate is not racy).
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer readyCancel()
	for {
		_, err := dockerExecCmd(readyCtx, "exec", name,
			"pg_isready", "-h", "localhost", "-U", "postgres", "-d", "postgres")
		if err == nil {
			break
		}
		select {
		case <-readyCtx.Done():
			t.Fatalf("container %s did not become ready: %v", name, readyCtx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	return name
}

// datafixDB creates an isolated database with the minimal
// blend_position_snapshots schema and returns a pool to it (host-side, via a
// published port discovered lazily).
func datafixDB(t *testing.T, ctx context.Context, container, db string) *pgxpool.Pool {
	t.Helper()
	adminDSN := "postgres://postgres:integration-test@localhost:5432/postgres?sslmode=disable"
	if out, err := dockerExecCmd(ctx, "exec", container,
		"psql", adminDSN, "-v", "ON_ERROR_STOP=1",
		"-c", "CREATE DATABASE "+db); err != nil {
		t.Fatalf("create database %s: %v (%s)", db, err, out)
	}
	if out, err := dockerExecCmd(ctx, "exec", container,
		"psql", "postgres://postgres:integration-test@localhost:5432/"+db+"?sslmode=disable",
		"-v", "ON_ERROR_STOP=1",
		"-c", snapshotSchemaSQL); err != nil {
		t.Fatalf("create schema in %s: %v (%s)", db, err, out)
	}

	portOut, err := dockerExecCmd(ctx, "port", container, "5432/tcp")
	if err != nil {
		t.Fatalf("docker port %s: %v (%s)", container, err, portOut)
	}
	hostPort := ""
	for _, line := range strings.Split(portOut, "\n") {
		if strings.HasPrefix(line, "127.0.0.1:") {
			hostPort = strings.TrimPrefix(line, "127.0.0.1:")
			break
		}
	}
	if hostPort == "" {
		t.Fatalf("no 127.0.0.1 binding in docker port output: %q", portOut)
	}
	dsn := fmt.Sprintf("postgres://postgres:integration-test@127.0.0.1:%s/%s?sslmode=disable", hostPort, db)
	var pool *pgxpool.Pool
	readyCtx, readyCancel := context.WithTimeout(ctx, 60*time.Second)
	defer readyCancel()
	for {
		p, err := pgxpool.New(readyCtx, dsn)
		if err == nil {
			if err = p.Ping(readyCtx); err == nil {
				pool = p
				break
			}
			p.Close()
		}
		select {
		case <-readyCtx.Done():
			t.Fatalf("database %s not reachable: %v", db, readyCtx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	t.Cleanup(pool.Close)
	return pool
}

// runDatafixSQL executes one data-fix artifact exactly the way the operator
// procedure does: psql -v ON_ERROR_STOP=1 -f, inside the container with the
// artifact directory as working directory so \copy paths resolve. It returns
// (exitError, combinedOutput); a guard RAISE surfaces as a non-nil error and
// the RAISE message in the output.
func runDatafixSQL(t *testing.T, ctx context.Context, container, db, workdir, file string) (error, string) {
	t.Helper()
	out, err := dockerExecCmd(ctx, "exec", "-w", workdir, container,
		"psql", "postgres://postgres:integration-test@localhost:5432/"+db+"?sslmode=disable",
		"-v", "ON_ERROR_STOP=1", "-f", file)
	return err, out
}

func snapshotCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM blend_position_snapshots").Scan(&n); err != nil {
		t.Fatalf("count blend_position_snapshots: %v", err)
	}
	return n
}

// stageWrongCountCSV copies the repair SQL + CSV into a temp dir with one
// data row dropped from the CSV (guard 1 input-count abort case).
func stageWrongCountCSV(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	sqlBytes, err := os.ReadFile(filepath.Join(dataFixDir, reinstatementSQL))
	if err != nil {
		t.Fatalf("read repair SQL: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, reinstatementSQL), sqlBytes, 0o644); err != nil {
		t.Fatalf("stage repair SQL: %v", err)
	}
	f, err := os.Open(filepath.Join(dataFixDir, reinstatementCSV))
	if err != nil {
		t.Fatalf("open reinstatement CSV: %v", err)
	}
	rows, err := csv.NewReader(f).ReadAll()
	f.Close()
	if err != nil {
		t.Fatalf("read reinstatement CSV: %v", err)
	}
	if len(rows) != 53 { // header + 52
		t.Fatalf("reinstatement CSV must carry header + 52 rows, got %d", len(rows))
	}
	out, err := os.Create(filepath.Join(dir, reinstatementCSV))
	if err != nil {
		t.Fatalf("create staged CSV: %v", err)
	}
	w := csv.NewWriter(out)
	if err := w.WriteAll(rows[:52]); err != nil { // header + 51
		t.Fatalf("write staged CSV: %v", err)
	}
	out.Close()
	return dir
}

// firstCSVRow parses the first data row of the real reinstatement CSV for
// the pre-existing-identity abort case.
func firstCSVRow(t *testing.T) []string {
	t.Helper()
	f, err := os.Open(filepath.Join(dataFixDir, reinstatementCSV))
	if err != nil {
		t.Fatalf("open reinstatement CSV: %v", err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil || len(rows) < 2 {
		t.Fatalf("read reinstatement CSV: rows=%d err=%v", len(rows), err)
	}
	return rows[1]
}

func insertSnapshotRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, r []string) {
	t.Helper()
	nullable := func(s string) any {
		if s == "" {
			return nil
		}
		return s
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO blend_position_snapshots
		  (time, address, protocol, contract, asset_id, position_type,
		   share_amount, asset_amount, usd_value, apy, ledger, metadata)
		VALUES ($1::timestamptz, $2, $3, $4, $5, $6::position_type,
		        $7::numeric, $8::numeric, $9::numeric, $10::numeric, $11::bigint, $12::jsonb)`,
		r[0], r[1], r[2], r[3], r[4], r[5],
		nullable(r[6]), nullable(r[7]), nullable(r[8]), nullable(r[9]),
		nullable(r[10]), nullable(r[11]))
	if err != nil {
		t.Fatalf("insert snapshot row: %v", err)
	}
}

// TestReinstatementExecutable runs the happy path (real CSV, end-to-end),
// the rerun refusal, and the ghost-absence artifact both ways, in one
// container with per-case databases.
func TestReinstatementExecutable(t *testing.T) {
	container := datafixContainer(t, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	t.Run("HappyPathInsertsExactly52", func(t *testing.T) {
		pool := datafixDB(t, ctx, container, "datafix_happy")
		err, out := runDatafixSQL(t, ctx, container, "datafix_happy", "/datafixes", reinstatementSQL)
		if err != nil {
			t.Fatalf("repair aborted on the happy path: %v\n%s", err, out)
		}
		if got := snapshotCount(t, ctx, pool); got != 52 {
			t.Fatalf("blend_position_snapshots count = %d after repair, want 52", got)
		}

		t.Run("RerunAbortsAndChangesNothing", func(t *testing.T) {
			err, out := runDatafixSQL(t, ctx, container, "datafix_happy", "/datafixes", reinstatementSQL)
			if err == nil {
				t.Fatalf("rerun must abort by refusal, got success:\n%s", out)
			}
			if !strings.Contains(out, "pre-existing target identities conflict") {
				t.Fatalf("rerun abort must be the conflict refusal, got:\n%s", out)
			}
			if got := snapshotCount(t, ctx, pool); got != 52 {
				t.Fatalf("count changed by refused rerun: %d, want 52", got)
			}
		})

		t.Run("GhostAbsencePassesThenAborts", func(t *testing.T) {
			err, out := runDatafixSQL(t, ctx, container, "datafix_happy", "/datafixes", ghostAbsenceSQL)
			if err != nil {
				t.Fatalf("ghost check must pass with all 6 ghosts absent: %v\n%s", err, out)
			}
			// Insert one chain-proven ghost identity: the check must abort.
			_, err = pool.Exec(ctx, `
				INSERT INTO blend_position_snapshots
				  (time, address, protocol, contract, asset_id, position_type,
				   share_amount, asset_amount, usd_value, apy, ledger, metadata)
				VALUES ('2026-06-01T00:00:00Z',
				        'GBVWJ5KBWJCFUCIKGIXBRXQURRNZVRSMDGTTRCO7GUUXIHUMFT5KLNWZ',
				        'blend',
				        'CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS',
				        'CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK',
				        'collateral', 834362243837, 0, NULL, NULL, 60065049, NULL)`)
			if err != nil {
				t.Fatalf("insert ghost row: %v", err)
			}
			err, out = runDatafixSQL(t, ctx, container, "datafix_happy", "/datafixes", ghostAbsenceSQL)
			if err == nil {
				t.Fatalf("ghost check must abort with a ghost present, got success:\n%s", out)
			}
			if !strings.Contains(out, "residual eviction ghost(s) present") {
				t.Fatalf("ghost abort must name the ghost guard, got:\n%s", out)
			}
		})
	})
}

// TestReinstatementWrongCountAborts stages a 51-row CSV and proves guard 1
// aborts before anything is written.
func TestReinstatementWrongCountAborts(t *testing.T) {
	staging := stageWrongCountCSV(t)
	container := datafixContainer(t, staging)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	pool := datafixDB(t, ctx, container, "datafix_wrongcount")
	err, out := runDatafixSQL(t, ctx, container, "datafix_wrongcount", "/staging", reinstatementSQL)
	if err == nil {
		t.Fatalf("51-row input must abort, got success:\n%s", out)
	}
	if !strings.Contains(out, "must carry exactly 52 rows, got 51") {
		t.Fatalf("abort must be the input-count guard, got:\n%s", out)
	}
	if got := snapshotCount(t, ctx, pool); got != 0 {
		t.Fatalf("aborted repair wrote rows: count = %d, want 0", got)
	}
}

// TestRollbackExecutable proves the rollback artifact both ways in one
// container with per-case databases: after a successful repair the rollback
// deletes exactly the 52 reinstated rows; with one drifted row the content
// gate aborts and nothing is deleted.
func TestRollbackExecutable(t *testing.T) {
	container := datafixContainer(t, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	t.Run("DeletesExactly52AfterRepair", func(t *testing.T) {
		pool := datafixDB(t, ctx, container, "datafix_rb_happy")
		if err, out := runDatafixSQL(t, ctx, container, "datafix_rb_happy", "/datafixes", reinstatementSQL); err != nil {
			t.Fatalf("repair aborted on the happy path: %v\n%s", err, out)
		}
		if got := snapshotCount(t, ctx, pool); got != 52 {
			t.Fatalf("count after repair = %d, want 52", got)
		}
		if err, out := runDatafixSQL(t, ctx, container, "datafix_rb_happy", "/datafixes", rollbackSQL); err != nil {
			t.Fatalf("rollback aborted on verified content: %v\n%s", err, out)
		}
		if got := snapshotCount(t, ctx, pool); got != 0 {
			t.Fatalf("count after rollback = %d, want 0", got)
		}
	})

	t.Run("DriftedRowAbortsAndDeletesNothing", func(t *testing.T) {
		pool := datafixDB(t, ctx, container, "datafix_rb_drift")
		if err, out := runDatafixSQL(t, ctx, container, "datafix_rb_drift", "/datafixes", reinstatementSQL); err != nil {
			t.Fatalf("repair aborted on the happy path: %v\n%s", err, out)
		}
		// Drift one nullable column on one reinstated row.
		if _, err := pool.Exec(ctx, `
			UPDATE blend_position_snapshots SET apy = 0.5
			 WHERE ctid = (SELECT ctid FROM blend_position_snapshots LIMIT 1)`); err != nil {
			t.Fatalf("drift row: %v", err)
		}
		err, out := runDatafixSQL(t, ctx, container, "datafix_rb_drift", "/datafixes", rollbackSQL)
		if err == nil {
			t.Fatalf("rollback must abort on drifted content, got success:\n%s", out)
		}
		if !strings.Contains(out, "differ from the repair manifest content") {
			t.Fatalf("abort must be the content gate, got:\n%s", out)
		}
		if got := snapshotCount(t, ctx, pool); got != 52 {
			t.Fatalf("aborted rollback deleted rows: count = %d, want 52", got)
		}
	})
}

// TestReinstatementPreExistingIdentityAborts seeds one of the 52 identities
// and proves the conflict refusal aborts and writes nothing.
func TestReinstatementPreExistingIdentityAborts(t *testing.T) {
	container := datafixContainer(t, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	pool := datafixDB(t, ctx, container, "datafix_preexisting")
	insertSnapshotRow(t, ctx, pool, firstCSVRow(t))
	if got := snapshotCount(t, ctx, pool); got != 1 {
		t.Fatalf("seed count = %d, want 1", got)
	}

	err, out := runDatafixSQL(t, ctx, container, "datafix_preexisting", "/datafixes", reinstatementSQL)
	if err == nil {
		t.Fatalf("pre-existing identity must abort, got success:\n%s", out)
	}
	if !strings.Contains(out, "pre-existing target identities conflict") {
		t.Fatalf("abort must be the conflict refusal, got:\n%s", out)
	}
	if got := snapshotCount(t, ctx, pool); got != 1 {
		t.Fatalf("aborted repair wrote rows: count = %d, want 1 (seed only)", got)
	}
}

package recovery

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func recoveryTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migrations, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(migrations)
	for _, migration := range migrations {
		sql, err := os.ReadFile(filepath.Clean(migration))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", migration, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		TRUNCATE activity_recovery_rows, activity_recovery_runs,
			blend_activities, cursors, protocols CASCADE;
		INSERT INTO protocols
			(id, display_name, indexing_mode, has_activity_feed, adapter_id, status, supported_position_types)
		VALUES ('sentinel','sentinel','event_driven',false,'sentinel','supported','{}')`); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestApplyIdempotencyRollbackAndNonActivityInvariant(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	cursor := "activity_recovery_v1_06_db"

	before := tableDigest(t, pool, "protocols")
	dry, err := Apply(ctx, pool, cursor, &manifest, true)
	if err != nil {
		t.Fatal(err)
	}
	if dry.Inserted != 1 || dry.DryRun != true {
		t.Fatalf("unexpected dry-run report: %#v", dry)
	}
	if got := activityCount(t, pool); got != 0 {
		t.Fatalf("dry-run wrote %d activities", got)
	}
	if after := tableDigest(t, pool, "protocols"); after != before {
		t.Fatalf("dry-run changed non-activity surface: %q != %q", after, before)
	}

	applied, err := Apply(ctx, pool, cursor, &manifest, false)
	if err != nil {
		t.Fatal(err)
	}
	if applied.Inserted != 1 || applied.Preexisting != 0 || activityCount(t, pool) != 1 {
		t.Fatalf("unexpected apply report: %#v", applied)
	}
	second, err := Apply(ctx, pool, cursor, &manifest, false)
	if err != nil {
		t.Fatal(err)
	}
	if second.Inserted != 1 || second.Preexisting != 0 || second.Status != "completed" || activityCount(t, pool) != 1 {
		t.Fatalf("rerun was not idempotent: %#v", second)
	}
	if after := tableDigest(t, pool, "protocols"); after != before {
		t.Fatalf("apply changed non-activity surface: %q != %q", after, before)
	}
	if err := Rollback(ctx, pool, cursor, manifest.RunID); err != nil {
		t.Fatal(err)
	}
	if got := activityCount(t, pool); got != 0 {
		t.Fatalf("rollback left %d activities", got)
	}
	var status string
	var rolledBackAt *time.Time
	var auditRows int
	if err := pool.QueryRow(ctx, `
		SELECT r.status, r.rolled_back_at, count(rr.run_id)
		FROM activity_recovery_runs r
		LEFT JOIN activity_recovery_rows rr ON rr.run_id=r.run_id
		WHERE r.run_id=$1
		GROUP BY r.status, r.rolled_back_at`, manifest.RunID).
		Scan(&status, &rolledBackAt, &auditRows); err != nil {
		t.Fatal(err)
	}
	if status != "rolled_back" || rolledBackAt == nil || auditRows != 1 {
		t.Fatalf("completed rollback audit status=%q at=%v rows=%d", status, rolledBackAt, auditRows)
	}
	if _, err := Apply(ctx, pool, cursor, &manifest, false); err == nil || !strings.Contains(err.Error(), "rolled_back") {
		t.Fatalf("completed rolled-back run resumed: %v", err)
	}
	if err := Rollback(ctx, pool, cursor, manifest.RunID); err != nil {
		t.Fatalf("repeated rollback should be idempotent: %v", err)
	}
}

func TestApplyDurableBatchPauseResumeAndRestart(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	base := manifest.Activities[0]
	for i := 1; i < 3; i++ {
		a := base
		a.TxHash = fmt.Sprintf("tx-%d", i)
		a.EventIndex = int32(i)
		a.Timestamp = base.Timestamp.Add(time.Duration(i) * time.Second)
		manifest.Activities = append(manifest.Activities, a)
	}
	manifest.FamilyCounts = nil
	cursor := "activity_recovery_resume"
	options := ApplyOptions{BatchSize: 1, MaxBatches: 1}

	first, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Paused || first.NextIndex != 1 || first.Batches != 1 || activityCount(t, pool) != 1 {
		t.Fatalf("first batch not durably paused: %#v", first)
	}
	second, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options)
	if err != nil {
		t.Fatal(err)
	}
	if second.NextIndex != 2 || second.Batches != 2 || activityCount(t, pool) != 2 {
		t.Fatalf("second batch did not resume: %#v", second)
	}
	third, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options)
	if err != nil {
		t.Fatal(err)
	}
	if third.Status != "completed" || third.NextIndex != 3 || third.Batches != 3 || activityCount(t, pool) != 3 {
		t.Fatalf("final batch did not complete: %#v", third)
	}
	restarted, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options)
	if err != nil {
		t.Fatal(err)
	}
	if restarted.Inserted != 3 || restarted.Batches != 3 || activityCount(t, pool) != 3 {
		t.Fatalf("completed restart was not idempotent: %#v", restarted)
	}
}

func TestPausedApplyRollbackIsTerminalAndAudited(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	base := manifest.Activities[0]
	for i := 1; i < 3; i++ {
		a := base
		a.TxHash = fmt.Sprintf("paused-rollback-%d", i)
		a.EventIndex = int32(i)
		a.Timestamp = base.Timestamp.Add(time.Duration(i) * time.Second)
		manifest.Activities = append(manifest.Activities, a)
	}
	manifest.FamilyCounts = nil
	cursor := "activity_recovery_paused_rollback"
	options := ApplyOptions{BatchSize: 1, MaxBatches: 1}
	paused, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options)
	if err != nil {
		t.Fatal(err)
	}
	if !paused.Paused || paused.NextIndex != 1 || activityCount(t, pool) != 1 {
		t.Fatalf("run did not pause after first durable batch: %#v", paused)
	}
	if err := Rollback(ctx, pool, cursor, manifest.RunID); err != nil {
		t.Fatal(err)
	}
	if got := activityCount(t, pool); got != 0 {
		t.Fatalf("paused rollback left %d activities", got)
	}
	var status string
	var nextIndex, rows int
	var rolledBackAt *time.Time
	if err := pool.QueryRow(ctx, `
		SELECT r.status, r.next_index, r.rolled_back_at, count(rr.run_id)
		FROM activity_recovery_runs r
		LEFT JOIN activity_recovery_rows rr ON rr.run_id=r.run_id
		WHERE r.run_id=$1
		GROUP BY r.status, r.next_index, r.rolled_back_at`, manifest.RunID).
		Scan(&status, &nextIndex, &rolledBackAt, &rows); err != nil {
		t.Fatal(err)
	}
	if status != "rolled_back" || nextIndex != 1 || rolledBackAt == nil || rows != 1 {
		t.Fatalf("paused rollback lost audit: status=%q next=%d at=%v rows=%d", status, nextIndex, rolledBackAt, rows)
	}
	if _, err := ApplyWithOptions(ctx, pool, cursor, &manifest, options); err == nil || !strings.Contains(err.Error(), "rolled_back") {
		t.Fatalf("paused rolled-back run resumed: %v", err)
	}
}

func TestManifestWideConflictPreflightWritesNothing(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	first := manifest.Activities[0]
	conflict := first
	conflict.TxHash = "conflict-last"
	conflict.EventIndex = 9
	conflict.Timestamp = first.Timestamp.Add(time.Second)
	manifest.Activities = append(manifest.Activities, conflict)
	manifest.FamilyCounts = nil
	if err := insertFixtureActivity(ctx, pool, conflict, "999"); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyWithOptions(ctx, pool, "activity_recovery_preflight", &manifest, ApplyOptions{BatchSize: 1}); err == nil {
		t.Fatal("expected manifest-wide conflict")
	}
	if got := activityCount(t, pool); got != 1 {
		t.Fatalf("preflight inserted earlier candidates before finding conflict: count=%d", got)
	}
	var runs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM activity_recovery_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 0 {
		t.Fatalf("preflight conflict created %d run rows", runs)
	}
}

func TestApplyInsertedThresholdPausesAtExactRow(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	base := manifest.Activities[0]
	for i := 1; i < 3; i++ {
		a := base
		a.TxHash = fmt.Sprintf("threshold-%d", i)
		a.EventIndex = int32(i)
		a.Timestamp = base.Timestamp.Add(time.Duration(i) * time.Second)
		manifest.Activities = append(manifest.Activities, a)
	}
	manifest.FamilyCounts = nil
	cursor := "activity_recovery_threshold"
	paused, err := ApplyWithOptions(ctx, pool, cursor, &manifest, ApplyOptions{BatchSize: 3, MaxInserted: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !paused.Paused || paused.NextIndex != 1 || paused.Inserted != 1 || activityCount(t, pool) != 1 {
		t.Fatalf("insert threshold did not stop exactly: %#v", paused)
	}
	completed, err := ApplyWithOptions(ctx, pool, cursor, &manifest, ApplyOptions{BatchSize: 3, MaxInserted: 3})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != "completed" || completed.Inserted != 3 || activityCount(t, pool) != 3 {
		t.Fatalf("raised threshold did not resume: %#v", completed)
	}
}

func TestApplyConflictAbortsWholeBatch(t *testing.T) {
	pool := recoveryTestPool(t)
	ctx := context.Background()
	manifest := fixtureManifest()
	a := manifest.Activities[0]
	if err := insertFixtureActivity(ctx, pool, a, "999"); err != nil {
		t.Fatal(err)
	}
	if _, err := Apply(ctx, pool, "activity_recovery_conflict", &manifest, false); err == nil {
		t.Fatal("expected immutable identity conflict")
	}
	var runs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM activity_recovery_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 0 {
		t.Fatalf("conflicting batch recorded %d runs", runs)
	}
}

func activityCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM blend_activities`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func tableDigest(t *testing.T, pool *pgxpool.Pool, table string) string {
	t.Helper()
	var digest string
	query := `SELECT md5(COALESCE(string_agg(row_to_json(t)::text, '' ORDER BY row_to_json(t)::text), '')) FROM ` + table + ` t`
	if err := pool.QueryRow(context.Background(), query).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	return digest
}

func insertFixtureActivity(ctx context.Context, pool *pgxpool.Pool, a Activity, amount string) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO blend_activities
			(address,protocol,activity_type,contract,asset_id,amount,metadata,tx_hash,ledger,event_index,timestamp)
		VALUES ($1,$2,$3::activity_type,$4,$5,$6::numeric,$7,$8,$9,$10,$11)`,
		a.Address, a.Protocol, a.ActivityType, a.Contract, a.AssetID, amount,
		a.Metadata, a.TxHash, a.Ledger, a.EventIndex, a.Timestamp)
	return err
}

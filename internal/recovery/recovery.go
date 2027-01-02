// Package recovery applies and rolls back bounded activity-only recovery
// manifests without exposing any non-activity gold writer.
package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

const manifestVersion = 1

// Range is the exact inclusive source-ledger boundary.
type Range struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// Activity is the complete persisted activity row.
type Activity struct {
	Address      string          `json:"address"`
	Protocol     string          `json:"protocol"`
	ActivityType string          `json:"activity_type"`
	Contract     string          `json:"contract"`
	AssetID      string          `json:"asset_id,omitempty"`
	AssetSymbol  string          `json:"asset_symbol,omitempty"`
	Amount       string          `json:"amount,omitempty"`
	USDValue     string          `json:"usd_value,omitempty"`
	ShareAmount  string          `json:"share_amount,omitempty"`
	ShareType    string          `json:"share_type,omitempty"`
	Counterparty string          `json:"counterparty,omitempty"`
	Metadata     json.RawMessage `json:"metadata"`
	TxHash       string          `json:"tx_hash"`
	Ledger       int64           `json:"ledger"`
	EventIndex   int32           `json:"event_index"`
	Timestamp    time.Time       `json:"timestamp"`
}

// Manifest is the immutable decoder output consumed by the operator tool.
type Manifest struct {
	Version           int            `json:"version"`
	RunID             string         `json:"run_id"`
	Source            string         `json:"source"`
	CodeSHA           string         `json:"code_sha"`
	ConfigFingerprint string         `json:"config_fingerprint"`
	SeedCheckpoint    int64          `json:"seed_checkpoint"`
	SeedCursor        string         `json:"seed_cursor,omitempty"`
	FamilyPolicy      []string       `json:"family_policy"`
	FamilyCounts      map[string]int `json:"family_counts"`
	Range             Range          `json:"range"`
	Activities        []Activity     `json:"activities"`
}

// Identity is the canonical Timescale activity identity.
type Identity struct {
	TxHash     string    `json:"tx_hash"`
	EventIndex int32     `json:"event_index"`
	Timestamp  time.Time `json:"timestamp"`
}

// RowResult records whether a candidate was inserted or already present.
type RowResult struct {
	Identity      Identity `json:"identity"`
	RowHash       string   `json:"row_hash"`
	NewlyInserted bool     `json:"newly_inserted"`
}

// Report is deterministic machine-readable apply/dry-run evidence.
type Report struct {
	Version      int            `json:"version"`
	RunID        string         `json:"run_id"`
	DryRun       bool           `json:"dry_run"`
	Status       string         `json:"status"`
	Paused       bool           `json:"paused"`
	CursorName   string         `json:"cursor_name"`
	Range        Range          `json:"range"`
	Candidate    int            `json:"candidate"`
	NextIndex    int            `json:"next_index"`
	Batches      int            `json:"batches"`
	Inserted     int            `json:"inserted"`
	Preexisting  int            `json:"preexisting"`
	Conflicts    int            `json:"conflicts"`
	FamilyCounts map[string]int `json:"family_counts"`
	Rows         []RowResult    `json:"rows"`
}

// ApplyOptions bounds each durable invocation. Zero thresholds are unlimited.
type ApplyOptions struct {
	DryRun      bool
	BatchSize   int
	MaxBatches  int
	MaxInserted int
}

func (o ApplyOptions) validate() (ApplyOptions, error) {
	if o.BatchSize == 0 {
		o.BatchSize = 500
	}
	if o.BatchSize < 1 || o.BatchSize > 10_000 {
		return o, errors.New("apply batch size must be between 1 and 10000")
	}
	if o.MaxBatches < 0 || o.MaxInserted < 0 {
		return o, errors.New("apply pause thresholds cannot be negative")
	}
	return o, nil
}

// Validate rejects unbounded, ambiguous, or non-deterministic manifests.
func (m *Manifest) Validate(cursorName string) error {
	if m.Version != manifestVersion {
		return fmt.Errorf("manifest version must be %d", manifestVersion)
	}
	if m.RunID == "" || m.CodeSHA == "" {
		return errors.New("manifest run_id and code_sha are required")
	}
	if m.ConfigFingerprint == "" {
		return errors.New("manifest config_fingerprint is required")
	}
	if m.Source != "bronze" && m.Source != "cdp" {
		return errors.New("manifest source must be bronze or cdp")
	}
	if m.Range.Start <= 0 || m.Range.End < m.Range.Start {
		return errors.New("manifest requires a positive exact inclusive ledger range")
	}
	if m.Range.Start == 1 && m.SeedCheckpoint != 0 {
		return errors.New("manifest starting at ledger 1 must not name a seed checkpoint")
	}
	if m.Range.Start == 1 && m.SeedCursor != "" {
		return errors.New("manifest starting at ledger 1 must not name a seed cursor")
	}
	if m.Range.Start > 1 && m.SeedCheckpoint != m.Range.Start-1 {
		return fmt.Errorf("manifest seed_checkpoint=%d, want exact L_floor-1=%d", m.SeedCheckpoint, m.Range.Start-1)
	}
	if m.Range.Start > 1 && (m.SeedCursor == "" || strings.HasPrefix(m.SeedCursor, "activity_recovery_")) {
		return errors.New("manifest seed_cursor must name a non-recovery fold cursor")
	}
	if !strings.HasPrefix(cursorName, "activity_recovery_") {
		return errors.New("cursor name must begin with activity_recovery_; live fold cursors are forbidden")
	}
	allowed := make(map[string]struct{}, len(m.FamilyPolicy))
	for _, family := range m.FamilyPolicy {
		if family == "" {
			return errors.New("family_policy contains an empty activity type")
		}
		allowed[family] = struct{}{}
	}
	seen := make(map[string]struct{}, len(m.Activities))
	counts := make(map[string]int, len(m.FamilyPolicy))
	for family := range allowed {
		counts[family] = 0
	}
	for i := range m.Activities {
		a := &m.Activities[i]
		a.Timestamp = a.Timestamp.UTC()
		a.Metadata = normalizeMetadata(a.Metadata)
		if a.TxHash == "" || a.Protocol == "" || a.Contract == "" || a.ActivityType == "" || a.Timestamp.IsZero() {
			return fmt.Errorf("activity %d is missing an immutable identity or required field", i)
		}
		if a.Ledger < m.Range.Start || a.Ledger > m.Range.End {
			return fmt.Errorf("activity %d ledger %d is outside [%d,%d]", i, a.Ledger, m.Range.Start, m.Range.End)
		}
		if _, ok := allowed[a.ActivityType]; !ok {
			return fmt.Errorf("activity %d type %q is outside family_policy", i, a.ActivityType)
		}
		key := identityKey(a.Identity())
		if _, ok := seen[key]; ok {
			return fmt.Errorf("duplicate activity identity %s", key)
		}
		seen[key] = struct{}{}
		counts[a.ActivityType]++
	}
	if len(m.FamilyCounts) > 0 {
		for family, count := range counts {
			if m.FamilyCounts[family] != count {
				return fmt.Errorf("family_counts[%q]=%d, want %d", family, m.FamilyCounts[family], count)
			}
		}
		for family, count := range m.FamilyCounts {
			if counts[family] != count {
				return fmt.Errorf("family_counts[%q]=%d has no matching candidates", family, count)
			}
		}
	}
	m.FamilyCounts = counts
	sort.Slice(m.Activities, func(i, j int) bool {
		return identityKey(m.Activities[i].Identity()) < identityKey(m.Activities[j].Identity())
	})
	sort.Strings(m.FamilyPolicy)
	return nil
}

// Builder collects ordered fold output into one deterministic manifest.
type Builder struct {
	manifest Manifest
	allowed  map[string]struct{}
	seen     map[string]struct{}
}

// NewBuilder constructs a bounded manifest collector.
func NewBuilder(runID, source, codeSHA, configFingerprint string, ledgerRange Range, seedCheckpoint int64, seedCursor string, families []string) (*Builder, error) {
	b := &Builder{
		manifest: Manifest{
			Version: manifestVersion, RunID: runID, Source: source, CodeSHA: codeSHA,
			ConfigFingerprint: configFingerprint, SeedCheckpoint: seedCheckpoint,
			SeedCursor: seedCursor,
			Range:      ledgerRange, FamilyPolicy: append([]string(nil), families...),
			FamilyCounts: map[string]int{},
		},
		allowed: map[string]struct{}{},
		seen:    map[string]struct{}{},
	}
	for _, family := range families {
		family = strings.TrimSpace(family)
		if family == "" {
			return nil, errors.New("manifest builder family policy contains an empty value")
		}
		b.allowed[family] = struct{}{}
		b.manifest.FamilyCounts[family] = 0
	}
	if runID == "" || codeSHA == "" || configFingerprint == "" || ledgerRange.Start <= 0 || ledgerRange.End < ledgerRange.Start {
		return nil, errors.New("manifest builder requires run_id, code_sha, config_fingerprint, and a positive exact range")
	}
	if (ledgerRange.Start == 1 && seedCheckpoint != 0) || (ledgerRange.Start > 1 && seedCheckpoint != ledgerRange.Start-1) {
		return nil, errors.New("manifest builder seed must be exactly L_floor-1, or zero at ledger 1")
	}
	if (ledgerRange.Start == 1 && seedCursor != "") || (ledgerRange.Start > 1 && (seedCursor == "" || strings.HasPrefix(seedCursor, "activity_recovery_"))) {
		return nil, errors.New("manifest builder seed cursor must be a non-recovery fold cursor, or empty at ledger 1")
	}
	if source != "bronze" && source != "cdp" {
		return nil, errors.New("manifest builder source must be bronze or cdp")
	}
	return b, nil
}

// AddBinding adds one canonical activity emitted by the existing transform.
func (b *Builder) AddBinding(protocol string, activity bindings.Activity) error {
	if _, ok := b.allowed[string(activity.ActivityType)]; !ok {
		return fmt.Errorf("decoded activity family %q is outside family_policy", activity.ActivityType)
	}
	metadata := make(map[string]string, len(activity.Metadata)+1)
	for key, value := range activity.Metadata {
		metadata[key] = value
	}
	if activity.Direction != "" {
		metadata["direction"] = activity.Direction
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("marshal activity metadata: %w", err)
	}
	candidate := Activity{
		Address: activity.Address, Protocol: protocol, ActivityType: string(activity.ActivityType),
		Contract: activity.ContractID, AssetID: activity.AssetID, AssetSymbol: activity.AssetSymbol,
		Amount: activity.AmountRaw, USDValue: activity.USDValue, ShareAmount: activity.ShareAmount,
		ShareType: activity.ShareType, Counterparty: activity.Counterparty, Metadata: metadataJSON,
		TxHash: activity.TxHash, Ledger: activity.LedgerSeq, EventIndex: int32(activity.EventIndex),
		Timestamp: activity.Timestamp.UTC(),
	}
	key := identityKey(candidate.Identity())
	if _, exists := b.seen[key]; exists {
		return fmt.Errorf("duplicate decoded activity identity %s", key)
	}
	b.seen[key] = struct{}{}
	b.manifest.FamilyCounts[candidate.ActivityType]++
	b.manifest.Activities = append(b.manifest.Activities, candidate)
	return nil
}

// Manifest finalizes and returns a deterministic copy.
func (b *Builder) Manifest(cursorName string) (Manifest, error) {
	out := b.manifest
	out.Activities = append([]Activity(nil), b.manifest.Activities...)
	out.FamilyPolicy = append([]string(nil), b.manifest.FamilyPolicy...)
	out.FamilyCounts = make(map[string]int, len(b.manifest.FamilyCounts))
	for family, count := range b.manifest.FamilyCounts {
		out.FamilyCounts[family] = count
	}
	if err := out.Validate(cursorName); err != nil {
		return Manifest{}, err
	}
	return out, nil
}

// Identity returns the activity's immutable identity.
func (a Activity) Identity() Identity {
	return Identity{TxHash: a.TxHash, EventIndex: a.EventIndex, Timestamp: a.Timestamp.UTC()}
}

// Apply preserves the original all-batches API while using durable batches.
func Apply(ctx context.Context, pool *pgxpool.Pool, cursorName string, manifest *Manifest, dryRun bool) (*Report, error) {
	return ApplyWithOptions(ctx, pool, cursorName, manifest, ApplyOptions{DryRun: dryRun})
}

// ApplyWithOptions performs a manifest-wide conflict preflight before any
// mutation, then commits bounded batches with durable next_index/report state.
// Repeating the same run resumes at the first uncommitted candidate.
func ApplyWithOptions(ctx context.Context, pool *pgxpool.Pool, cursorName string, manifest *Manifest, options ApplyOptions) (*Report, error) {
	if pool == nil {
		return nil, errors.New("recovery requires a gold database")
	}
	if err := manifest.Validate(cursorName); err != nil {
		return nil, err
	}
	options, err := options.validate()
	if err != nil {
		return nil, err
	}
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("marshal recovery manifest: %w", err)
	}
	preflight, err := preflightManifest(ctx, pool, cursorName, manifest, manifestJSON)
	if err != nil {
		return nil, err
	}
	if options.DryRun {
		preflight.DryRun = true
		preflight.Status = "dry_run"
		return preflight, nil
	}

	invocationBatches := 0
	for {
		report, done, err := applyBatch(ctx, pool, cursorName, manifest, manifestJSON, options)
		if err != nil {
			return nil, err
		}
		invocationBatches++
		if done {
			return report, nil
		}
		if options.MaxBatches > 0 && invocationBatches >= options.MaxBatches {
			report.Paused = true
			report.Status = "paused"
			return report, nil
		}
		if options.MaxInserted > 0 && report.Inserted >= options.MaxInserted {
			report.Paused = true
			report.Status = "paused"
			return report, nil
		}
	}
}

func newReport(cursorName string, manifest *Manifest) *Report {
	counts := make(map[string]int, len(manifest.FamilyCounts))
	for family, count := range manifest.FamilyCounts {
		counts[family] = count
	}
	return &Report{
		Version: manifestVersion, RunID: manifest.RunID, Status: "pending",
		CursorName: cursorName, Range: manifest.Range, Candidate: len(manifest.Activities),
		FamilyCounts: counts, Rows: make([]RowResult, 0, len(manifest.Activities)),
	}
}

func acquireRecoveryLock(ctx context.Context, tx pgx.Tx, cursorName string) error {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, cursorName).Scan(&locked); err != nil {
		return fmt.Errorf("acquire recovery lock: %w", err)
	}
	if !locked {
		return fmt.Errorf("activity recovery cursor %q is already owned", cursorName)
	}
	return nil
}

func preflightManifest(ctx context.Context, pool *pgxpool.Pool, cursorName string, manifest *Manifest, manifestJSON []byte) (*Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin recovery preflight: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := acquireRecoveryLock(ctx, tx, cursorName); err != nil {
		return nil, err
	}
	var recordedManifest []byte
	var recordedStatus string
	err = tx.QueryRow(ctx, `SELECT manifest, status FROM activity_recovery_runs WHERE run_id=$1`, manifest.RunID).Scan(&recordedManifest, &recordedStatus)
	switch {
	case err == nil && !bytes.Equal(normalizeMetadata(recordedManifest), normalizeMetadata(manifestJSON)):
		return nil, fmt.Errorf("run_id %q already records a different manifest", manifest.RunID)
	case err == nil && recordedStatus == "rolled_back":
		return nil, fmt.Errorf("run %q is rolled_back and cannot be resumed", manifest.RunID)
	case err != nil && !errors.Is(err, pgx.ErrNoRows):
		return nil, fmt.Errorf("read existing recovery run: %w", err)
	}

	report := newReport(cursorName, manifest)
	for _, activity := range manifest.Activities {
		expectedHash, err := rowHash(activity)
		if err != nil {
			return nil, err
		}
		existing, found, err := loadActivity(ctx, tx, activity.Identity())
		if err != nil {
			return nil, err
		}
		row := RowResult{Identity: activity.Identity(), RowHash: expectedHash, NewlyInserted: !found}
		if found {
			actualHash, hashErr := rowHash(existing)
			if hashErr != nil {
				return nil, hashErr
			}
			if actualHash != expectedHash {
				report.Conflicts++
				return nil, fmt.Errorf("activity identity conflict %s: existing=%s candidate=%s", identityKey(activity.Identity()), actualHash, expectedHash)
			}
			report.Preexisting++
		} else {
			report.Inserted++
		}
		report.Rows = append(report.Rows, row)
	}
	report.NextIndex = len(manifest.Activities)
	report.Status = "preflight_complete"
	return report, nil
}

func applyBatch(ctx context.Context, pool *pgxpool.Pool, cursorName string, manifest *Manifest, manifestJSON []byte, options ApplyOptions) (*Report, bool, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, false, fmt.Errorf("begin recovery batch: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := acquireRecoveryLock(ctx, tx, cursorName); err != nil {
		return nil, false, err
	}

	report := newReport(cursorName, manifest)
	nextIndex := 0
	storedBatchSize := options.BatchSize
	var storedManifest, reportJSON []byte
	var status string
	err = tx.QueryRow(ctx, `
		SELECT manifest, report, next_index, status, batch_size
		FROM activity_recovery_runs WHERE run_id=$1 FOR UPDATE`, manifest.RunID).
		Scan(&storedManifest, &reportJSON, &nextIndex, &status, &storedBatchSize)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		initialJSON, marshalErr := json.Marshal(report)
		if marshalErr != nil {
			return nil, false, marshalErr
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO activity_recovery_runs
				(run_id, cursor_name, start_ledger, end_ledger, source, code_sha, manifest, report, status, next_index, batch_size)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running',0,$9)`,
			manifest.RunID, cursorName, manifest.Range.Start, manifest.Range.End,
			manifest.Source, manifest.CodeSHA, manifestJSON, initialJSON, options.BatchSize); err != nil {
			return nil, false, fmt.Errorf("record recovery run: %w", err)
		}
	case err != nil:
		return nil, false, fmt.Errorf("load recovery progress: %w", err)
	default:
		if !bytes.Equal(normalizeMetadata(storedManifest), normalizeMetadata(manifestJSON)) {
			return nil, false, fmt.Errorf("run_id %q already records a different manifest", manifest.RunID)
		}
		if storedBatchSize != options.BatchSize {
			return nil, false, fmt.Errorf("run %q batch_size=%d, cannot resume with %d", manifest.RunID, storedBatchSize, options.BatchSize)
		}
		if status == "rolled_back" {
			return nil, false, fmt.Errorf("run %q is rolled_back and cannot be resumed", manifest.RunID)
		}
		if err := json.Unmarshal(reportJSON, report); err != nil {
			return nil, false, fmt.Errorf("decode recovery progress report: %w", err)
		}
		if status == "completed" {
			return report, true, nil
		}
	}

	end := nextIndex + options.BatchSize
	if end > len(manifest.Activities) {
		end = len(manifest.Activities)
	}
	for nextIndex < end {
		if options.MaxInserted > 0 && report.Inserted >= options.MaxInserted {
			break
		}
		activity := manifest.Activities[nextIndex]
		expectedHash, err := rowHash(activity)
		if err != nil {
			return nil, false, err
		}
		existing, found, err := loadActivity(ctx, tx, activity.Identity())
		if err != nil {
			return nil, false, err
		}
		row := RowResult{Identity: activity.Identity(), RowHash: expectedHash}
		if found {
			actualHash, err := rowHash(existing)
			if err != nil {
				return nil, false, err
			}
			if actualHash != expectedHash {
				return nil, false, fmt.Errorf("activity identity conflict after preflight %s", identityKey(activity.Identity()))
			}
			report.Preexisting++
		} else {
			if err := insertActivity(ctx, tx, activity); err != nil {
				return nil, false, err
			}
			row.NewlyInserted = true
			report.Inserted++
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO activity_recovery_rows
				(run_id, tx_hash, event_index, activity_timestamp, row_hash, newly_inserted)
			VALUES ($1,$2,$3,$4,$5,$6)`,
			manifest.RunID, row.Identity.TxHash, row.Identity.EventIndex,
			row.Identity.Timestamp, row.RowHash, row.NewlyInserted)
		if err != nil {
			return nil, false, fmt.Errorf("record recovery row %s: %w", identityKey(row.Identity), err)
		}
		if tag.RowsAffected() != 1 {
			return nil, false, fmt.Errorf("record recovery row %s affected %d rows, want 1", identityKey(row.Identity), tag.RowsAffected())
		}
		report.Rows = append(report.Rows, row)
		nextIndex++
	}

	done := nextIndex == len(manifest.Activities)
	report.NextIndex = nextIndex
	report.Batches++
	report.Paused = !done
	if done {
		report.Status = "completed"
	} else {
		report.Status = "running"
	}
	reportJSON, err = json.Marshal(report)
	if err != nil {
		return nil, false, fmt.Errorf("marshal recovery report: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE activity_recovery_runs
		SET report=$2, status=$3, next_index=$4, batches=$5,
		    completed_at=CASE WHEN $3='completed' THEN now() ELSE NULL END
		WHERE run_id=$1`,
		manifest.RunID, reportJSON, report.Status, nextIndex, report.Batches); err != nil {
		return nil, false, fmt.Errorf("checkpoint recovery batch: %w", err)
	}
	cursorLedger, cursorIndex := manifest.Range.Start-1, nextIndex
	if done {
		cursorLedger, cursorIndex = manifest.Range.End, 0
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO cursors (name, kind, ledger, event_index, updated_at)
		VALUES ($1, 'event_backfill'::cursor_kind, $2, $3, now())
		ON CONFLICT (name) DO UPDATE SET ledger=$2, event_index=$3, updated_at=now()`,
		cursorName, cursorLedger, cursorIndex); err != nil {
		return nil, false, fmt.Errorf("advance recovery cursor: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit recovery batch: %w", err)
	}
	return report, done, nil
}

// Rollback deletes only rows marked newly inserted whose current content still
// matches the stored hash. Any drift aborts the entire transaction.
func Rollback(ctx context.Context, pool *pgxpool.Pool, cursorName, runID string) error {
	if pool == nil || runID == "" || !strings.HasPrefix(cursorName, "activity_recovery_") {
		return errors.New("rollback requires gold, run_id, and a dedicated activity_recovery_ cursor")
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin rollback: %w", err)
	}
	defer tx.Rollback(ctx)
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, cursorName).Scan(&locked); err != nil {
		return fmt.Errorf("acquire rollback lock: %w", err)
	}
	if !locked {
		return fmt.Errorf("activity recovery cursor %q is already owned", cursorName)
	}
	var recordedCursor, status string
	var reportJSON []byte
	if err := tx.QueryRow(ctx, `
		SELECT cursor_name, status, report
		FROM activity_recovery_runs
		WHERE run_id=$1
		FOR UPDATE`, runID).Scan(&recordedCursor, &status, &reportJSON); err != nil {
		return fmt.Errorf("load recovery run: %w", err)
	}
	if recordedCursor != cursorName {
		return fmt.Errorf("run %q belongs to cursor %q, not %q", runID, recordedCursor, cursorName)
	}
	if status == "rolled_back" {
		return nil
	}
	rows, err := tx.Query(ctx, `
		SELECT tx_hash, event_index, activity_timestamp, row_hash
		FROM activity_recovery_rows
		WHERE run_id=$1 AND newly_inserted
		ORDER BY tx_hash, event_index, activity_timestamp
		FOR UPDATE`, runID)
	if err != nil {
		return fmt.Errorf("load rollback manifest: %w", err)
	}
	defer rows.Close()
	type rollbackRow struct {
		identity Identity
		hash     string
	}
	var candidates []rollbackRow
	for rows.Next() {
		var row rollbackRow
		if err := rows.Scan(&row.identity.TxHash, &row.identity.EventIndex, &row.identity.Timestamp, &row.hash); err != nil {
			return err
		}
		candidates = append(candidates, row)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, candidate := range candidates {
		current, found, err := loadActivityForUpdate(ctx, tx, candidate.identity)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("rollback identity missing: %s", identityKey(candidate.identity))
		}
		currentHash, err := rowHash(current)
		if err != nil {
			return err
		}
		if currentHash != candidate.hash {
			return fmt.Errorf("rollback content drift for %s", identityKey(candidate.identity))
		}
	}
	for _, candidate := range candidates {
		tag, err := tx.Exec(ctx, `
			DELETE FROM blend_activities
			WHERE tx_hash=$1 AND event_index=$2 AND timestamp=$3`,
			candidate.identity.TxHash, candidate.identity.EventIndex, candidate.identity.Timestamp.UTC())
		if err != nil {
			return fmt.Errorf("delete recovered activity: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("delete recovered activity %s affected %d rows, want 1", identityKey(candidate.identity), tag.RowsAffected())
		}
	}
	var report Report
	if err := json.Unmarshal(reportJSON, &report); err != nil {
		return fmt.Errorf("decode rollback audit report: %w", err)
	}
	report.Status = "rolled_back"
	report.Paused = false
	reportJSON, err = json.Marshal(report)
	if err != nil {
		return fmt.Errorf("encode rollback audit report: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE activity_recovery_runs
		SET status='rolled_back', report=$2, rolled_back_at=now()
		WHERE run_id=$1 AND status <> 'rolled_back'`, runID, reportJSON)
	if err != nil {
		return fmt.Errorf("mark recovery run rolled_back: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("mark recovery run %q rolled_back affected %d rows, want 1", runID, tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit recovery rollback: %w", err)
	}
	return nil
}

func loadActivity(ctx context.Context, tx pgx.Tx, identity Identity) (Activity, bool, error) {
	return loadActivityWithLock(ctx, tx, identity, false)
}

func loadActivityForUpdate(ctx context.Context, tx pgx.Tx, identity Identity) (Activity, bool, error) {
	return loadActivityWithLock(ctx, tx, identity, true)
}

func loadActivityWithLock(ctx context.Context, tx pgx.Tx, identity Identity, forUpdate bool) (Activity, bool, error) {
	var activity Activity
	var metadata []byte
	query := `
		SELECT address, protocol, activity_type::text, contract,
		       COALESCE(asset_id,''), COALESCE(asset_symbol,''),
		       COALESCE(amount::text,''), COALESCE(usd_value::text,''),
		       COALESCE(share_amount::text,''), COALESCE(share_type,''),
		       COALESCE(counterparty,''), metadata, tx_hash, ledger, event_index, timestamp
		FROM blend_activities
		WHERE tx_hash=$1 AND event_index=$2 AND timestamp=$3`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	err := tx.QueryRow(ctx, query,
		identity.TxHash, identity.EventIndex, identity.Timestamp.UTC()).Scan(
		&activity.Address, &activity.Protocol, &activity.ActivityType, &activity.Contract,
		&activity.AssetID, &activity.AssetSymbol, &activity.Amount, &activity.USDValue,
		&activity.ShareAmount, &activity.ShareType, &activity.Counterparty, &metadata,
		&activity.TxHash, &activity.Ledger, &activity.EventIndex, &activity.Timestamp)
	if errors.Is(err, pgx.ErrNoRows) {
		return Activity{}, false, nil
	}
	if err != nil {
		return Activity{}, false, fmt.Errorf("read existing activity %s: %w", identityKey(identity), err)
	}
	activity.Metadata = normalizeMetadata(metadata)
	activity.Timestamp = activity.Timestamp.UTC()
	return activity, true, nil
}

func insertActivity(ctx context.Context, tx pgx.Tx, a Activity) error {
	tag, err := tx.Exec(ctx, `
		INSERT INTO blend_activities (
			address, protocol, activity_type, contract, asset_id, asset_symbol,
			amount, usd_value, share_amount, share_type, counterparty,
			metadata, tx_hash, ledger, event_index, timestamp)
		VALUES (
			$1,$2,$3::activity_type,$4,NULLIF($5,''),NULLIF($6,''),
			NULLIF($7,'')::numeric,NULLIF($8,'')::numeric,NULLIF($9,'')::numeric,
			NULLIF($10,''),NULLIF($11,''),$12,$13,$14,$15,$16)
		ON CONFLICT (tx_hash, event_index, timestamp) DO NOTHING`,
		a.Address, a.Protocol, a.ActivityType, a.Contract, a.AssetID, a.AssetSymbol,
		a.Amount, a.USDValue, a.ShareAmount, a.ShareType, a.Counterparty,
		a.Metadata, a.TxHash, a.Ledger, a.EventIndex, a.Timestamp.UTC())
	if err != nil {
		return fmt.Errorf("insert recovered activity %s: %w", identityKey(a.Identity()), err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("concurrent activity identity appeared after preflight: %s", identityKey(a.Identity()))
	}
	return nil
}

func rowHash(a Activity) (string, error) {
	a.Timestamp = a.Timestamp.UTC()
	a.Metadata = normalizeMetadata(a.Metadata)
	payload, err := json.Marshal(a)
	if err != nil {
		return "", fmt.Errorf("marshal activity row: %w", err)
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func normalizeMetadata(raw []byte) json.RawMessage {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`)
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return append(json.RawMessage(nil), raw...)
	}
	normalized, err := json.Marshal(value)
	if err != nil {
		return append(json.RawMessage(nil), raw...)
	}
	return normalized
}

func identityKey(identity Identity) string {
	return fmt.Sprintf("%s/%d/%s", identity.TxHash, identity.EventIndex, identity.Timestamp.UTC().Format(time.RFC3339Nano))
}

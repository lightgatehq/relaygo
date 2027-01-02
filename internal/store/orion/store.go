package orion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// WriteMode selects how the gold writer reconciles the per-ledger snapshot
// tables. It is a flag on the store write, never a branch in the fold.
type WriteMode string

const (
	// WriteConstructive is today's always-overwrite behavior: upsert gold, no
	// orphan-sweep. The zero value, so existing New(pool) callers keep it.
	WriteConstructive WriteMode = "constructive"
	// WriteReprojectWithSweep overwrites gold AND fires the scoped orphan-sweep,
	// so a corrected reprojection cannot leave a per-ledger snapshot row the fold
	// would not produce for that ledger.
	WriteReprojectWithSweep WriteMode = "reproject-with-sweep"
)

// Store is the gold writer and reader. Every gold table write in the relay
// goes through one of its methods, and the atomicity contract lives here:
// PersistLedgers commits row sets and cursor in one transaction.
type Store struct {
	pool      *pgxpool.Pool
	writeMode WriteMode
	// configTables routes an adapter ConfigRecord.Kind to its physical table,
	// derived from the adapter-declared ConfigSchema. Empty when no config-stateful
	// adapter is wired, in which case config persistence is a no-op.
	configTables map[string]string
	// decimals resolves a token's decimals from the token contract when the
	// fold could not carry them. Nil is a valid wiring: the registry then
	// refuses unknown decimals rather than resolving them, which is the
	// behaviour without a network client.
	decimals TokenDecimalsResolver
	// noTrust is set on a Store for a run that stores and binds no trust
	// (RULE.md E6); trustGate reads it.
	noTrust *TrustKinds
}

// TrustKinds names the config kinds that are trust records.
type TrustKinds struct {
	// Dropped are kinds a run that binds no trust does not write, and need
	// not: verified builds and their tombstones. The next writing start
	// checks the builds again (its marker is unbound).
	Dropped []string
	// Refused are kinds such a run may not drop: an exclusion record says
	// the pool's gold stops at its ledger. A run that would write one stops
	// with ErrBindsNoTrust, before it commits anything past it.
	Refused []string
}

// ErrBindsNoTrust is the error of a trust write a run that binds no trust
// may not drop: a version hold (its frontier, freshness and binding), an
// exclusion record, a write under a hold cursor, or a seed step's verified
// builds. The run stops; nothing past the refusal is committed.
var ErrBindsNoTrust = errors.New("this run stores and binds no trust (RULE.md E6); start a run that writes gold, in one range, from the cursor")

// BindingNothing returns a Store that writes gold as s does but stores and
// binds no trust (RULE.md E6): a run that writes no gold, runs in chunks,
// back-fills below the cursor or starts past it. Every trust write of the
// relay goes through trustGate.
func (s *Store) BindingNothing(kinds TrustKinds) *Store {
	c := *s
	c.noTrust = &kinds
	return &c
}

// BindsTrust reports whether this Store stores and binds trust.
func (s *Store) BindsTrust() bool { return s.noTrust == nil }

// trustWrite is one kind of trust write.
type trustWrite int

const (
	trustConfig     trustWrite = iota // a config record (kind given)
	trustMarker                       // the builds marker with a cursor write
	trustHold                         // a version hold's frontier, freshness and binding
	trustHoldClear                    // deleting a resolved hold
	trustHoldCursor                   // any write under a hold cursor (a catch-up)
	trustSeedBuilds                   // the seed step's verified builds and marker
)

// trustGate is the one gate of every trust write (RULE.md E6). On a Store
// that binds trust it allows everything. Otherwise it drops what the next
// writing start verifies again (builds, tombstones, the marker) and keeps a
// hold in place (a clear is skipped), and it refuses what may not be dropped:
// the run stops before the cursor can pass a protocol or pool whose gold is
// incomplete.
func (s *Store) trustGate(w trustWrite, what string) (write bool, err error) {
	if s.noTrust == nil {
		return true, nil
	}
	switch w {
	case trustConfig:
		for _, k := range s.noTrust.Refused {
			if k == what {
				return false, fmt.Errorf("%s record: %w", what, ErrBindsNoTrust)
			}
		}
		for _, k := range s.noTrust.Dropped {
			if k == what {
				return false, nil
			}
		}
		return true, nil
	case trustMarker, trustHoldClear:
		return false, nil
	default:
		return false, fmt.Errorf("%s: %w", what, ErrBindsNoTrust)
	}
}

// holdCursorInfix marks a version hold's cursor row: <cursor>:version_hold:<adapter>.
const holdCursorInfix = ":version_hold:"

// HoldCursorName is the cursor row of a protocol's version hold.
func HoldCursorName(base, adapterID string) string { return base + holdCursorInfix + adapterID }

// gateCursor refuses, on a Store that binds no trust, a write under a hold
// cursor: a catch-up moves a hold's frontier.
func (s *Store) gateCursor(cursorName string) error {
	if !strings.Contains(cursorName, holdCursorInfix) {
		return nil
	}
	_, err := s.trustGate(trustHoldCursor, "write under hold cursor "+cursorName)
	return err
}

// WriterConfig is the composition-root input to NewWriter.
type WriterConfig struct {
	Pool *pgxpool.Pool
	Mode WriteMode
	// Decimals resolves token decimals for assets whose reserve did not carry
	// them. Optional: when nil, such assets stay out of the registry.
	Decimals TokenDecimalsResolver
	// ConfigSchemas are the adapter-declared config table schemas. The writer keeps
	// only the kind->table routing from them; it never decodes a payload.
	ConfigSchemas []bindings.ConfigTableSchema
}

// AdapterLedgerWrite is one adapter's complete output for one ledger: the
// registration metadata gold mirrors, the Transform output rows, and the
// counts the health classifier grades. The emission passes build these;
// the store only persists them.
type AdapterLedgerWrite struct {
	AdapterID               string
	Protocol                string
	ProtocolDisplayName     string
	ProtocolIndexingMode    string
	ProtocolHasActivityFeed bool
	ProtocolStatus          string
	SupportedPositionTypes  []string
	ContractsTracked        int
	Version                 string
	Output                  *bindings.TransformOutput
	InputEventCount         int
	StatePoolCount          int
	StateUserCount          int
	StateBackstopCount      int
	// AMMTables is the registration's gold table map for AMM protocols: the
	// per-protocol prefixed tables this write's AMM slices (and, when
	// Activities is set, its exact-name activity feed) land in. The zero
	// value means the write carries no AMM gold surface (blend, fxdao).
	AMMTables AMMGoldTables
}

// AMMGoldTables names one AMM protocol's frozen gold tables — the
// registration-supplied routing the shared persist collectors write through,
// so a new AMM protocol is a table map plus an adapter, never a copied
// collector. ConcentratedFrame selects the wide pool-snapshot column frame
// (amplification, tick/sqrt-price, fee-growth and reward checkpoint columns,
// and tick-bounded position identity); protocols whose frozen DDL carries
// none of those columns (soroswap's constant-product pairs) leave it false.
type AMMGoldTables struct {
	PoolSnapshots     string
	PositionSnapshots string
	// RewardSnapshots is empty for protocols with no reward machinery.
	RewardSnapshots string
	// Activities is the protocol's exact-on-chain-name feed table; empty
	// routes activities to the shared blend feed (normalized vocabulary).
	Activities        string
	ConcentratedFrame bool
}

// FoldCheckpoint is one adapter's serialized silver state at a checkpoint
// ledger, fingerprinted by the config identity it was folded under and
// checksummed so a resume can refuse a corrupt or mismatched seed.
type FoldCheckpoint struct {
	AdapterID         string
	LedgerSeq         int64
	StateVersion      int
	ConfigFingerprint string
	StateJSON         []byte
	StateChecksum     string
}

// New builds a constructive-mode store; use NewWriter to select a write
// mode or wire config-table routing.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Pool exposes the gold pool so the relay can read gold-owned state (the cursor)
// from the same database the gold writes commit to, even when bronze and gold live
// in separate databases.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// NewWriter builds the gold writer with its write-mode chosen once, here where
// everything is wired together; downstream PersistLedger is mode-agnostic. An
// empty Mode is treated as constructive, matching New(pool).
func NewWriter(cfg WriterConfig) (*Store, error) {
	if cfg.Pool == nil {
		return nil, errors.New("orion: NewWriter requires a non-nil pool")
	}
	mode := cfg.Mode
	if mode == "" {
		mode = WriteConstructive
	}
	return &Store{
		pool:         cfg.Pool,
		writeMode:    mode,
		configTables: configKindTables(cfg.ConfigSchemas),
		decimals:     cfg.Decimals,
	}, nil
}

// UpsertProtocolRegistration mirrors an adapter's registration metadata
// into gold's protocols table at startup, before any ledger is folded.
func (s *Store) UpsertProtocolRegistration(ctx context.Context, write AdapterLedgerWrite) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := upsertProtocol(ctx, tx, write); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// LedgerPersist is one folded ledger's complete gold write set — the unit the
// relay's persist batching buffers between commits.
type LedgerPersist struct {
	LedgerSeq         int64
	CloseTime         time.Time
	Writes            []AdapterLedgerWrite
	RoutingQuarantine []bindings.QuarantineEvent
	ConfigRecords     []bindings.ConfigRecord
	FoldCheckpoints   []FoldCheckpoint
	// PositionEntries is this ledger's entry-write enrollment set (Refs #81):
	// one adjudicated row per (address, pool) the fold's dirty set reported
	// touched — including entries with no decodable legs, which appear in NO
	// other gold surface.
	PositionEntries []PositionEntryWrite
}

// PersistLedger commits a single ledger; it is PersistLedgers with a
// one-element batch, kept for callers and tests that advance one ledger at
// a time.
func (s *Store) PersistLedger(
	ctx context.Context,
	cursorName string,
	cursorKind string,
	ledgerSeq int64,
	closeTime time.Time,
	writes []AdapterLedgerWrite,
	routingQuarantine []bindings.QuarantineEvent,
	configRecords []bindings.ConfigRecord,
) error {
	return s.PersistLedgers(ctx, cursorName, cursorKind, ledgerSeq, []LedgerPersist{{
		LedgerSeq:         ledgerSeq,
		CloseTime:         closeTime,
		Writes:            writes,
		RoutingQuarantine: routingQuarantine,
		ConfigRecords:     configRecords,
	}})
}

// PersistLedgers commits a run of folded ledgers' gold writes AND the cursor
// advance to cursorLedger in ONE transaction. Each ledger's writes are applied
// in ledger order inside the transaction, so gold can never hold a
// partially-applied ledger and a restart resumes at the last committed batch
// boundary — kill-safety semantics identical to the per-ledger commit, just a
// coarser checkpoint. cursorLedger is explicit (not derived from the batch)
// because event-empty ledgers contribute no write set yet still move the
// cursor; an empty batch commits the cursor advance alone.
func (s *Store) PersistLedgers(
	ctx context.Context,
	cursorName string,
	cursorKind string,
	cursorLedger int64,
	batch []LedgerPersist,
) error {
	return s.PersistLedgersBounded(ctx, cursorName, cursorKind, cursorLedger, batch, 0)
}

// PersistLedgersBounded is PersistLedgers with the change-only snapshot
// writers' baseline lookback bounded to rows at ledger >= changeOnlyFloor
// (0 = unbounded, the serial default). A chunked replay passes its chunk's
// start ledger: a concurrently folding sibling chunk's rows are then never a
// baseline — a chunk's first emission per key cannot race the previous
// chunk's uncommitted tail (phantom row) or baseline against its committed
// prefix (wrong skip). The chunk's first-per-key rows land unconditionally
// and the one deterministic boundary pass (RepairChunkBoundaries) removes
// the ones the serial fold would have skipped, once every chunk has
// committed.
func (s *Store) PersistLedgersBounded(
	ctx context.Context,
	cursorName string,
	cursorKind string,
	cursorLedger int64,
	batch []LedgerPersist,
	changeOnlyFloor int64,
) error {
	// The freshness anchor derives from the batch itself; an empty batch (an
	// event-empty ledger run committing only its cursor advance) carries no
	// close time and skips the anchor write — the committed pair simply stays
	// at the last non-empty batch, still atomically consistent. The production
	// service path uses PersistLedgersBoundedFresh, which always supplies the
	// chain close time and rejects a missing one.
	return s.persistLedgersBoundedFresh(ctx, cursorName, cursorKind, cursorLedger, batch, changeOnlyFloor, batchCloseTime(batch), false)
}

// PersistLedgersBoundedFresh is PersistLedgersBounded with the committed
// freshness anchor supplied by the caller: the close time of the highest
// folded ledger in the batch, tracked across event-empty ledgers that
// contribute no per-ledger rows. A zero anchor is REJECTED (V1-09 D-05: a
// committed cursor without its chain close time is a deploy-halting defect,
// not a skippable condition).
func (s *Store) PersistLedgersBoundedFresh(
	ctx context.Context,
	cursorName string,
	cursorKind string,
	cursorLedger int64,
	batch []LedgerPersist,
	changeOnlyFloor int64,
	freshnessAt time.Time,
) error {
	return s.persistLedgersBoundedFresh(ctx, cursorName, cursorKind, cursorLedger, batch, changeOnlyFloor, freshnessAt, true)
}

func (s *Store) persistLedgersBoundedFresh(
	ctx context.Context,
	cursorName string,
	cursorKind string,
	cursorLedger int64,
	batch []LedgerPersist,
	changeOnlyFloor int64,
	freshnessAt time.Time,
	requireFreshness bool,
) error {
	if cursorLedger <= 0 {
		return fmt.Errorf("gold cursor ledger must be > 0")
	}
	if len(batch) > 1000 {
		return fmt.Errorf("gold transaction contains %d ledgers; maximum is 1000", len(batch))
	}
	if err := s.gateCursor(cursorName); err != nil {
		return err
	}
	for i := range batch {
		if batch[i].LedgerSeq <= 0 {
			return fmt.Errorf("gold transaction ledger must be > 0")
		}
		if batch[i].LedgerSeq > cursorLedger {
			return fmt.Errorf("gold transaction ledger %d is ahead of cursor %d", batch[i].LedgerSeq, cursorLedger)
		}
		if i > 0 && batch[i].LedgerSeq <= batch[i-1].LedgerSeq {
			return fmt.Errorf("gold transaction is not ordered: got ledger %d after %d", batch[i].LedgerSeq, batch[i-1].LedgerSeq)
		}
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if s.writeMode == WriteReprojectWithSweep {
		// The corrective reprojection path keeps the row-wise writers: its
		// per-ledger orphan sweep is interleaved with per-ledger writes by
		// design. It is the rare path, not the bulk one. The per-protocol AMM
		// and vault tables have no row-wise writers (and the sweep does not
		// cover them): their rows are batch-collected here and flushed
		// set-based below, same as the constructive path.
		ammRows := &vectorRows{}
		for _, lp := range batch {
			if err := s.persistLedgerInTx(ctx, tx, cursorName, lp, changeOnlyFloor); err != nil {
				return err
			}
			ammRows.collectAMMLedger(lp)
		}
		if err := persistAMM(ctx, tx, ammRows); err != nil {
			return err
		}
	} else {
		// Constructive default: the low-cardinality per-ledger writes (protocol,
		// contract, asset and health upserts, config records, fold checkpoints)
		// keep their order, while the seven high-volume tables are collected
		// across the whole batch and flushed set-based — COPY into TEMP staging
		// plus one INSERT ... SELECT per table (vector_persist.go). Same
		// transaction, same atomic checkpoint+cursor+gold-write contract; the
		// tables carry no cross-references, so deferring them within the
		// transaction is unobservable at commit.
		rows := &vectorRows{}
		for _, lp := range batch {
			if err := s.persistLedgerLightInTx(ctx, tx, cursorName, lp); err != nil {
				return err
			}
			rows.collectLedger(lp)
		}
		if err := persistVectorized(ctx, tx, rows, changeOnlyFloor); err != nil {
			return err
		}
		if err := persistAMM(ctx, tx, rows); err != nil {
			return err
		}
	}
	if batchTime := batchCloseTime(batch); batchTime.After(freshnessAt) {
		freshnessAt = batchTime
	}
	if freshnessAt.IsZero() {
		if requireFreshness {
			return fmt.Errorf("gold commit at cursor %d has no committed ledger close time", cursorLedger)
		}
	} else if err := upsertFoldFreshnessIndexedAt(ctx, tx, cursorName, cursorLedger, freshnessAt); err != nil {
		return err
	}
	if err := upsertCursor(ctx, tx, cursorName, cursorKind, cursorLedger); err != nil {
		return err
	}
	if bind, _ := s.trustGate(trustMarker, "builds marker"); bind {
		if err := upsertBuildsMarker(ctx, tx, cursorName, cursorKind, cursorLedger); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// batchCloseTime is the close time of the batch's highest ledger — the
// committed chain timestamp the freshness anchor pins (D-05). Ledgers are
// validated strictly ordered above, so the last element is the maximum; its
// zero value (a commit with no chain close time) is rejected by
// upsertFoldFreshnessIndexedAt.
func batchCloseTime(batch []LedgerPersist) time.Time {
	if len(batch) == 0 {
		return time.Time{}
	}
	return batch[len(batch)-1].CloseTime
}

// AdvanceCursor reconciles a cursor and its committed chain close time in one
// transaction. Chunked replay uses it only after every child has committed.
func (s *Store) AdvanceCursor(ctx context.Context, cursorName, cursorKind string, ledgerSeq int64, closeTime time.Time) error {
	if ledgerSeq <= 0 {
		return fmt.Errorf("gold cursor ledger must be > 0")
	}
	if closeTime.IsZero() {
		return fmt.Errorf("gold cursor ledger %d requires its committed close time", ledgerSeq)
	}
	if err := s.gateCursor(cursorName); err != nil {
		return err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := upsertFoldFreshnessIndexedAt(ctx, tx, cursorName, ledgerSeq, closeTime); err != nil {
		return err
	}
	if err := upsertCursor(ctx, tx, cursorName, cursorKind, ledgerSeq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// BuildsMarkerName is the cursor row an enforcing relay advances with its
// cursor, in the same transaction: the ledger through which every instance
// write it folded is in relay_contract_builds. A relay without enforcement
// advances the cursor but not this row, so after it ran the row is behind
// the cursor and the stored builds are not trusted at the cursor.
func BuildsMarkerName(cursorName string) string { return cursorName + ":contract_builds" }

// IndexedCloseTime returns the close time a cursor's freshness row records
// for ledger, when that row is at exactly that ledger.
func (s *Store) IndexedCloseTime(ctx context.Context, cursorName string, ledger int64) (time.Time, bool, error) {
	var at *time.Time
	err := s.pool.QueryRow(ctx, `SELECT last_indexed_at FROM relay_fold_freshness WHERE cursor_name = $1 AND last_indexed_ledger = $2`,
		cursorName, ledger).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && at == nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return *at, true, nil
}

// BuildsVerifiedThrough reads the builds marker of a cursor. It returns
// the marker's ledger, and bound: whether the marker still covers the cursor,
// that is, its ledger equals the cursor's and it was written with the
// cursor's current write (the cursor row's xmin is the one the marker
// recorded). Any cursor write since, by any image, or a logical restore,
// leaves bound false: a gap.
func (s *Store) BuildsVerifiedThrough(ctx context.Context, cursorName string) (int64, bool, error) {
	var ledger int64
	var bound bool
	err := s.pool.QueryRow(ctx, `SELECT m.ledger, coalesce(m.bound_generation = c.xmin::text AND m.ledger = c.ledger, false)
		FROM cursors m LEFT JOIN cursors c ON c.name = $2 WHERE m.name = $1`, BuildsMarkerName(cursorName), cursorName).Scan(&ledger, &bound)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return ledger, bound, nil
}

// upsertBuildsMarker writes a cursor's builds marker in the transaction that
// wrote the cursor: at the ledger this write verified, bound to the cursor
// row's current xmin (this transaction's) only when the cursor stands at that
// ledger. A cursor already past it (the upsert keeps the greater ledger)
// leaves the marker unbound: a gap, never a claim over ledgers this write
// did not verify.
func upsertBuildsMarker(ctx context.Context, tx pgx.Tx, cursorName, cursorKind string, ledger int64) error {
	tag, err := tx.Exec(ctx, `
		INSERT INTO cursors (name, kind, ledger, event_index, paging_token, polled_at, updated_at, bound_generation)
		SELECT $1, $2::cursor_kind, $4::bigint, 0, NULL, NULL, now(),
			CASE WHEN c.ledger = $4::bigint THEN c.xmin::text END FROM cursors c WHERE c.name = $3
		ON CONFLICT (name) DO UPDATE SET
			kind = EXCLUDED.kind,
			ledger = EXCLUDED.ledger,
			updated_at = EXCLUDED.updated_at,
			bound_generation = EXCLUDED.bound_generation`, BuildsMarkerName(cursorName), cursorKind, cursorName, ledger)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("builds marker of %s: cursor row missing", cursorName)
	}
	return nil
}

// WriteVerifiedBuilds is the contract-build migration step's write: the
// builds verified at ledger (records at that ledger) and the builds marker
// at ledger, in one transaction. It does not move the cursor.
func (s *Store) WriteVerifiedBuilds(ctx context.Context, cursorName, cursorKind string, ledger int64, records []bindings.ConfigRecord) error {
	if _, err := s.trustGate(trustSeedBuilds, "seed step builds"); err != nil {
		return err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.putConfig(ctx, tx, records); err != nil {
		return err
	}
	var cursorLedger int64
	if err := tx.QueryRow(ctx, `SELECT ledger FROM cursors WHERE name = $1`, cursorName).Scan(&cursorLedger); err != nil {
		return fmt.Errorf("read cursor %s for the builds marker: %w", cursorName, err)
	}
	if cursorLedger != ledger {
		return fmt.Errorf("builds verified at %d but cursor %s is at %d", ledger, cursorName, cursorLedger)
	}
	if err := upsertBuildsMarker(ctx, tx, cursorName, cursorKind, ledger); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// persistLedgerLightInTx is persistLedgerInTx minus the seven high-volume
// tables the vectorized path flushes set-based for the whole batch — exactly
// the per-adapter/per-key writes whose relative order matters.
func (s *Store) persistLedgerLightInTx(ctx context.Context, tx pgx.Tx, cursorName string, lp LedgerPersist) error {
	ledgerSeq := lp.LedgerSeq
	for _, checkpoint := range lp.FoldCheckpoints {
		if checkpoint.LedgerSeq != ledgerSeq {
			return fmt.Errorf("fold checkpoint ledger %d does not match gold ledger %d", checkpoint.LedgerSeq, ledgerSeq)
		}
	}
	for _, write := range lp.Writes {
		if write.Output == nil {
			continue
		}
		if err := upsertProtocol(ctx, tx, write); err != nil {
			return err
		}
		if err := upsertContracts(ctx, tx, ledgerSeq, write.Output.Contracts); err != nil {
			return err
		}
		if err := upsertAssets(ctx, tx, write.Protocol, write.Output.Reserves, s.decimals); err != nil {
			return err
		}
		// blend_positions_current is low-cardinality per ledger under dirty-mode
		// emission (O(dirty), the same set blend_position_snapshots' vectorized
		// insert collects below) so it rides the per-ledger light path, in ledger
		// order, rather than the batch-wide vectorized flush.
		if err := applyPositionsCurrent(ctx, tx, write.Protocol, write.Output.Positions); err != nil {
			return err
		}
		status, errText := adapterHealthForWrite(write)
		if err := upsertAdapterHealth(ctx, tx, write.AdapterID, status, write.ContractsTracked, write.Version, ledgerSeq, errText); err != nil {
			return err
		}
	}
	if err := s.putConfig(ctx, tx, lp.ConfigRecords); err != nil {
		return err
	}
	if err := upsertPositionEntries(ctx, tx, lp.PositionEntries); err != nil {
		return err
	}
	return putFoldCheckpoints(ctx, tx, cursorName, lp.FoldCheckpoints)
}

// persistLedgerInTx applies one ledger's gold writes inside the caller's
// transaction — the shared body of the per-ledger and batched commit paths, so
// batching cannot drift from the single-ledger semantics. changeOnlyFloor
// bounds the snapshot writers' change-only baseline (see
// PersistLedgersBounded); 0 keeps the unbounded serial lookback.
func (s *Store) persistLedgerInTx(ctx context.Context, tx pgx.Tx, cursorName string, lp LedgerPersist, changeOnlyFloor int64) error {
	ledgerSeq := lp.LedgerSeq
	closeTime := lp.CloseTime
	writes := lp.Writes
	routingQuarantine := lp.RoutingQuarantine
	configRecords := lp.ConfigRecords
	for _, checkpoint := range lp.FoldCheckpoints {
		if checkpoint.LedgerSeq != ledgerSeq {
			return fmt.Errorf("fold checkpoint ledger %d does not match gold ledger %d", checkpoint.LedgerSeq, ledgerSeq)
		}
	}

	for _, write := range writes {
		if write.Output == nil {
			continue
		}
		if err := upsertProtocol(ctx, tx, write); err != nil {
			return err
		}
		if err := upsertContracts(ctx, tx, ledgerSeq, write.Output.Contracts); err != nil {
			return err
		}
		// The asset registry is still a plain current-state table (it is not a
		// valued snapshot entity); keep upserting it from the same []Reserve.
		if err := upsertAssets(ctx, tx, write.Protocol, write.Output.Reserves, s.decimals); err != nil {
			return err
		}
		// The per-ledger blend_reserve_snapshots row is now the SOLE gold write for
		// reserves — current state is served by blend_reserve_snapshots_current, so there
		// is no plain reserves table to keep in sync.
		if err := insertReserveSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.Reserves, changeOnlyFloor); err != nil {
			return err
		}
		// blend_reserve_emission_snapshots is the sole gold write for per-reserve-side
		// emission config; current state is blend_reserve_emission_snapshots_current.
		if err := insertReserveEmissionSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.ReserveEmissions, changeOnlyFloor); err != nil {
			return err
		}
		// blend_user_emission_snapshots is the per-user emission accrual twin;
		// current state is blend_user_emission_snapshots_current.
		if err := insertUserEmissionSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.UserEmissions, changeOnlyFloor); err != nil {
			return err
		}
		// blend_auction_snapshots / blend_queued_reserve_snapshots are the
		// temporary-state lifecycle tables (auction and queued-reserve
		// transitions); current state is the matching latest-then-active
		// _current views.
		if err := insertAuctionSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.AuctionLifecycle, changeOnlyFloor); err != nil {
			return err
		}
		if err := insertQueuedReserveSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.QueuedReserveLifecycle, changeOnlyFloor); err != nil {
			return err
		}
		// blend_backstop_snapshots is the pool-level twin of blend_reserve_snapshots:
		// the sole gold write for a pool's aggregate backstop total.
		if err := insertBackstopSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.Backstops, changeOnlyFloor); err != nil {
			return err
		}
		// A protocol with its own exact-name feed (aquarius_activities,
		// soroswap_activities) flushes via persistAMM — never the blend feed,
		// whose normalization would coerce the AMM vocabulary.
		if write.AMMTables.Activities == "" {
			if err := insertActivities(ctx, tx, write.Protocol, write.Output.Activities); err != nil {
				return err
			}
		}
		// blend_position_snapshots is the sole gold write for position HISTORY;
		// blend_positions_current is the current-state twin (migration 014),
		// replaced atomically per touched key.
		if err := insertPositionSnapshots(ctx, tx, closeTime, write.Protocol, write.Output.Positions, changeOnlyFloor); err != nil {
			return err
		}
		if err := applyPositionsCurrent(ctx, tx, write.Protocol, write.Output.Positions); err != nil {
			return err
		}
		// position_summary_snapshots (change-only) is the sole gold write for the
		// per-account roll-up; current state is the position_summary_snapshots_current
		// view over this history.
		if err := insertPositionSummarySnapshots(ctx, tx, closeTime, write.Output.Summaries, changeOnlyFloor); err != nil {
			return err
		}
		if err := insertQuarantine(ctx, tx, write.Output.Quarantine); err != nil {
			return err
		}
		status, errText := adapterHealthForWrite(write)
		if err := upsertAdapterHealth(ctx, tx, write.AdapterID, status, write.ContractsTracked, write.Version, ledgerSeq, errText); err != nil {
			return err
		}
	}

	if err := insertQuarantine(ctx, tx, routingQuarantine); err != nil {
		return err
	}
	// The scoped orphan-sweep is a store method run in THIS same tx, before
	// Commit — a corrected reprojection can never leave an orphan the fold would
	// not produce. No-op under the constructive default.
	if s.writeMode == WriteReprojectWithSweep {
		if err := s.SweepOrphans(ctx, tx, ledgerSeq, writes); err != nil {
			return err
		}
	}
	// Adapter config snapshots join this same tx, so a ledger's config changes and
	// its cursor advance commit atomically — a restart can never read a cursor ahead
	// of the config that was live at it.
	if err := s.putConfig(ctx, tx, configRecords); err != nil {
		return err
	}
	if err := upsertPositionEntries(ctx, tx, lp.PositionEntries); err != nil {
		return err
	}
	if err := putFoldCheckpoints(ctx, tx, cursorName, lp.FoldCheckpoints); err != nil {
		return err
	}
	return nil
}

// entitySweep describes one per-ledger snapshot table the orphan-sweep manages:
// the table name, the identity columns its concat_ws key is built from (as the
// exact SQL fragment, byte-matching the produced-key builder), and how to derive
// this ledger's produced identity keys from a write. Adding a snapshot entity is
// one slice entry, not another hand-written DELETE.
type entitySweep struct {
	table        string
	identityCols string
	keys         func(w AdapterLedgerWrite) []string
}

// snapshotSweeps is the set of per-ledger snapshot tables swept on a corrective
// reprojection. Constructive replay never calls this sweep. Each entry's
// identityCols must match its keyFn column order/separator exactly so the
// SQL-side row key and the Go-side produced key compare byte-for-byte.
var snapshotSweeps = []entitySweep{
	{
		table:        "blend_position_snapshots",
		identityCols: "address, protocol, contract, asset_id, position_type::text",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.Positions))
			for _, p := range w.Output.Positions {
				out = append(out, positionSnapshotKey(w.Protocol, p))
			}
			return out
		},
	},
	{
		table:        "blend_reserve_snapshots",
		identityCols: "protocol, contract, asset_id",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.Reserves))
			for _, r := range w.Output.Reserves {
				out = append(out, reserveSnapshotKey(w.Protocol, r))
			}
			return out
		},
	},
	{
		table:        "blend_reserve_emission_snapshots",
		identityCols: "protocol, contract, asset_id, side",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.ReserveEmissions))
			for _, e := range w.Output.ReserveEmissions {
				out = append(out, reserveEmissionSnapshotKey(w.Protocol, e))
			}
			return out
		},
	},
	{
		table:        "blend_user_emission_snapshots",
		identityCols: "address, protocol, contract, reserve_token_id::text",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.UserEmissions))
			for _, u := range w.Output.UserEmissions {
				out = append(out, userEmissionSnapshotKey(w.Protocol, u))
			}
			return out
		},
	},
	{
		table:        "blend_auction_snapshots",
		identityCols: "protocol, contract, user_address, auction_type",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.AuctionLifecycle))
			for _, a := range w.Output.AuctionLifecycle {
				out = append(out, auctionSnapshotKey(w.Protocol, a))
			}
			return out
		},
	},
	{
		table:        "blend_queued_reserve_snapshots",
		identityCols: "protocol, contract, asset_id",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.QueuedReserveLifecycle))
			for _, q := range w.Output.QueuedReserveLifecycle {
				out = append(out, queuedReserveSnapshotKey(w.Protocol, q))
			}
			return out
		},
	},
	{
		table:        "position_summary_snapshots",
		identityCols: "address, protocol",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.Summaries))
			for _, sum := range w.Output.Summaries {
				out = append(out, positionSummarySnapshotKey(w.Protocol, sum))
			}
			return out
		},
	},
	{
		table:        "blend_backstop_snapshots",
		identityCols: "protocol, contract",
		keys: func(w AdapterLedgerWrite) []string {
			out := make([]string, 0, len(w.Output.Backstops))
			for _, b := range w.Output.Backstops {
				out = append(out, backstopSnapshotKey(w.Protocol, b))
			}
			return out
		},
	},
}

// SweepOrphans deletes per-ledger snapshot rows at ledgerSeq whose identity was
// NOT produced by this ledger's writes — the orphan-sweep. It derives the
// produced (identity) key set internally from the writes already handed to
// PersistLedger (no extra plumbing, no signature change) and runs one bounded
// delete per snapshot table (positions, reserves, summaries) inside the caller's
// transaction. An empty produced set means the ledger produced nothing for that
// table, so every row at the ledger is an orphan.
func (s *Store) SweepOrphans(ctx context.Context, tx pgx.Tx, ledgerSeq int64, writes []AdapterLedgerWrite) error {
	for _, entity := range snapshotSweeps {
		produced := make([]string, 0)
		for _, write := range writes {
			if write.Output == nil {
				continue
			}
			produced = append(produced, entity.keys(write)...)
		}
		// The `ledger BETWEEN $1 AND $1` scope is load-bearing: the sweep only ever
		// deletes rows AT this ledger, never history, so a range reprojection is the
		// sum of per-ledger sweeps and an unchanged account's change-only row at an
		// earlier ledger is never touched. The table and identity columns are
		// compile-time constants from snapshotSweeps, never request input.
		query := fmt.Sprintf(`
			DELETE FROM %s
			WHERE ledger BETWEEN $1 AND $1
			  AND concat_ws(E'\x1f', %s) <> ALL($2::text[])
		`, entity.table, entity.identityCols)
		if _, err := tx.Exec(ctx, query, ledgerSeq, produced); err != nil {
			return err
		}
	}
	return nil
}

// positionSnapshotKey / reserveSnapshotKey / positionSummarySnapshotKey build the
// produced-identity key with the same separator + column order the SweepOrphans
// concat_ws uses, so the Go-side produced set and the SQL-side row key compare
// byte-for-byte.
func positionSnapshotKey(protocol string, p bindings.Position) string {
	return strings.Join([]string{
		p.Address, protocol, p.ContractID, p.AssetID, normalizePositionType(string(p.PositionType)),
	}, "\x1f")
}

func reserveSnapshotKey(protocol string, r bindings.Reserve) string {
	return strings.Join([]string{protocol, r.ContractID, r.AssetID}, "\x1f")
}

func reserveEmissionSnapshotKey(protocol string, e bindings.ReserveEmission) string {
	return strings.Join([]string{protocol, e.ContractID, e.AssetID, e.Side}, "\x1f")
}

func userEmissionSnapshotKey(protocol string, u bindings.UserEmission) string {
	return strings.Join([]string{u.Address, protocol, u.ContractID, strconv.Itoa(int(u.ReserveTokenID))}, "\x1f")
}

func auctionSnapshotKey(protocol string, a bindings.AuctionLifecycle) string {
	return strings.Join([]string{protocol, a.ContractID, a.UserAddress, a.AuctionType}, "\x1f")
}

func queuedReserveSnapshotKey(protocol string, q bindings.QueuedReserveLifecycle) string {
	return strings.Join([]string{protocol, q.ContractID, q.AssetID}, "\x1f")
}

func positionSummarySnapshotKey(protocol string, s bindings.PositionSummary) string {
	return strings.Join([]string{s.Address, protocol}, "\x1f")
}

func backstopSnapshotKey(protocol string, b bindings.Backstop) string {
	return strings.Join([]string{protocol, b.ContractID}, "\x1f")
}

func adapterHealthForWrite(write AdapterLedgerWrite) (string, string) {
	if write.Output == nil {
		return "degraded", "adapter output missing"
	}
	// ReserveEmissions and UserEmissions are deliberately excluded from the
	// normalized count: both are legitimately empty for pools with no emission
	// state (absent-not-zero), so counting them would neither strengthen the
	// "state produced no output" signal nor change the quarantine-volume ratio
	// the thresholds below were tuned against.
	normalized := len(write.Output.Contracts) + len(write.Output.Reserves) + len(write.Output.Positions) + len(write.Output.Summaries) + len(write.Output.Activities)
	stateInputs := write.StatePoolCount + write.StateUserCount + write.StateBackstopCount
	if stateInputs > 0 && normalized == 0 {
		return "degraded", "non-empty state produced no normalized output"
	}
	if write.StatePoolCount > 0 && len(write.Output.Reserves) == 0 && len(write.Output.Positions) == 0 {
		return "degraded", "state pools produced no reserves or positions"
	}
	if len(write.Output.Quarantine) >= 10 && len(write.Output.Quarantine) > normalized {
		return "degraded", "quarantine volume exceeded normalized output"
	}
	if write.InputEventCount > 0 && len(write.Output.Activities) == 0 && len(write.Output.Quarantine) >= write.InputEventCount {
		return "degraded", "all routed events quarantined"
	}
	return "healthy", ""
}

// MarkAdapterFailure flags an adapter unhealthy in gold's protocols table
// with the failing ledger and error text, so the serving side can surface
// a stalled protocol without reading relay logs.
func (s *Store) MarkAdapterFailure(ctx context.Context, adapterID, version string, contractsTracked int, ledgerSeq int64, runErr error) error {
	errText := ""
	if runErr != nil {
		errText = runErr.Error()
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO adapter_health (
			adapter_id, status, contracts_tracked, last_sync_ledger, last_sync_at, version, error, error_count_1h, updated_at
		) VALUES ($1, 'degraded', $2, $3, now(), $4, NULLIF($5,''), 1, now())
		ON CONFLICT (adapter_id) DO UPDATE SET
			status = EXCLUDED.status,
			contracts_tracked = EXCLUDED.contracts_tracked,
			last_sync_ledger = EXCLUDED.last_sync_ledger,
			last_sync_at = EXCLUDED.last_sync_at,
			version = EXCLUDED.version,
			error = EXCLUDED.error,
			error_count_1h = adapter_health.error_count_1h + 1,
			updated_at = now()
	`, adapterID, contractsTracked, ledgerSeq, version, errText)
	return err
}

// AdapterHealthRow is the part of an adapter_health row the relay reads back.
type AdapterHealthRow struct {
	Status         string
	LastSyncLedger int64
	Error          string
}

// AdapterHealth reads one adapter's health row.
func (s *Store) AdapterHealth(ctx context.Context, adapterID string) (AdapterHealthRow, bool, error) {
	var row AdapterHealthRow
	var ledger *int64
	var errText *string
	err := s.pool.QueryRow(ctx, `
		SELECT status::text, last_sync_ledger, error FROM adapter_health WHERE adapter_id = $1
	`, adapterID).Scan(&row.Status, &ledger, &errText)
	if err == pgx.ErrNoRows {
		return AdapterHealthRow{}, false, nil
	}
	if err != nil {
		return AdapterHealthRow{}, false, err
	}
	if ledger != nil {
		row.LastSyncLedger = *ledger
	}
	if errText != nil {
		row.Error = *errText
	}
	return row, true, nil
}

// VersionHold is a protocol held by a contract-version refusal, as the relay
// records it in gold: its frontier cursor row (the last ledger it folded) and
// fold-freshness row, and a protocol_cursor_bindings row binding the
// protocol's live_tail freshness to that frontier cursor, so a reader that
// resolves a protocol's freshness through the bindings sees the frontier, not
// the main cursor the other protocols keep advancing.
type VersionHold struct {
	Protocol   string
	CursorName string
	CursorKind string
	Frontier   int64
	CloseTime  time.Time
	// Metadata is the binding row's metadata (JSON): the refusal.
	Metadata []byte
	// Records are config records that must be durable with the hold: the
	// builds verified (or removed as unverified) at the resume point of a
	// protocol held before it folded a ledger. Without them a later start or
	// catch-up would restore the builds the hold refused.
	Records []bindings.ConfigRecord
}

// HoldBindingPurpose is the protocol_cursor_bindings purpose a hold binds.
const HoldBindingPurpose = "live_tail"

// RecordVersionHold writes a hold's frontier cursor, its freshness row and
// its binding in one transaction.
func (s *Store) RecordVersionHold(ctx context.Context, hold VersionHold) error {
	if hold.Frontier <= 0 {
		return fmt.Errorf("version hold frontier must be > 0")
	}
	if hold.CloseTime.IsZero() {
		return fmt.Errorf("version hold frontier %d requires its committed close time", hold.Frontier)
	}
	if _, err := s.trustGate(trustHold, "version hold "+hold.CursorName); err != nil {
		return err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.putConfig(ctx, tx, hold.Records); err != nil {
		return err
	}
	// A hold's frontier is where the protocol stands, not a high-water mark:
	// a pinned re-fold that holds again below an older hold moves it down, so
	// the held protocol's age stays true (RULE.md A2).
	if !hold.CloseTime.IsZero() {
		if _, err := tx.Exec(ctx, `UPDATE relay_fold_freshness SET last_indexed_ledger = $2, last_indexed_at = $3, updated_at = now()
			WHERE cursor_name = $1 AND last_indexed_ledger > $2`, hold.CursorName, hold.Frontier, hold.CloseTime.UTC()); err != nil {
			return err
		}
	}
	if err := upsertFoldFreshnessIndexedAt(ctx, tx, hold.CursorName, hold.Frontier, hold.CloseTime); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE cursors SET ledger = $2, updated_at = now() WHERE name = $1 AND ledger > $2`, hold.CursorName, hold.Frontier); err != nil {
		return err
	}
	if err := upsertCursor(ctx, tx, hold.CursorName, hold.CursorKind, hold.Frontier); err != nil {
		return err
	}
	// A binding the protocol already has for this purpose (not this hold's)
	// is kept inside the hold's metadata, and put back when the hold clears.
	meta, err := holdBindingMetadata(ctx, tx, hold)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO protocol_cursor_bindings (protocol, purpose, cursor_name, metadata)
		VALUES ($1, $2, $3, $4::jsonb)
		ON CONFLICT (protocol, purpose) DO UPDATE SET cursor_name = EXCLUDED.cursor_name, metadata = EXCLUDED.metadata
	`, hold.Protocol, HoldBindingPurpose, hold.CursorName, meta); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// heldBindingKey is the key of a hold's binding metadata that keeps the
// binding the hold replaced.
const heldBindingKey = "replaced_binding"

type replacedBinding struct {
	CursorName string          `json:"cursor_name"`
	Metadata   json.RawMessage `json:"metadata,omitempty"`
}

// holdBindingMetadata is the hold's binding metadata: the refusal, plus the
// binding the hold replaces, if the protocol has one for this purpose that is
// not the hold's own. A hold re-recorded over itself keeps what the first
// recording saved.
func holdBindingMetadata(ctx context.Context, tx pgx.Tx, hold VersionHold) (any, error) {
	doc := map[string]json.RawMessage{}
	if len(hold.Metadata) > 0 {
		if err := json.Unmarshal(hold.Metadata, &doc); err != nil {
			return nil, fmt.Errorf("version hold metadata: %w", err)
		}
	}
	var cursorName string
	var existing []byte
	err := tx.QueryRow(ctx, `SELECT cursor_name, metadata FROM protocol_cursor_bindings WHERE protocol = $1 AND purpose = $2`,
		hold.Protocol, HoldBindingPurpose).Scan(&cursorName, &existing)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return nil, err
	case cursorName != hold.CursorName:
		raw, err := json.Marshal(replacedBinding{CursorName: cursorName, Metadata: existing})
		if err != nil {
			return nil, err
		}
		doc[heldBindingKey] = raw
	default:
		var prev map[string]json.RawMessage
		if len(existing) > 0 && json.Unmarshal(existing, &prev) == nil {
			if saved, ok := prev[heldBindingKey]; ok {
				doc[heldBindingKey] = saved
			}
		}
	}
	if len(doc) == 0 {
		return nil, nil
	}
	return json.Marshal(doc)
}

// restoreHoldBinding puts back the binding a hold replaced, or deletes the
// hold's binding when it replaced none. A binding that no longer names the
// hold cursor is left alone.
func restoreHoldBinding(ctx context.Context, tx pgx.Tx, protocol, cursorName string) error {
	var meta []byte
	err := tx.QueryRow(ctx, `SELECT metadata FROM protocol_cursor_bindings WHERE protocol = $1 AND purpose = $2 AND cursor_name = $3`,
		protocol, HoldBindingPurpose, cursorName).Scan(&meta)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var doc map[string]json.RawMessage
	if len(meta) > 0 {
		_ = json.Unmarshal(meta, &doc)
	}
	if saved, ok := doc[heldBindingKey]; ok {
		var prev replacedBinding
		if err := json.Unmarshal(saved, &prev); err != nil {
			return fmt.Errorf("version hold replaced binding: %w", err)
		}
		var prevMeta any
		if len(prev.Metadata) > 0 && string(prev.Metadata) != "null" {
			prevMeta = []byte(prev.Metadata)
		}
		_, err := tx.Exec(ctx, `UPDATE protocol_cursor_bindings SET cursor_name = $4, metadata = $5::jsonb WHERE protocol = $1 AND purpose = $2 AND cursor_name = $3`,
			protocol, HoldBindingPurpose, cursorName, prev.CursorName, prevMeta)
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM protocol_cursor_bindings WHERE protocol = $1 AND purpose = $2 AND cursor_name = $3`,
		protocol, HoldBindingPurpose, cursorName)
	return err
}

// ClearVersionHold deletes a resolved hold, in one transaction: its binding
// (only if it still names the hold cursor) goes back to the binding the hold
// replaced, or is deleted when it replaced none; its freshness row and its
// cursor row are deleted.
func (s *Store) ClearVersionHold(ctx context.Context, protocol, cursorName string) error {
	if clear, _ := s.trustGate(trustHoldClear, "clear version hold"); !clear {
		// The hold stays; the next writing start resolves it.
		return nil
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := restoreHoldBinding(ctx, tx, protocol, cursorName); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM relay_fold_freshness WHERE cursor_name = $1`, cursorName); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM cursors WHERE name = $1`, cursorName); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func upsertProtocol(ctx context.Context, tx pgx.Tx, write AdapterLedgerWrite) error {
	display := write.ProtocolDisplayName
	if strings.TrimSpace(display) == "" {
		display = write.Protocol
	}
	indexingMode := normalizeIndexingMode(write.ProtocolIndexingMode)
	status := normalizeProtocolStatus(write.ProtocolStatus)
	supportedPositionTypes := normalizeSupportedPositionTypes(write.SupportedPositionTypes)
	_, err := tx.Exec(ctx, `
		INSERT INTO protocols (
			id, display_name, indexing_mode, has_activity_feed, adapter_id, supported_position_types, status, metadata, created_at
		) VALUES ($1, $2, $3::indexing_mode, $4, $5, $6::position_type[], $7::protocol_status, '{}'::jsonb, now())
		ON CONFLICT (id) DO UPDATE SET
			display_name = EXCLUDED.display_name,
			adapter_id = EXCLUDED.adapter_id,
			indexing_mode = EXCLUDED.indexing_mode,
			has_activity_feed = EXCLUDED.has_activity_feed,
			supported_position_types = EXCLUDED.supported_position_types,
			status = EXCLUDED.status
	`, write.Protocol, display, indexingMode, write.ProtocolHasActivityFeed, write.AdapterID, supportedPositionTypes, status)
	return err
}

// upsertContracts is ledger-guarded: chunked replay commits disjoint ledger
// ranges in arbitrary order, so every mutable column resolves by write-ledger
// recency (via last_write_ledger), never by commit order — except
// discovered_at_ledger, whose first-seen semantics make it a LEAST merge that
// applies from every write, stale or not.
func upsertContracts(ctx context.Context, tx pgx.Tx, ledgerSeq int64, contracts []bindings.Contract) error {
	for _, c := range contracts {
		name := c.Address
		version := c.Metadata["scalar_version"]
		if version == "" {
			version = "v2"
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO contracts (
				address, protocol, contract_type, name, version, wasm_hash, status,
				status_updated_at, position_types, discovered_at_ledger, last_write_ledger, metadata, created_at
			) VALUES (
				$1, $2, $3::contract_type, $4, $5, NULLIF($6,''), $7::contract_status,
				now(), ARRAY['supply','collateral','liability','backstop']::position_type[], $8, $10, $9, now()
			)
			ON CONFLICT (address) DO UPDATE SET
				protocol = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.protocol ELSE contracts.protocol END,
				contract_type = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.contract_type ELSE contracts.contract_type END,
				-- contracts.name feeds Orion's pool_name and has the same address
				-- fallback as assets.symbol (in-fold pool-Name decode is lidapters#8):
				-- keep a curated display name unless a REAL name arrives.
				name = CASE
					WHEN EXCLUDED.last_write_ledger < COALESCE(contracts.last_write_ledger, 0) THEN contracts.name
					WHEN NULLIF(EXCLUDED.name, '') IS NOT NULL
					     AND EXCLUDED.name IS DISTINCT FROM EXCLUDED.address THEN EXCLUDED.name
					WHEN NULLIF(contracts.name, '') IS NOT NULL
					     AND contracts.name IS DISTINCT FROM contracts.address THEN contracts.name
					ELSE EXCLUDED.name
				END,
				version = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.version ELSE contracts.version END,
				-- Provenance never erodes (relay.rs CONTRACTS_UPSERT, #134): a
				-- write that carries no wasm hash keeps the stored one; a newer
				-- hash wins; a stale write only fills a missing one.
				wasm_hash = CASE
					WHEN EXCLUDED.wasm_hash IS NULL THEN contracts.wasm_hash
					WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0) THEN EXCLUDED.wasm_hash
					ELSE COALESCE(contracts.wasm_hash, EXCLUDED.wasm_hash)
				END,
				status = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.status ELSE contracts.status END,
				status_updated_at = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.status_updated_at ELSE contracts.status_updated_at END,
				position_types = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN EXCLUDED.position_types ELSE contracts.position_types END,
				discovered_at_ledger = LEAST(contracts.discovered_at_ledger, EXCLUDED.discovered_at_ledger),
				-- metadata is a key MERGE, not an overwrite: a newer write's keys
				-- win, a stale write only fills keys the row lacks. Catalogue
				-- provenance (factory, deployment_ledger, deployment_time,
				-- share_token) written by the relay.rs catalogue pass survives a
				-- fold that does not carry it.
				metadata = CASE WHEN EXCLUDED.last_write_ledger >= COALESCE(contracts.last_write_ledger, 0)
					THEN COALESCE(contracts.metadata, '{}'::jsonb) || EXCLUDED.metadata
					ELSE EXCLUDED.metadata || COALESCE(contracts.metadata, '{}'::jsonb) END,
				last_write_ledger = GREATEST(contracts.last_write_ledger, EXCLUDED.last_write_ledger)
		`, c.Address, c.Protocol, normalizeContractType(c.ContractType), name, version, c.WasmHash, normalizeContractStatus(c.Status), c.FirstSeenLedger, mapJSON(c.Metadata), ledgerSeq)
		if err != nil {
			return err
		}
	}
	return nil
}

// upsertAssets maintains the asset registry (symbol/decimals/price) from the
// per-ledger []Reserve. The registry is a plain current-state table, not a valued
// snapshot entity, so it keeps its in-place upsert; the reserve economic state
// itself is written only to blend_reserve_snapshots (current served by the view).
func upsertAssets(ctx context.Context, tx pgx.Tx, protocol string, reserves []bindings.Reserve, resolver TokenDecimalsResolver) error {
	for _, r := range reserves {
		reserveMetadata := map[string]any{}
		for k, v := range r.Metadata {
			reserveMetadata[k] = v
		}
		decimals, decimalsKnown := reserveAssetDecimals(r.Metadata["asset_decimals"])
		decimalsSource := "reserve_config"
		if !decimalsKnown && resolver != nil {
			// The fold could not carry this asset's decimals, so ask the token
			// contract itself. This is what turns the refusal below into
			// coverage: an asset the adapter knows nothing about can still be
			// registered at its real scale. A resolver that cannot answer
			// falls through to the refusal — never to a default.
			if resolved, err := resolver.ResolveDecimals(ctx, r.AssetID); err == nil {
				decimals, decimalsKnown = resolved, true
				decimalsSource = "token_contract"
				reserveMetadata["asset_decimals"] = strconv.FormatInt(int64(resolved), 10)
			}
		}
		if !decimalsKnown {
			reserveMetadata["asset_decimals"] = nil
			reserveMetadata["asset_decimals_unavailable"] = true
			continue
		}
		reserveMetadata["asset_decimals_source"] = decimalsSource
		// These sanitize the shared reserve metadata the asset registry records —
		// zeroed factors / a missing oracle contract become explicit "unavailable"
		// flags in assets.metadata. Their numeric results fed the retired plain
		// reserves table; only the metadata side effect is still needed here.
		price := reserveOraclePrice(protocol, reserveMetadata, firstNonEmpty(r.Metadata["oracle_price_usd"], r.Metadata["oracle_price"]))
		reserveFactor(protocol, reserveMetadata, "c_factor", r.CFactor)
		reserveFactor(protocol, reserveMetadata, "l_factor", r.LFactor)
		reserveOracleContract(protocol, reserveMetadata, r.OracleContract)
		symbol := firstNonEmpty(r.Metadata["asset_symbol"], r.AssetID)
		name := firstNonEmpty(r.Metadata["asset_name"], symbol)
		// Provenance is producer-owned (V1-05 D-02): the writer cannot infer
		// how an adapter obtained a price, so an omitted price_source stays
		// empty here and persists as NULL — never defaulted to pool_oracle.
		priceSource := r.Metadata["price_source"]
		assetTags := parseTags(r.Metadata["asset_tags"])

		_, err := tx.Exec(ctx, `
			INSERT INTO assets (
				contract_id, symbol, name, decimals, asset_type, issuer, tags,
				price_usd, price_source, price_updated_at, price_ledger, metadata
			) VALUES (
				$1, $2, $3, $4, 'soroban', NULL, $5,
				NULLIF($6,'')::numeric,
				-- Cast conditional on both values: a non-null price with empty
				-- provenance must persist NULL provenance, not fail the write.
				CASE WHEN NULLIF($6,'') IS NULL OR NULLIF($7,'') IS NULL THEN NULL ELSE $7::price_source END,
				now(), $8, $9
			)
			ON CONFLICT (contract_id) DO UPDATE SET
				-- Curated-enrichment preservation: the fold cannot decode a token's
				-- symbol/name yet (full in-fold SEP-41 decode is lidapters#8), so its
				-- symbol falls back to the raw contract address and name falls back to
				-- symbol. An incoming value is REAL only when non-empty and distinct
				-- from the contract id; otherwise a curated value already in gold wins.
				-- A real decoded value (once lidapters#8 lands) still overwrites.
				symbol = CASE
					WHEN NULLIF(EXCLUDED.symbol, '') IS NOT NULL
					     AND EXCLUDED.symbol IS DISTINCT FROM EXCLUDED.contract_id THEN EXCLUDED.symbol
					WHEN NULLIF(assets.symbol, '') IS NOT NULL
					     AND assets.symbol IS DISTINCT FROM assets.contract_id THEN assets.symbol
					ELSE EXCLUDED.symbol
				END,
				name = CASE
					WHEN NULLIF(EXCLUDED.name, '') IS NOT NULL
					     AND EXCLUDED.name IS DISTINCT FROM EXCLUDED.contract_id THEN EXCLUDED.name
					WHEN NULLIF(assets.name, '') IS NOT NULL
					     AND assets.name IS DISTINCT FROM assets.contract_id THEN assets.name
					ELSE EXCLUDED.name
				END,
				decimals = EXCLUDED.decimals,
				tags = EXCLUDED.tags,
				price_usd = EXCLUDED.price_usd,
				price_source = EXCLUDED.price_source,
				-- price_updated_at marks when the price last actually moved, not
				-- when the fold last touched the row. Advancing it every pass
				-- (the fold rewrites reserves each ledger they appear in) would
				-- make it a fold-activity timestamp and poison any staleness
				-- signal built on it, so only advance when the price changes.
				-- Oracle staleness (V1-05 D-03) derives from
				-- metadata.oracle_timestamp — the source observation time —
				-- never from this column: an unchanged but freshly confirmed
				-- oracle round updates the metadata timestamp while leaving
				-- price_updated_at untouched.
				price_updated_at = CASE
					WHEN EXCLUDED.price_usd IS DISTINCT FROM assets.price_usd
					THEN EXCLUDED.price_updated_at
					ELSE assets.price_updated_at
				END,
				price_ledger = EXCLUDED.price_ledger,
				metadata = EXCLUDED.metadata
			-- Ledger-guarded: chunked replay commits disjoint ranges in arbitrary
			-- order, so the highest-ledger write must win — a stale chunk's price
			-- (or metadata) can never overwrite a newer one. Same-ledger writes
			-- (>=) keep their in-fold order, matching the serial writer.
			WHERE assets.price_ledger IS NULL OR EXCLUDED.price_ledger >= assets.price_ledger
		`, r.AssetID, symbol, name, decimals, assetTags, price, priceSource, r.LedgerSeq, mapJSONAny(reserveMetadata))
		if err != nil {
			return err
		}
	}
	return nil
}

// insertActivities upserts into the blend_activities hypertable (migration 009).
// The dedupe key is (tx_hash, event_index, timestamp): TimescaleDB requires the
// partitioning column in every unique index, and the widened key is semantically
// identical to the old (tx_hash, event_index) — a transaction exists in exactly
// one ledger, so it has exactly one close timestamp.
func insertActivities(ctx context.Context, tx pgx.Tx, protocol string, activities []bindings.Activity) error {
	for _, a := range activities {
		meta := cloneMap(a.Metadata)
		if a.Direction != "" {
			meta["direction"] = a.Direction
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_activities (
				address, protocol, activity_type, contract, asset_id, asset_symbol,
				amount, usd_value, share_amount, share_type, counterparty,
				metadata, tx_hash, ledger, event_index, timestamp
			) VALUES (
				$1, $2, $3::activity_type, $4, NULLIF($5,''), NULLIF($6,''),
				NULLIF($7,'')::numeric, NULLIF($8,'')::numeric, NULLIF($9,'')::numeric, NULLIF($10,''), NULLIF($11,''),
				$12, $13, $14, $15, $16
			)
			ON CONFLICT (tx_hash, event_index, timestamp) DO UPDATE SET
				address = EXCLUDED.address,
				protocol = EXCLUDED.protocol,
				activity_type = EXCLUDED.activity_type,
				contract = EXCLUDED.contract,
				asset_id = EXCLUDED.asset_id,
				asset_symbol = EXCLUDED.asset_symbol,
				amount = EXCLUDED.amount,
				usd_value = EXCLUDED.usd_value,
				share_amount = EXCLUDED.share_amount,
				share_type = EXCLUDED.share_type,
				counterparty = EXCLUDED.counterparty,
				metadata = EXCLUDED.metadata,
				ledger = EXCLUDED.ledger
		`, a.Address, protocol, normalizeActivityType(string(a.ActivityType)), a.ContractID, a.AssetID, a.AssetSymbol, a.AmountRaw, a.USDValue, a.ShareAmount, a.ShareType, a.Counterparty, mapJSON(meta), a.TxHash, a.LedgerSeq, a.EventIndex, a.Timestamp.UTC())
		if err != nil {
			return err
		}
	}
	return nil
}

// insertPositionSnapshots appends the per-ledger blend_position_snapshots row that
// now backs the blend_position_snapshots_current view — it is the sole gold write for
// positions. time is the ledger close time (out of the identity key) so the append
// stays deterministic = f(ledger_range, code_version) with no time.Now() dependency.
//
// The writer is change-only: a position gets a new row at this ledger only when its
// economic state (share/asset amount, usd value, apy) differs from the position's
// latest snapshot at an EARLIER ledger. time and metadata are excluded from the
// comparison (close time / audit, not state), so a position whose value has not
// moved stops accumulating a redundant row every ledger — keeping the DISTINCT ON
// current view fast and bounding growth now that retention is relaxed. A same-ledger
// reprojection overwrites in place via ON CONFLICT; a row a later fold no longer
// produces is removed by the scoped orphan-sweep, which only touches the swept
// ledger, so a pre-range snapshot the current view still resolves stays intact.
func insertPositionSnapshots(ctx context.Context, tx pgx.Tx, closeTime time.Time, protocol string, positions []bindings.Position, changeOnlyFloor int64) error {
	for _, p := range positions {
		meta := map[string]any{}
		for k, v := range p.Metadata {
			meta[k] = v
		}
		if len(p.Q4WEntries) > 0 {
			entries := make([]map[string]any, 0, len(p.Q4WEntries))
			for _, entry := range p.Q4WEntries {
				entries = append(entries, map[string]any{
					"amount":    entry.Amount,
					"unlock_at": entry.UnlockAt.UTC().Format(time.RFC3339),
				})
			}
			meta["q4w_entries"] = entries
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_position_snapshots (
				time, address, protocol, contract, asset_id, position_type,
				share_amount, asset_amount, usd_value, apy, ledger, metadata
			)
			SELECT
				$1, $2, $3, $4, $5, $6::position_type,
				NULLIF($7,'')::numeric, NULLIF($8,'')::numeric, NULLIF($9,'')::numeric, NULLIF($10,'')::numeric, $11, $12
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_position_snapshots
					WHERE address = $2 AND protocol = $3 AND contract = $4 AND asset_id = $5
					  AND position_type = $6::position_type AND ledger < $11 AND ledger >= $13
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.share_amount IS NOT DISTINCT FROM NULLIF($7,'')::numeric
				  AND prev.asset_amount IS NOT DISTINCT FROM NULLIF($8,'')::numeric
				  AND prev.usd_value    IS NOT DISTINCT FROM NULLIF($9,'')::numeric
				  AND prev.apy          IS NOT DISTINCT FROM NULLIF($10,'')::numeric
			)
			ON CONFLICT (time, ledger, address, protocol, contract, asset_id, position_type) DO UPDATE SET
				share_amount = EXCLUDED.share_amount,
				asset_amount = EXCLUDED.asset_amount,
				usd_value = EXCLUDED.usd_value,
				apy = EXCLUDED.apy,
				metadata = EXCLUDED.metadata
		`, closeTime.UTC(), p.Address, protocol, p.ContractID, p.AssetID, normalizePositionType(string(p.PositionType)), p.ShareAmount, p.AssetAmount, p.USDValue, p.APY, p.LedgerSeq, mapJSONAny(meta), changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// insertReserveSnapshots is the reserve twin of insertPositionSnapshots: it appends
// one row per reserve to the per-ledger blend_reserve_snapshots table keyed
// (protocol, contract, asset_id, ledger), which now backs the
// blend_reserve_snapshots_current view — it is the sole gold write for reserves.
//
// blend_reserve_snapshots is the second per-ledger gold table the orphan-sweep manages.
// observed_at is the ledger close time (out of the key) so the append stays
// deterministic = f(ledger_range, code_version) with no time.Now() dependency.
// b_rate/d_rate come from reserve metadata (the rate-accumulator columns) when present.
//
// The writer is change-only: a reserve gets a new row at this ledger only when its
// economic state differs from the reserve's latest snapshot at an EARLIER ledger.
// The comparison covers the economic columns (supplied/borrowed, utilization, the
// APYs/caps, the factors, the b_rate/d_rate accumulators, the accrual_last_time
// checkpoint, oracle contract and rate config) and excludes observed_at and
// metadata (close time / audit, not state), so
// a reserve whose state has not moved stops accumulating a redundant row every
// ledger — keeping the DISTINCT ON current view fast and bounding growth now that
// retention is relaxed. A same-ledger reprojection overwrites in place via ON
// CONFLICT; a row a later fold no longer produces is removed by the scoped
// orphan-sweep, which only touches the swept ledger, so a pre-range snapshot the
// current view still resolves stays intact.
func insertReserveSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, reserves []bindings.Reserve, changeOnlyFloor int64) error {
	for _, r := range reserves {
		meta := map[string]any{}
		for k, v := range r.Metadata {
			meta[k] = v
		}
		reserveConfig := map[string]string{}
		for _, key := range []string{"util_target", "max_util", "r_base", "r_one", "r_two", "r_three", "rate_modifier", "reactivity", "enabled"} {
			if value := r.Metadata[key]; value != "" {
				reserveConfig[key] = value
			}
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_reserve_snapshots (
				observed_at, protocol, contract, asset_id, total_supplied, total_borrowed,
				utilization, supply_apy, borrow_apy, supply_cap, borrow_cap,
				c_factor, l_factor, b_rate, d_rate, accrual_last_time, oracle_contract, reserve_config, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4, NULLIF($5,'')::numeric, NULLIF($6,'')::numeric,
				NULLIF($7,'')::numeric, NULLIF($8,'')::numeric, NULLIF($9,'')::numeric,
				NULLIF($10,'')::numeric, NULLIF($11,'')::numeric,
				NULLIF($12,'')::numeric, NULLIF($13,'')::numeric,
				NULLIF($14,'')::numeric, NULLIF($15,'')::numeric, NULLIF($21,'')::bigint, NULLIF($16,''),
				$17, $18, $19
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_reserve_snapshots
					WHERE protocol = $2 AND contract = $3 AND asset_id = $4 AND ledger < $19 AND ledger >= $20
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.total_supplied  IS NOT DISTINCT FROM NULLIF($5,'')::numeric
				  AND prev.total_borrowed  IS NOT DISTINCT FROM NULLIF($6,'')::numeric
				  AND prev.utilization     IS NOT DISTINCT FROM NULLIF($7,'')::numeric
				  AND prev.supply_apy      IS NOT DISTINCT FROM NULLIF($8,'')::numeric
				  AND prev.borrow_apy      IS NOT DISTINCT FROM NULLIF($9,'')::numeric
				  AND prev.supply_cap      IS NOT DISTINCT FROM NULLIF($10,'')::numeric
				  AND prev.borrow_cap      IS NOT DISTINCT FROM NULLIF($11,'')::numeric
				  AND prev.c_factor        IS NOT DISTINCT FROM NULLIF($12,'')::numeric
				  AND prev.l_factor        IS NOT DISTINCT FROM NULLIF($13,'')::numeric
				  AND prev.b_rate          IS NOT DISTINCT FROM NULLIF($14,'')::numeric
				  AND prev.d_rate          IS NOT DISTINCT FROM NULLIF($15,'')::numeric
				  AND prev.accrual_last_time IS NOT DISTINCT FROM NULLIF($21,'')::bigint
				  AND prev.oracle_contract IS NOT DISTINCT FROM NULLIF($16,'')
				  AND prev.reserve_config  IS NOT DISTINCT FROM $17::jsonb
			)
			ON CONFLICT (protocol, contract, asset_id, ledger) DO UPDATE SET
				observed_at = EXCLUDED.observed_at,
				total_supplied = EXCLUDED.total_supplied,
				total_borrowed = EXCLUDED.total_borrowed,
				utilization = EXCLUDED.utilization,
				supply_apy = EXCLUDED.supply_apy,
				borrow_apy = EXCLUDED.borrow_apy,
				supply_cap = EXCLUDED.supply_cap,
				borrow_cap = EXCLUDED.borrow_cap,
				c_factor = EXCLUDED.c_factor,
				l_factor = EXCLUDED.l_factor,
				b_rate = EXCLUDED.b_rate,
				d_rate = EXCLUDED.d_rate,
				accrual_last_time = EXCLUDED.accrual_last_time,
				oracle_contract = EXCLUDED.oracle_contract,
				reserve_config = EXCLUDED.reserve_config,
				metadata = EXCLUDED.metadata
		`, observedAt.UTC(), protocol, r.ContractID, r.AssetID, r.TotalSupplied, r.TotalBorrowed,
			r.Utilization, r.SupplyAPY, r.BorrowAPY, r.SupplyCap, r.BorrowCap,
			r.CFactor, r.LFactor, r.Metadata["b_rate"], r.Metadata["d_rate"], r.OracleContract,
			mapJSON(reserveConfig), mapJSONAny(meta), r.LedgerSeq, changeOnlyFloor, r.Metadata["accrual_last_time"])
		if err != nil {
			return err
		}
	}
	return nil
}

// insertReserveEmissionSnapshots is the emission twin of insertReserveSnapshots:
// one row per (protocol, contract, asset_id, side) into the per-ledger
// blend_reserve_emission_snapshots table, backing
// blend_reserve_emission_snapshots_current. A side absent from the decoded
// state (no on-chain EmisConfig for it) simply produces no row here — never a
// fabricated eps=0 — since ReserveEmissions only carries sides that actually
// have an active config (see the blend adapter's computeState).
//
// Change-only like its siblings: a side only gets a new row when its
// eps/expiration/emission_apy or accrual checkpoint differ from its latest
// snapshot at an earlier ledger, so an unchanged emission config does not
// accumulate a redundant row every ledger. emission_apy is "" today (no
// emitted-token price feed exists yet) and lands as NULL, never a fabricated
// rate. emission_index / emission_last_time are the side's on-chain accrual
// checkpoint (lidapters v0.11.0, relay#26); "" when the accrual half is
// absent on-chain lands as NULL — absent stays absent, never zero.
func insertReserveEmissionSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, emissions []bindings.ReserveEmission, changeOnlyFloor int64) error {
	for _, e := range emissions {
		meta := map[string]any{}
		for k, v := range e.Metadata {
			meta[k] = v
		}
		var expiration *time.Time
		if !e.Expiration.IsZero() {
			t := e.Expiration.UTC()
			expiration = &t
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_reserve_emission_snapshots (
				observed_at, protocol, contract, asset_id, side, eps, expiration, emission_apy,
				emission_index, emission_last_time, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4, $5, NULLIF($6,'')::numeric, $7, NULLIF($8,'')::numeric,
				NULLIF($9,'')::numeric, NULLIF($10,'')::bigint, $11, $12
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_reserve_emission_snapshots
					WHERE protocol = $2 AND contract = $3 AND asset_id = $4 AND side = $5 AND ledger < $12 AND ledger >= $13
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.eps                IS NOT DISTINCT FROM NULLIF($6,'')::numeric
				  AND prev.expiration         IS NOT DISTINCT FROM $7
				  AND prev.emission_apy       IS NOT DISTINCT FROM NULLIF($8,'')::numeric
				  AND prev.emission_index     IS NOT DISTINCT FROM NULLIF($9,'')::numeric
				  AND prev.emission_last_time IS NOT DISTINCT FROM NULLIF($10,'')::bigint
			)
			ON CONFLICT (protocol, contract, asset_id, side, ledger) DO UPDATE SET
				observed_at        = EXCLUDED.observed_at,
				eps                = EXCLUDED.eps,
				expiration         = EXCLUDED.expiration,
				emission_apy       = EXCLUDED.emission_apy,
				emission_index     = EXCLUDED.emission_index,
				emission_last_time = EXCLUDED.emission_last_time,
				metadata           = EXCLUDED.metadata
		`, observedAt.UTC(), protocol, e.ContractID, e.AssetID, e.Side, e.EPSRaw, expiration, e.APY,
			e.IndexRaw, e.LastTimeRaw, mapJSONAny(meta), e.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// insertUserEmissionSnapshots is the per-user twin of
// insertReserveEmissionSnapshots: one row per (address, protocol, contract,
// reserve_token_id) into the per-ledger blend_user_emission_snapshots table,
// backing blend_user_emission_snapshots_current. UserEmissions only carries
// entries that exist on-chain (the pool's UserEmis(UserReserveKey) storage),
// so an absent entry produces no row — never a zero-filled one — and asset_id
// stays NULL when the adapter could not resolve the reserve token to an asset
// (never guessed; the raw reserve_token_id always rides in the key).
//
// Change-only like its siblings: a key only gets a new row when its resolved
// asset/side or accrual values differ from its latest snapshot at an earlier
// ledger.
func insertUserEmissionSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, emissions []bindings.UserEmission, changeOnlyFloor int64) error {
	for _, u := range emissions {
		meta := map[string]any{}
		for k, v := range u.Metadata {
			meta[k] = v
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_user_emission_snapshots (
				observed_at, address, protocol, contract, reserve_token_id, asset_id, side,
				emission_index, accrued, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4, $5, NULLIF($6,''), $7,
				NULLIF($8,'')::numeric, NULLIF($9,'')::numeric, $10, $11
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_user_emission_snapshots
					WHERE address = $2 AND protocol = $3 AND contract = $4 AND reserve_token_id = $5 AND ledger < $11 AND ledger >= $12
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.asset_id       IS NOT DISTINCT FROM NULLIF($6,'')
				  AND prev.side           IS NOT DISTINCT FROM $7
				  AND prev.emission_index IS NOT DISTINCT FROM NULLIF($8,'')::numeric
				  AND prev.accrued        IS NOT DISTINCT FROM NULLIF($9,'')::numeric
			)
			ON CONFLICT (address, protocol, contract, reserve_token_id, ledger) DO UPDATE SET
				observed_at    = EXCLUDED.observed_at,
				asset_id       = EXCLUDED.asset_id,
				side           = EXCLUDED.side,
				emission_index = EXCLUDED.emission_index,
				accrued        = EXCLUDED.accrued,
				metadata       = EXCLUDED.metadata
		`, observedAt.UTC(), u.Address, protocol, u.ContractID, u.ReserveTokenID, u.AssetID, u.Side,
			u.IndexRaw, u.AccruedRaw, mapJSONAny(meta), u.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// auctionAmountsJSON serializes one auction lot/bid side as its canonical
// JSON array. The adapter emits entries sorted by asset, so the serialized
// form has no map-order dependence.
func auctionAmountsJSON(entries []bindings.AuctionAmount) []byte {
	if len(entries) == 0 {
		return []byte(`[]`)
	}
	b, err := json.Marshal(entries)
	if err != nil {
		return []byte(`[]`)
	}
	return b
}

// insertAuctionSnapshots writes one row per auction lifecycle transition
// (relay#97) into blend_auction_snapshots, backing the latest-then-active
// blend_auction_snapshots_current view. Active rows carry the payload (block,
// canonical lot/bid); inactive rows carry stable identity with NULL payloads
// — the entry went not-live, and no terminal reason is fabricated.
//
// Change-only like its siblings, with the active flag part of the comparison:
// an unchanged live auction adds no rows, a removal after a removal adds
// none, and a restore after a removal IS a change (active flips) and lands a
// new active row. An inactive row is preserved even though its payload is
// null. Replaying the same ledger is an idempotent conflict update.
func insertAuctionSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, auctions []bindings.AuctionLifecycle, changeOnlyFloor int64) error {
	for _, a := range auctions {
		meta := map[string]any{}
		for k, v := range a.Metadata {
			meta[k] = v
		}
		var block *int64
		var lot, bid []byte
		if a.Active {
			startBlock := a.Block
			block = &startBlock
			lot = auctionAmountsJSON(a.Lot)
			bid = auctionAmountsJSON(a.Bid)
		}
		// A replay may correct a previously persisted transition at this exact
		// ledger. Remove it before comparing against the latest earlier row:
		// when the correction equals that baseline, change-only persistence
		// must leave no row at this ledger rather than preserve stale state.
		if _, err := tx.Exec(ctx, `
			DELETE FROM blend_auction_snapshots
			WHERE protocol = $1 AND contract = $2 AND user_address = $3
			  AND auction_type = $4 AND ledger = $5
		`, protocol, a.ContractID, a.UserAddress, a.AuctionType, a.LedgerSeq); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_auction_snapshots (
				observed_at, protocol, contract, user_address, auction_type,
				active, block, lot, bid, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4, $5,
				$6, $7, $8, $9, $10, $11
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_auction_snapshots
					WHERE protocol = $2 AND contract = $3 AND user_address = $4 AND auction_type = $5
					  AND ledger < $11 AND ledger >= $12
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.active IS NOT DISTINCT FROM $6
				  AND prev.block  IS NOT DISTINCT FROM $7
				  AND prev.lot    IS NOT DISTINCT FROM $8::jsonb
				  AND prev.bid    IS NOT DISTINCT FROM $9::jsonb
			)
			ON CONFLICT (protocol, contract, user_address, auction_type, ledger) DO UPDATE SET
				observed_at = EXCLUDED.observed_at,
				active      = EXCLUDED.active,
				block       = EXCLUDED.block,
				lot         = EXCLUDED.lot,
				bid         = EXCLUDED.bid,
				metadata    = EXCLUDED.metadata
		`, observedAt.UTC(), protocol, a.ContractID, a.UserAddress, a.AuctionType,
			a.Active, block, lot, bid, mapJSONAny(meta), a.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// insertQueuedReserveSnapshots is the queued-reserve twin of
// insertAuctionSnapshots (relay#98): one row per ResInit lifecycle transition
// into blend_queued_reserve_snapshots. Active rows carry the raw unlock time
// and the queued config verbatim — only the fields present on-chain, absent
// fields absent, never zero-filled; inactive rows carry stable identity with
// NULL payloads. Same change-only/idempotency contract as its siblings.
func insertQueuedReserveSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, queued []bindings.QueuedReserveLifecycle, changeOnlyFloor int64) error {
	for _, q := range queued {
		meta := map[string]any{}
		for k, v := range q.Metadata {
			meta[k] = v
		}
		unlockRaw := ""
		var unlockTime *time.Time
		var newConfig []byte
		if q.Active {
			unlockRaw = q.UnlockTimeRaw
			if !q.UnlockTime.IsZero() {
				t := q.UnlockTime.UTC()
				unlockTime = &t
			}
			newConfig = mapJSON(q.NewConfig)
		}
		// See insertAuctionSnapshots: corrected same-ledger replays replace
		// stale transitions, including the case where the corrected value is
		// identical to the preceding row and therefore should be compacted.
		if _, err := tx.Exec(ctx, `
			DELETE FROM blend_queued_reserve_snapshots
			WHERE protocol = $1 AND contract = $2 AND asset_id = $3
			  AND ledger = $4
		`, protocol, q.ContractID, q.AssetID, q.LedgerSeq); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_queued_reserve_snapshots (
				observed_at, protocol, contract, asset_id,
				active, unlock_time_raw, unlock_time, new_config, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4,
				$5, NULLIF($6,'')::numeric, $7, $8, $9, $10
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_queued_reserve_snapshots
					WHERE protocol = $2 AND contract = $3 AND asset_id = $4
					  AND ledger < $10 AND ledger >= $11
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.active          IS NOT DISTINCT FROM $5
				  AND prev.unlock_time_raw IS NOT DISTINCT FROM NULLIF($6,'')::numeric
				  AND prev.unlock_time     IS NOT DISTINCT FROM $7
				  AND prev.new_config      IS NOT DISTINCT FROM $8::jsonb
			)
			ON CONFLICT (protocol, contract, asset_id, ledger) DO UPDATE SET
				observed_at     = EXCLUDED.observed_at,
				active          = EXCLUDED.active,
				unlock_time_raw = EXCLUDED.unlock_time_raw,
				unlock_time     = EXCLUDED.unlock_time,
				new_config      = EXCLUDED.new_config,
				metadata        = EXCLUDED.metadata
		`, observedAt.UTC(), protocol, q.ContractID, q.AssetID,
			q.Active, unlockRaw, unlockTime, newConfig, mapJSONAny(meta), q.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// insertBackstopSnapshots is the pool-level twin of insertReserveSnapshots: it
// appends one row per pool's aggregate backstop total to the per-ledger
// blend_backstop_snapshots table keyed (protocol, contract, ledger) — contract
// being the POOL the backstop protects, not the backstop contract itself (which
// rides in its own column) — which backs the blend_backstop_snapshots_current
// view. It is the sole gold write for pool-level backstop totals, distinct from
// a user's own backstop deposit (position_type = 'backstop' on
// blend_position_snapshots).
//
// blend_backstop_snapshots is the third per-ledger gold table the orphan-sweep
// manages. observed_at is the ledger close time (out of the key) so the append
// stays deterministic = f(ledger_range, code_version) with no time.Now()
// dependency.
//
// The writer is change-only: a pool's backstop total gets a new row at this
// ledger only when it differs from the pool's latest snapshot at an EARLIER
// ledger — same convention as every other snapshot writer, keeping the
// DISTINCT ON current view fast and bounding growth.
func insertBackstopSnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, protocol string, backstops []bindings.Backstop, changeOnlyFloor int64) error {
	for _, b := range backstops {
		meta := map[string]any{}
		for k, v := range b.Metadata {
			meta[k] = v
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO blend_backstop_snapshots (
				observed_at, protocol, contract, backstop_contract, shares, lp_tokens,
				q4w_shares, q4w_pct, blnd_amount, usdc_amount, usd_value, metadata, ledger
			)
			SELECT
				$1, $2, $3, $4, NULLIF($5,'')::numeric, NULLIF($6,'')::numeric,
				NULLIF($7,'')::numeric, NULLIF($8,'')::numeric, NULLIF($9,'')::numeric,
				NULLIF($10,'')::numeric, NULLIF($11,'')::numeric, $12, $13
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM blend_backstop_snapshots
					WHERE protocol = $2 AND contract = $3 AND ledger < $13 AND ledger >= $14
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.backstop_contract IS NOT DISTINCT FROM $4
				  AND prev.shares      IS NOT DISTINCT FROM NULLIF($5,'')::numeric
				  AND prev.lp_tokens   IS NOT DISTINCT FROM NULLIF($6,'')::numeric
				  AND prev.q4w_shares  IS NOT DISTINCT FROM NULLIF($7,'')::numeric
				  AND prev.q4w_pct     IS NOT DISTINCT FROM NULLIF($8,'')::numeric
				  AND prev.blnd_amount IS NOT DISTINCT FROM NULLIF($9,'')::numeric
				  AND prev.usdc_amount IS NOT DISTINCT FROM NULLIF($10,'')::numeric
				  AND prev.usd_value   IS NOT DISTINCT FROM NULLIF($11,'')::numeric
			)
			ON CONFLICT (protocol, contract, ledger) DO UPDATE SET
				observed_at = EXCLUDED.observed_at,
				backstop_contract = EXCLUDED.backstop_contract,
				shares = EXCLUDED.shares,
				lp_tokens = EXCLUDED.lp_tokens,
				q4w_shares = EXCLUDED.q4w_shares,
				q4w_pct = EXCLUDED.q4w_pct,
				blnd_amount = EXCLUDED.blnd_amount,
				usdc_amount = EXCLUDED.usdc_amount,
				usd_value = EXCLUDED.usd_value,
				metadata = EXCLUDED.metadata
		`, observedAt.UTC(), protocol, b.ContractID, b.BackstopContract, b.SharesRaw, b.LPTokensRaw,
			b.Q4WSharesRaw, b.Q4WPct, b.BLNDAmountRaw, b.USDCAmountRaw, b.USDValue, mapJSONAny(meta), b.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

// insertPositionSummarySnapshots is the per-account twin of insertReserveSnapshots:
// from the same []PositionSummary upserted into current-state position_summaries, it
// appends one row per account to position_summary_snapshots keyed
// (address, protocol, ledger). observed_at is the ledger close time (out of the key)
// so the append stays deterministic = f(ledger_range, code_version) with no
// time.Now() dependency.
//
// The writer is change-only: an account gets a new row at this ledger only when its
// economic state differs from the account's latest snapshot at an EARLIER ledger.
// The comparison covers the economic columns and excludes observed_at and metadata
// (close time / audit, not state), so an account whose value has not moved does not
// accumulate a redundant row every ledger — which keeps the DISTINCT ON current view
// fast and bounds growth now that retention is relaxed. A same-ledger reprojection
// overwrites in place via ON CONFLICT; a row a later fold no longer produces for the
// account is removed by the scoped orphan-sweep.
func insertPositionSummarySnapshots(ctx context.Context, tx pgx.Tx, observedAt time.Time, summaries []bindings.PositionSummary, changeOnlyFloor int64) error {
	for _, s := range summaries {
		_, err := tx.Exec(ctx, `
			INSERT INTO position_summary_snapshots (
				observed_at, address, protocol, deposited_usd, borrowed_usd,
				effective_collateral_usd, effective_liability_usd, net_apy,
				net_apy_weight_usd, health_factor, borrow_limit_pct, borrow_cap_usd,
				liquidation_price, metadata, ledger
			)
			SELECT
				$1, $2, $3, COALESCE(NULLIF($4,''), '0')::numeric, COALESCE(NULLIF($5,''), '0')::numeric,
				COALESCE(NULLIF($6,''), '0')::numeric, COALESCE(NULLIF($7,''), '0')::numeric, COALESCE(NULLIF($8,''), '0')::numeric,
				COALESCE(NULLIF($9,''), '0')::numeric, NULLIF($10,'')::numeric, NULLIF($11,'')::numeric, NULLIF($12,'')::numeric,
				NULLIF($13,'')::numeric, $14, $15
			WHERE NOT EXISTS (
				SELECT 1 FROM (
					SELECT * FROM position_summary_snapshots
					WHERE address = $2 AND protocol = $3 AND ledger < $15 AND ledger >= $16
					ORDER BY ledger DESC
					LIMIT 1
				) prev
				WHERE prev.deposited_usd            = COALESCE(NULLIF($4,''), '0')::numeric
				  AND prev.borrowed_usd             = COALESCE(NULLIF($5,''), '0')::numeric
				  AND prev.effective_collateral_usd = COALESCE(NULLIF($6,''), '0')::numeric
				  AND prev.effective_liability_usd  = COALESCE(NULLIF($7,''), '0')::numeric
				  AND prev.net_apy                  = COALESCE(NULLIF($8,''), '0')::numeric
				  AND prev.net_apy_weight_usd       = COALESCE(NULLIF($9,''), '0')::numeric
				  AND prev.health_factor     IS NOT DISTINCT FROM NULLIF($10,'')::numeric
				  AND prev.borrow_limit_pct  IS NOT DISTINCT FROM NULLIF($11,'')::numeric
				  AND prev.borrow_cap_usd    IS NOT DISTINCT FROM NULLIF($12,'')::numeric
				  AND prev.liquidation_price IS NOT DISTINCT FROM NULLIF($13,'')::numeric
			)
			ON CONFLICT (address, protocol, ledger) DO UPDATE SET
				observed_at = EXCLUDED.observed_at,
				deposited_usd = EXCLUDED.deposited_usd,
				borrowed_usd = EXCLUDED.borrowed_usd,
				effective_collateral_usd = EXCLUDED.effective_collateral_usd,
				effective_liability_usd = EXCLUDED.effective_liability_usd,
				net_apy = EXCLUDED.net_apy,
				net_apy_weight_usd = EXCLUDED.net_apy_weight_usd,
				health_factor = EXCLUDED.health_factor,
				borrow_limit_pct = EXCLUDED.borrow_limit_pct,
				borrow_cap_usd = EXCLUDED.borrow_cap_usd,
				liquidation_price = EXCLUDED.liquidation_price,
				metadata = EXCLUDED.metadata
		`, observedAt.UTC(), s.Address, s.Protocol, s.DepositedUSD, s.BorrowedUSD,
			s.EffectiveCollateralUSD, s.EffectiveLiabilityUSD, s.NetAPY,
			s.NetAPYWeightUSD, s.HealthFactor, s.BorrowLimitPct, s.BorrowCapUSD,
			s.LiquidationPrice, mapJSONAny(summaryMetadataMap(s.Metadata, s.StructuredMetadata)), s.LedgerSeq, changeOnlyFloor)
		if err != nil {
			return err
		}
	}
	return nil
}

func insertQuarantine(ctx context.Context, tx pgx.Tx, quarantined []bindings.QuarantineEvent) error {
	for _, q := range quarantined {
		_, err := tx.Exec(ctx, `
			INSERT INTO adapter_quarantine_events (
				id, adapter_id, ledger_seq, tx_hash, event_index, contract_id, reason, raw_event, metadata, created_at
			) VALUES (
				$1, $2, $3, $4, $5, NULLIF($6,''), $7, $8, $9, now()
			)
			ON CONFLICT (id) DO UPDATE SET
				adapter_id = EXCLUDED.adapter_id,
				reason = EXCLUDED.reason,
				raw_event = EXCLUDED.raw_event,
				metadata = EXCLUDED.metadata
		`, q.ID, q.AdapterID, q.LedgerSeq, q.TxHash, q.EventIndex, q.ContractID, q.Reason, q.RawEvent, mapJSON(q.Metadata))
		if err != nil {
			return err
		}
	}
	return nil
}

func upsertAdapterHealth(ctx context.Context, tx pgx.Tx, adapterID, status string, contractsTracked int, version string, ledgerSeq int64, errText string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO adapter_health (
			adapter_id, status, contracts_tracked, last_sync_ledger, last_sync_at, version, error, error_count_1h, updated_at
		) VALUES (
			$1, $2::adapter_status, $3, $4, now(), $5, NULLIF($6,''), 0, now()
		)
		ON CONFLICT (adapter_id) DO UPDATE SET
			status = EXCLUDED.status,
			contracts_tracked = EXCLUDED.contracts_tracked,
			last_sync_ledger = EXCLUDED.last_sync_ledger,
			last_sync_at = EXCLUDED.last_sync_at,
			version = EXCLUDED.version,
			error = EXCLUDED.error,
			updated_at = EXCLUDED.updated_at
		-- Ledger-guarded like assets: health reflects the highest-ledger sync,
		-- not the last chunk to commit.
		WHERE EXCLUDED.last_sync_ledger >= COALESCE(adapter_health.last_sync_ledger, 0)
	`, adapterID, status, contractsTracked, ledgerSeq, version, errText)
	return err
}

func upsertCursor(ctx context.Context, tx pgx.Tx, cursorName, cursorKind string, ledgerSeq int64) error {
	_, err := tx.Exec(ctx, `
			INSERT INTO cursors (name, kind, ledger, event_index, paging_token, polled_at, updated_at)
			VALUES ($1, $2::cursor_kind, $3, 0, NULL, NULL, now())
			ON CONFLICT (name) DO UPDATE SET
				kind = EXCLUDED.kind,
				ledger = GREATEST(cursors.ledger, EXCLUDED.ledger),
				event_index = EXCLUDED.event_index,
				paging_token = EXCLUDED.paging_token,
				polled_at = EXCLUDED.polled_at,
				updated_at = EXCLUDED.updated_at
		`, cursorName, cursorKind, ledgerSeq)
	return err
}

func summaryMetadataMap(m map[string]string, structured map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		switch strings.ToLower(v) {
		case "true":
			out[k] = true
			continue
		case "false":
			out[k] = false
			continue
		}
		if k == "pool_breakdown" {
			var payload map[string]any
			if err := json.Unmarshal([]byte(v), &payload); err == nil {
				out[k] = payload
				continue
			}
		}
		out[k] = v
	}
	for k, v := range structured {
		out[k] = v
	}
	return out
}

func mapJSON(m map[string]string) []byte {
	if len(m) == 0 {
		return []byte(`{}`)
	}
	b, err := json.Marshal(m)
	if err != nil {
		return []byte(`{}`)
	}
	return b
}

func mapJSONAny(m map[string]any) []byte {
	if len(m) == 0 {
		return []byte(`{}`)
	}
	b, err := json.Marshal(m)
	if err != nil {
		return []byte(`{}`)
	}
	return b
}

func cloneMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func normalizePositionType(v string) string {
	switch strings.ToLower(v) {
	case "supply", "collateral", "liability", "backstop", "lp", "vault":
		return strings.ToLower(v)
	default:
		return "supply"
	}
}

// normalizeActivityType is the Go-side allow-list guarding the $3::activity_type
// cast in insertActivities. It must stay in lock-step with the activity_type
// Postgres enum (migrations 001 + 017): a name the enum knows but this list does
// not gets silently coerced to contract_status_change, then fails the
// lifecycle_synthetic_identity CHECK for any real wallet-actor row. The exact
// contract event names (migration 017, #75) are passed through unchanged so
// auction/emission events — liquidations surface as fill_auction (#65) — land
// under their own type instead of being dropped. The contract_status_change
// default stays as defense-in-depth for genuinely unrecognized input.
//
// PRUNE(#75): once exact contract event names flow through end-to-end and
// the enum is the single source of truth, the catch-all default should turn
// into a hard error instead of silently coercing.
func normalizeActivityType(v string) string {
	switch strings.ToLower(v) {
	case "deposit", "withdraw", "borrow", "repay", "liquidation", "claim_rewards", "flash_loan", "bad_debt", "swap", "add_liquidity", "remove_liquidity", "mint", "burn", "contract_status_change",
		"supply", "supply_collateral", "withdraw_collateral", "claim", "new_auction", "fill_auction", "delete_auction",
		"set_status", "set_reserve", "queue_set_reserve", "cancel_set_reserve", "update_pool", "set_admin",
		"gulp", "gulp_emissions", "reserve_emission_update", "defaulted_debt":
		return strings.ToLower(v)
	default:
		return "contract_status_change"
	}
}

func normalizeContractType(v string) string {
	switch strings.ToLower(v) {
	case "pool", "backstop", "factory", "oracle", "pair", "vault":
		return strings.ToLower(v)
	default:
		return "pool"
	}
}

func normalizeContractStatus(v string) string {
	switch strings.ToLower(v) {
	case "active", "frozen", "admin_frozen", "on_ice", "deprecated":
		return strings.ToLower(v)
	default:
		return "active"
	}
}

func normalizeIndexingMode(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "event_driven", "storage_poll":
		return strings.ToLower(strings.TrimSpace(v))
	default:
		return "event_driven"
	}
}

func normalizeProtocolStatus(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "supported", "beta", "experimental", "degraded":
		return strings.ToLower(strings.TrimSpace(v))
	default:
		return "supported"
	}
}

func normalizeSupportedPositionTypes(values []string) []string {
	if len(values) == 0 {
		return []string{"supply", "collateral", "liability", "backstop"}
	}
	out := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		normalized := normalizePositionType(value)
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	if len(out) == 0 {
		return []string{"supply", "collateral", "liability", "backstop"}
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// reserveAssetDecimals reads a reserve's token decimals from the value the
// adapter carried off-chain, and reports whether it is known.
//
// It never supplies a number of its own. Decimals decide the scale of every
// USD figure derived from a raw amount, so a fabricated default is not a
// harmless placeholder: it is a wrong answer that looks like a right one, and
// no downstream reader can tell the difference. An asset whose decimals the
// fold could not establish is left out of the registry instead — the same
// honest-null discipline the rest of this file applies to prices and factors.
func reserveAssetDecimals(raw string) (int16, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "0" {
		return 0, false
	}
	var parsed int
	for _, ch := range trimmed {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		parsed = (parsed * 10) + int(ch-'0')
		if parsed > 32767 {
			return 0, false
		}
	}
	if parsed <= 0 {
		return 0, false
	}
	return int16(parsed), true
}

func reserveOraclePrice(protocol string, meta map[string]any, raw string) string {
	if protocol != "blend" {
		return strings.TrimSpace(raw)
	}
	if isZeroLike(raw) {
		meta["oracle_price_usd"] = nil
		meta["oracle_price"] = nil
		meta["oracle_price_unavailable"] = true
		return ""
	}
	return strings.TrimSpace(raw)
}

func reserveFactor(protocol string, meta map[string]any, key, raw string) string {
	if protocol != "blend" {
		return strings.TrimSpace(raw)
	}
	if isZeroLike(raw) {
		meta[key] = nil
		meta[key+"_unavailable"] = true
		return ""
	}
	return strings.TrimSpace(raw)
}

func reserveOracleContract(protocol string, meta map[string]any, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if protocol == "blend" && trimmed == "" {
		meta["oracle_contract_unavailable"] = true
	}
	return trimmed
}

func sanitizeBlendPositionMetadata(protocol string, meta map[string]any) {
	if protocol != "blend" {
		return
	}
	for _, key := range []string{"oracle_price_usd", "oracle_price", "c_factor", "l_factor"} {
		raw, ok := meta[key].(string)
		if !ok || !isZeroLike(raw) {
			continue
		}
		meta[key] = nil
	}
}

func isZeroLike(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	allZero := true
	for _, ch := range trimmed {
		switch {
		case ch >= '1' && ch <= '9':
			allZero = false
			return false
		case ch == '0' || ch == '.' || ch == '+' || ch == '-':
		default:
			return false
		}
	}
	return allZero
}

func parseTags(csv string) []string {
	if strings.TrimSpace(csv) == "" {
		return []string{}
	}
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, part := range parts {
		tag := strings.ToLower(strings.TrimSpace(part))
		if tag == "" {
			continue
		}
		if _, ok := seen[tag]; ok {
			continue
		}
		seen[tag] = struct{}{}
		out = append(out, tag)
	}
	return out
}

// UpsertFoldFreshness refreshes only network coverage fields for an existing
// atomically committed freshness row. Before the first gold commit it is a
// no-op: coverage observation cannot manufacture an indexed ledger/time pair.
//
// Both last_indexed_ledger and last_indexed_at are exclusively owned by
// upsertFoldFreshnessIndexedAt.
func (s *Store) UpsertFoldFreshness(ctx context.Context, cursorName string, chainTipLedger, ledgerLag int64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE relay_fold_freshness
		SET chain_tip_ledger = NULLIF($2, 0),
		    ledger_lag = NULLIF($3, 0),
		    updated_at = now()
		WHERE cursor_name = $1
	`, cursorName, chainTipLedger, ledgerLag)
	return err
}

// upsertFoldFreshnessIndexedAt persists the committed ledger close timestamp
// (last_indexed_at) beside last_indexed_ledger INSIDE the gold batch's
// transaction, immediately before the cursor advance — so the ledger, its
// chain-derived close time, the gold rows, and any fold checkpoint commit or
// roll back as one (V1-09 D-05/D-13). It is the only writer of
// last_indexed_at, and the only timestamp a read-time liability projection
// may target: reproducible across identical database reads, never wall clock.
//
// Rejections (the batch fails and the deploy halts rather than committing a
// dishonest anchor): a missing close time at a committed cursor, and a close
// time OLDER than the previously committed one at a same-or-forward ledger
// (a cursor/time inversion). A strictly backward ledger — the corrective
// reprojection path rewriting an old range — is a no-op with GREATEST
// semantics, mirroring upsertCursor: the committed row already reflects the
// newer state.
func upsertFoldFreshnessIndexedAt(ctx context.Context, tx pgx.Tx, cursorName string, lastIndexedLedger int64, lastIndexedAt time.Time) error {
	if lastIndexedLedger <= 0 {
		return fmt.Errorf("fold freshness ledger must be > 0")
	}
	if lastIndexedAt.IsZero() {
		return fmt.Errorf("fold freshness rejected at cursor %s ledger %d: no committed ledger close time", cursorName, lastIndexedLedger)
	}
	var prevLedger int64
	var prevAt *time.Time
	err := tx.QueryRow(ctx, `
		SELECT last_indexed_ledger, last_indexed_at FROM relay_fold_freshness
		WHERE cursor_name = $1 FOR UPDATE
	`, cursorName).Scan(&prevLedger, &prevAt)
	if err == pgx.ErrNoRows {
		_, err = tx.Exec(ctx, `
			INSERT INTO relay_fold_freshness (cursor_name, last_indexed_ledger, last_indexed_at, updated_at)
			VALUES ($1, $2, $3, now())
		`, cursorName, lastIndexedLedger, lastIndexedAt.UTC())
		return err
	}
	if err != nil {
		return err
	}
	if lastIndexedLedger < prevLedger {
		return nil
	}
	if prevAt != nil && lastIndexedAt.UTC().Before(*prevAt) {
		return fmt.Errorf("fold freshness regression rejected at cursor %s ledger %d: close time %s precedes committed %s",
			cursorName, lastIndexedLedger, lastIndexedAt.UTC(), prevAt.UTC())
	}
	_, err = tx.Exec(ctx, `
		UPDATE relay_fold_freshness
		SET last_indexed_ledger = $2, last_indexed_at = $3, updated_at = now()
		WHERE cursor_name = $1
	`, cursorName, lastIndexedLedger, lastIndexedAt.UTC())
	return err
}

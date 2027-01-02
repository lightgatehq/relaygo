// Command backfill-entries is the one-shot history repair for
// blend_position_entries (Refs #81). The live fold enrolls every Positions
// entry holder from the ledger the fix deploys at; this tool repairs the past
// — the entry holders whose writes all predate the fix and who may never
// write again (the empty-map integrators the census found).
//
// Two modes, one status machine, the same monotonic upsert as the live path
// (orion.Store.UpsertPositionEntries), so running it before or after the live
// fold has started writing — or running it twice — composes idempotently.
//
// Census mode (primary): the artifact's verified write index is keyed by
// WALLET — a wallet's Positions write ledgers across every census contract,
// merged — so per-pool attribution cannot be read off the index alone: a
// wallet holding entries in two pools has only one global last-write ledger,
// and the other pool's history is invisible there. The tool therefore decodes
// the deduplicated union of ALL indexed ledgers (an order of magnitude fewer
// than a full range scan) through the relay's own change extraction — which
// folds the change stream, TTL entries AND the CAP-0062 evicted-key side
// channel — and accumulates per-(wallet, pool) spans, exactly like range
// mode. A network-evicted entry adjudicates 'archived', not stale-'live'.
//
//	go run ./cmd/backfill-entries -census census.artifact \
//	    -bronze-dsn postgres://... -gold-dsn postgres://...
//
// Range mode (fallback, reproducible from bronze alone): scan every ledger in
// the range, extract Positions-entry changes on the pinned pools, and run the
// same status machine over the full write history.
//
//	go run ./cmd/backfill-entries -range 56567000..63415287 -pins CD74...,CCVT... \
//	    -bronze-dsn postgres://... -gold-dsn postgres://...
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"

	"github.com/orion/lightgate-relay/internal/relay"
	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

const (
	protocol          = "blend"
	pubnetPassphrase  = "Public Global Stellar Network ; September 2015"
	upsertChunkSize   = 500
	rangeFetchLedgers = 100
)

type censusArtifact struct {
	CensusSchemaVersion int      `json:"census_schema_version"`
	Contracts           []string `json:"contracts"`
	Range               struct {
		Start int64 `json:"start"`
		End   int64 `json:"end"`
	} `json:"range"`
	Universe   []string           `json:"universe"`
	WriteIndex map[string][]int64 `json:"write_index"`
}

func main() {
	censusPath := flag.String("census", "", "census artifact path (schema v1); census mode")
	rangeSpec := flag.String("range", "", "ledger range A..B; range mode (census-free)")
	bronzeDSN := flag.String("bronze-dsn", os.Getenv("LIGHTGATE_BRONZE_DSN"), "bronze Postgres DSN (defaults to $LIGHTGATE_BRONZE_DSN)")
	goldDSN := flag.String("gold-dsn", os.Getenv("LIGHTGATE_GOLD_DSN"), "gold Postgres DSN (defaults to $LIGHTGATE_GOLD_DSN)")
	pins := flag.String("pins", "", "comma-separated pool contract ids (range mode; census mode defaults to the artifact's contracts)")
	passphrase := flag.String("network-passphrase", pubnetPassphrase, "network passphrase for change extraction")
	flag.Parse()

	if (*censusPath == "") == (*rangeSpec == "") {
		fatal("exactly one of -census or -range is required")
	}
	if *bronzeDSN == "" {
		fatal("no bronze DSN: set -bronze-dsn or LIGHTGATE_BRONZE_DSN")
	}
	if *goldDSN == "" {
		fatal("no gold DSN: set -gold-dsn or LIGHTGATE_GOLD_DSN")
	}

	ctx := context.Background()
	bronze, err := db.OpenPool(ctx, *bronzeDSN, db.AppBackfillEntries)
	if err != nil {
		fatal("connect bronze: " + err.Error())
	}
	defer bronze.Close()
	gold, err := db.OpenPool(ctx, *goldDSN, db.AppBackfillEntries)
	if err != nil {
		fatal("connect gold: " + err.Error())
	}
	defer gold.Close()
	store := orion.New(gold)

	var entries []orion.PositionEntryWrite
	if *censusPath != "" {
		entries, err = censusEntries(ctx, bronze, *censusPath, splitPins(*pins), *passphrase)
	} else {
		entries, err = rangeEntries(ctx, bronze, *rangeSpec, splitPins(*pins), *passphrase)
	}
	if err != nil {
		fatal(err.Error())
	}

	for start := 0; start < len(entries); start += upsertChunkSize {
		end := min(start+upsertChunkSize, len(entries))
		if err := store.UpsertPositionEntries(ctx, entries[start:end]); err != nil {
			fatal(fmt.Sprintf("upsert entries [%d:%d]: %v", start, end, err))
		}
	}
	fmt.Printf("backfill-entries: upserted %d entry writes\n", len(entries))
}

func splitPins(raw string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, pin := range strings.Split(raw, ",") {
		if pin = strings.TrimSpace(pin); pin != "" {
			out[pin] = struct{}{}
		}
	}
	return out
}

// entrySpan is one (address, pool)'s accumulated write history: first and last
// observed write ledgers plus the status adjudicated at the last one. Both
// modes fold into this and emit through emitEntries, so census and range
// output the same shape from the same status machine.
type entrySpan struct {
	first, last int64
	status      string
}

// foldPositionsChanges folds one ledger's extracted contract-data changes into
// the per-(address, pool) spans. Changes arrive in stream order, so the last
// Positions change for a pair within the ledger wins — matching the fold's
// disposition. Ledgers must be folded in ascending order.
//
// Every pinned-pool Positions change at a decoded ledger enrolls, including
// addresses beyond a census artifact's own index (a bulk CAP-0062 eviction
// ledger names many holders at once): each is a real on-ledger entry write,
// and the monotonic upsert composes with the rows the address's own indexed
// ledgers produce.
func foldPositionsChanges(spans map[[2]string]*entrySpan, ledgerSeq int64, changes []bindings.ContractDataChange, pins map[string]struct{}) {
	for _, change := range changes {
		if _, pinned := pins[change.ContractID]; !pinned {
			continue
		}
		address, ok := relay.PositionsKeyAddress(change.KeyXDR)
		if !ok {
			continue
		}
		key := [2]string{address, change.ContractID}
		span, ok := spans[key]
		if !ok {
			span = &entrySpan{first: ledgerSeq}
			spans[key] = span
		}
		span.last = ledgerSeq
		span.status = relay.PositionEntryStatusFromChange(change, ledgerSeq)
	}
}

// emitEntries turns the folded spans into upsert rows, sorted by
// (address, contract) for deterministic output. A span with more than one
// write ledger gets a 'live' seed at its first — the write that created or
// updated the entry, so it was live then — and the final adjudication at its
// last; the status_ledger guard lets the final row win regardless of upsert
// order.
func emitEntries(spans map[[2]string]*entrySpan) []orion.PositionEntryWrite {
	keys := make([][2]string, 0, len(spans))
	for key := range spans {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][0] != keys[j][0] {
			return keys[i][0] < keys[j][0]
		}
		return keys[i][1] < keys[j][1]
	})
	var entries []orion.PositionEntryWrite
	for _, key := range keys {
		span := spans[key]
		if span.first < span.last {
			entries = append(entries, orion.PositionEntryWrite{
				Address: key[0], Protocol: protocol, Contract: key[1],
				LedgerSeq: span.first, Status: "live",
			})
		}
		entries = append(entries, orion.PositionEntryWrite{
			Address: key[0], Protocol: protocol, Contract: key[1],
			LedgerSeq: span.last, Status: span.status,
		})
	}
	return entries
}

func censusEntries(ctx context.Context, bronze *pgxpool.Pool, path string, pins map[string]struct{}, passphrase string) ([]orion.PositionEntryWrite, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read census artifact: %w", err)
	}
	var census censusArtifact
	if err := json.Unmarshal(raw, &census); err != nil {
		return nil, fmt.Errorf("parse census artifact: %w", err)
	}
	if census.CensusSchemaVersion != 1 {
		return nil, fmt.Errorf("unsupported census schema version %d (want 1)", census.CensusSchemaVersion)
	}
	if len(pins) == 0 {
		for _, id := range census.Contracts {
			pins[id] = struct{}{}
		}
	}
	if len(pins) == 0 {
		return nil, fmt.Errorf("census artifact names no contracts and -pins is empty")
	}

	// The write index is wallet-keyed with pools merged, so decode the
	// deduplicated union of every indexed ledger — per-pool spans can only
	// come from the changes themselves.
	ledgerSet := map[int64]struct{}{}
	for _, writes := range census.WriteIndex {
		for _, seq := range writes {
			ledgerSet[seq] = struct{}{}
		}
	}
	ledgers := make([]int64, 0, len(ledgerSet))
	for seq := range ledgerSet {
		ledgers = append(ledgers, seq)
	}
	sort.Slice(ledgers, func(i, j int) bool { return ledgers[i] < ledgers[j] })
	fmt.Printf("backfill-entries: %d wallets, %d distinct indexed ledgers to decode\n", len(census.WriteIndex), len(ledgers))

	spans := map[[2]string]*entrySpan{}
	decoded := 0
	for start := 0; start < len(ledgers); start += rangeFetchLedgers {
		chunk := ledgers[start:min(start+rangeFetchLedgers, len(ledgers))]
		rows, err := bronze.Query(ctx, `
			SELECT ledger_seq, raw_meta FROM raw_ledgers
			WHERE ledger_seq = ANY($1) ORDER BY ledger_seq`, chunk)
		if err != nil {
			return nil, fmt.Errorf("read bronze ledgers [%d..%d]: %w", chunk[0], chunk[len(chunk)-1], err)
		}
		got := map[int64]struct{}{}
		for rows.Next() {
			var seq int64
			var rawMeta []byte
			if err := rows.Scan(&seq, &rawMeta); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan bronze row: %w", err)
			}
			changes, _, err := relaystate.ExtractContractDataChanges(passphrase, rawMeta)
			if err != nil {
				rows.Close()
				return nil, fmt.Errorf("extract ledger %d: %w", seq, err)
			}
			foldPositionsChanges(spans, seq, changes, pins)
			got[seq] = struct{}{}
			decoded++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate bronze ledgers [%d..%d]: %w", chunk[0], chunk[len(chunk)-1], err)
		}
		for _, seq := range chunk {
			if _, ok := got[seq]; !ok {
				return nil, fmt.Errorf("bronze is missing indexed ledger %d", seq)
			}
		}
		if decoded/10000 > (decoded-len(got))/10000 {
			fmt.Printf("backfill-entries: decoded %d/%d indexed ledgers, %d entry pairs\n", decoded, len(ledgers), len(spans))
		}
	}

	// Every indexed wallet should have surfaced on at least one pinned pool;
	// one that did not means the artifact and the decode disagree.
	seen := map[string]struct{}{}
	for key := range spans {
		seen[key[0]] = struct{}{}
	}
	for wallet, writes := range census.WriteIndex {
		if len(writes) == 0 {
			continue
		}
		if _, ok := seen[wallet]; !ok {
			fmt.Fprintf(os.Stderr, "backfill-entries: wallet %s: no Positions change on pinned pools across its %d indexed ledgers\n", wallet, len(writes))
		}
	}
	return emitEntries(spans), nil
}

func rangeEntries(ctx context.Context, bronze *pgxpool.Pool, spec string, pins map[string]struct{}, passphrase string) ([]orion.PositionEntryWrite, error) {
	if len(pins) == 0 {
		return nil, fmt.Errorf("range mode requires -pins")
	}
	startStr, endStr, ok := strings.Cut(spec, "..")
	if !ok {
		return nil, fmt.Errorf("invalid -range %q (want A..B)", spec)
	}
	start, err := strconv.ParseInt(strings.TrimSpace(startStr), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid -range start: %w", err)
	}
	end, err := strconv.ParseInt(strings.TrimSpace(endStr), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid -range end: %w", err)
	}
	if end < start {
		return nil, fmt.Errorf("invalid -range %q: end before start", spec)
	}

	spans := map[[2]string]*entrySpan{}
	scanned := 0
	for current := start; current <= end; {
		rows, err := bronze.Query(ctx, `
			SELECT ledger_seq, raw_meta FROM raw_ledgers
			WHERE ledger_seq >= $1 AND ledger_seq <= $2
			ORDER BY ledger_seq LIMIT $3`, current, end, rangeFetchLedgers)
		if err != nil {
			return nil, fmt.Errorf("read bronze range from %d: %w", current, err)
		}
		type ledgerMeta struct {
			seq int64
			raw []byte
		}
		var batch []ledgerMeta
		for rows.Next() {
			var lm ledgerMeta
			if err := rows.Scan(&lm.seq, &lm.raw); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan bronze row: %w", err)
			}
			batch = append(batch, lm)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate bronze range from %d: %w", current, err)
		}
		if len(batch) == 0 {
			break
		}
		for _, lm := range batch {
			changes, _, err := relaystate.ExtractContractDataChanges(passphrase, lm.raw)
			if err != nil {
				return nil, fmt.Errorf("extract ledger %d: %w", lm.seq, err)
			}
			foldPositionsChanges(spans, lm.seq, changes, pins)
			scanned++
		}
		current = batch[len(batch)-1].seq + 1
		if scanned%10000 < len(batch) {
			fmt.Printf("backfill-entries: scanned %d ledgers, at %d, %d entry pairs\n", scanned, current-1, len(spans))
		}
	}
	return emitEntries(spans), nil
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "backfill-entries: "+msg)
	os.Exit(1)
}

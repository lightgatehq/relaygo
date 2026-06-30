package i4

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// goldEntity is one comparable gold table: a coarse per-entity grouping (counts +
// summed aggregates + content hash are computed per group), a deterministic row
// ordering, the numeric value columns to sum, and whether the table is per-ledger
// (so it is scoped to the replay range).
//
// This is the reimplementation of plane's captureCounts/equalCounts
// (runtime/main.go:267,299), NOT an import — plane is being deleted, and its
// primitive only did COUNT(*) over a single relay. D-08 requires strictly more:
// equal counts can pass while rows differ, so each entity also carries a summed
// aggregate (int64/decimal) and a content hash.
type goldEntity struct {
	table        string
	groupCols    []string
	orderCols    []string
	valueCols    []string
	ledgerScoped bool
}

// defaultGoldEntities is the configurable set of gold entities I4 diffs:
// current-state positions/reserves and the per-ledger position_snapshots /
// reserve_snapshots (the two tables the D-05 sweep manages). reserve_snapshots
// carries b_rate/d_rate — exactly the rate accumulators D-10 pins.
func defaultGoldEntities() []goldEntity {
	return []goldEntity{
		{
			table:     "positions",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"address", "asset_id", "position_type"},
			valueCols: []string{"share_amount", "asset_amount"},
		},
		{
			table:        "position_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"address", "asset_id", "position_type", "ledger"},
			valueCols:    []string{"share_amount", "asset_amount"},
			ledgerScoped: true,
		},
		{
			table:     "reserves",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"asset_id"},
			valueCols: []string{"total_supplied", "total_borrowed"},
		},
		{
			table:        "reserve_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"asset_id", "ledger"},
			valueCols:    []string{"total_supplied", "total_borrowed", "b_rate", "d_rate"},
			ledgerScoped: true,
		},
	}
}

// goldSnapshot is the three-leg fingerprint of one DB's gold over the range:
// per-entity row counts, per-entity summed aggregates (decimal text — never
// float), and a per-entity content hash. digest is the byte-identical roll-up.
type goldSnapshot struct {
	counts map[string]int64
	sums   map[string]string
	hashes map[string]string
	digest string
}

// captureGold reads the three legs for every default entity from one pool.
func captureGold(ctx context.Context, pool *pgxpool.Pool, start, end int64) (*goldSnapshot, error) {
	snap := &goldSnapshot{
		counts: map[string]int64{},
		sums:   map[string]string{},
		hashes: map[string]string{},
	}
	for _, e := range defaultGoldEntities() {
		if err := captureEntity(ctx, pool, e, start, end, snap); err != nil {
			return nil, fmt.Errorf("capture %s: %w", e.table, err)
		}
	}
	snap.digest = snap.computeDigest()
	return snap, nil
}

func captureEntity(ctx context.Context, pool *pgxpool.Pool, e goldEntity, start, end int64, snap *goldSnapshot) error {
	where := ""
	args := []any{}
	if e.ledgerScoped {
		where = " WHERE ledger BETWEEN $1 AND $2"
		args = []any{start, end}
	}

	// Leg (a)+(b): per-entity COUNT(*) and SUM() grouped by the entity key. Sums
	// stay in Postgres numeric and are read as ::text — D-03: FP addition is
	// non-associative, so the aggregate never touches float; it is exact decimal.
	groupSelect := strings.Join(e.groupCols, ", ")
	sumSelect := make([]string, 0, len(e.valueCols))
	for _, c := range e.valueCols {
		sumSelect = append(sumSelect, fmt.Sprintf("COALESCE(SUM(%s), 0)::text", c))
	}
	countQuery := fmt.Sprintf(
		"SELECT %s, COUNT(*), %s FROM %s%s GROUP BY %s ORDER BY %s",
		groupSelect, strings.Join(sumSelect, ", "), e.table, where, groupSelect, groupSelect,
	)
	rows, err := pool.Query(ctx, countQuery, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		dest := make([]any, 0, len(e.groupCols)+1+len(e.valueCols))
		groupVals := make([]string, len(e.groupCols))
		for i := range groupVals {
			dest = append(dest, &groupVals[i])
		}
		var count int64
		dest = append(dest, &count)
		sumVals := make([]string, len(e.valueCols))
		for i := range sumVals {
			dest = append(dest, &sumVals[i])
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return err
		}
		id := entityID(e.table, groupVals)
		snap.counts[id] = count
		snap.sums[id] = strings.Join(sumVals, "\x1f")
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	// Leg (c): per-entity content hash. Select the full canonical row (group +
	// order + value columns, every value ::text) ordered deterministically, bucket
	// rows by entity, and hash each bucket. D-03: Go map iteration is randomized
	// and the byte-identical/hash legs flap unless rows are ordered before
	// serialization — so the ORDER BY here is load-bearing, not cosmetic.
	rowCols := append(append(append([]string{}, e.groupCols...), e.orderCols...), e.valueCols...)
	textCols := make([]string, len(rowCols))
	for i, c := range rowCols {
		textCols[i] = c + "::text"
	}
	orderBy := strings.Join(append(append([]string{}, e.groupCols...), e.orderCols...), ", ")
	hashQuery := fmt.Sprintf(
		"SELECT %s FROM %s%s ORDER BY %s",
		strings.Join(textCols, ", "), e.table, where, orderBy,
	)
	hrows, err := pool.Query(ctx, hashQuery, args...)
	if err != nil {
		return err
	}
	buffers := map[string]*strings.Builder{}
	for hrows.Next() {
		vals := make([]string, len(rowCols))
		dest := make([]any, len(rowCols))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := hrows.Scan(dest...); err != nil {
			hrows.Close()
			return err
		}
		id := entityID(e.table, vals[:len(e.groupCols)])
		buf, ok := buffers[id]
		if !ok {
			buf = &strings.Builder{}
			buffers[id] = buf
		}
		buf.WriteString(strings.Join(vals, "\x1f"))
		buf.WriteByte('\n')
	}
	if err := hrows.Err(); err != nil {
		hrows.Close()
		return err
	}
	hrows.Close()
	for id, buf := range buffers {
		snap.hashes[id] = sha256Hex(buf.String())
	}
	return nil
}

func entityID(table string, groupVals []string) string {
	return table + "\x1f" + strings.Join(groupVals, "\x1f")
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// computeDigest folds the three legs into one byte-identical roll-up over the
// SORTED entity set (D-03: map order is randomized — sort the keys before hashing
// or the digest is non-deterministic).
func (s *goldSnapshot) computeDigest() string {
	ids := s.entityIDs()
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "%s|%d|%s|%s\n", id, s.counts[id], s.sums[id], s.hashes[id])
	}
	return sha256Hex(b.String())
}

func (s *goldSnapshot) entityIDs() []string {
	seen := map[string]struct{}{}
	for id := range s.counts {
		seen[id] = struct{}{}
	}
	for id := range s.hashes {
		seen[id] = struct{}{}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// equalCounts is the reimplemented plane primitive (the count-only skeleton I4
// extends): map[string]int64 equality. Kept as its own leg so a pure count drift
// is named distinctly from a content/aggregate drift.
func equalCounts(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// assertByteIdentical is the D-08 reference-twice leg: run R twice into the same
// gold DB and assert the gold is byte-identical (counts AND summed aggregates AND
// content hash AND the rolled-up digest all match). A divergence here is an
// idempotency / ledger-seq-guard / orphan-sweep / determinism bug.
func assertByteIdentical(a, b *goldSnapshot) error {
	if !equalCounts(a.counts, b.counts) {
		return fmt.Errorf("row counts diverged between runs: %s", firstCountDiff(a.counts, b.counts))
	}
	ids := a.entityIDs()
	for _, id := range ids {
		if a.sums[id] != b.sums[id] {
			return fmt.Errorf("summed aggregate diverged for %s: %q vs %q", id, a.sums[id], b.sums[id])
		}
		if a.hashes[id] != b.hashes[id] {
			return fmt.Errorf("content hash diverged for %s: %s vs %s", id, a.hashes[id], b.hashes[id])
		}
	}
	if a.digest != b.digest {
		return fmt.Errorf("digest diverged: %s vs %s", a.digest, b.digest)
	}
	return nil
}

// assertUnionEqualsReference is the D-08 N-way leg: union(test DBs) == reference.
// Each replica replays the same range independently; the SET union of their
// per-entity signatures (count|sum|hash) must collapse to exactly the reference's
// signature for every entity. If any replica diverges (or drops/adds an entity),
// the union carries a conflicting signature and this fails — so it is genuine
// cross-replica determinism, not a single-DB self-check.
func assertUnionEqualsReference(testDBs []*goldSnapshot, ref *goldSnapshot) error {
	if len(testDBs) == 0 {
		return fmt.Errorf("no replica snapshots to union")
	}
	// D-03: iterate the entity set in sorted order so the first reported
	// divergence is stable across runs (map order is randomized).
	ids := unionEntityIDs(append([]*goldSnapshot{ref}, testDBs...))
	for _, id := range ids {
		want := signature(ref, id)
		distinct := map[string]struct{}{}
		for _, db := range testDBs {
			distinct[signature(db, id)] = struct{}{}
		}
		if len(distinct) != 1 {
			return fmt.Errorf("replicas disagree on entity %s: %d distinct signatures", id, len(distinct))
		}
		if _, ok := distinct[want]; !ok {
			var got string
			for sig := range distinct {
				got = sig
			}
			return fmt.Errorf("union != reference for entity %s: reference %q, replicas %q", id, want, got)
		}
	}
	return nil
}

func signature(s *goldSnapshot, id string) string {
	return fmt.Sprintf("%d|%s|%s", s.counts[id], s.sums[id], s.hashes[id])
}

func unionEntityIDs(snaps []*goldSnapshot) []string {
	seen := map[string]struct{}{}
	for _, s := range snaps {
		for _, id := range s.entityIDs() {
			seen[id] = struct{}{}
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func firstCountDiff(a, b map[string]int64) string {
	ids := map[string]struct{}{}
	for k := range a {
		ids[k] = struct{}{}
	}
	for k := range b {
		ids[k] = struct{}{}
	}
	keys := make([]string, 0, len(ids))
	for k := range ids {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if a[k] != b[k] {
			return fmt.Sprintf("%s: %d vs %d", k, a[k], b[k])
		}
	}
	return "none"
}

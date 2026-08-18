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
// A plain COUNT(*) over a single relay is not enough: equal row counts can still
// hide differing rows. So each entity also carries a summed aggregate
// (int64/decimal) and a content hash, and the comparison runs across replicas.
type goldEntity struct {
	table        string
	groupCols    []string
	orderCols    []string
	valueCols    []string
	ledgerScoped bool
}

// defaultGoldEntities is the set of gold entities the harness diffs. Current state
// is no longer a plain table — it is served by the DISTINCT-ON views over the
// snapshot history (the plain current-state tables were dropped once the views
// took over), so the comparator reads the three current views plus the three
// per-ledger snapshot tables the orphan-sweep manages (scoped to the replay
// range). blend_reserve_snapshots carries b_rate/d_rate — the per-reserve rate
// accumulators — and the per-account summary snapshot carries the valuation/health
// roll-up, so a value drift anywhere in the gold surface is caught.
func defaultGoldEntities() []goldEntity {
	return append([]goldEntity{
		// Current state = the latest-ledger-per-identity views over the snapshots.
		{
			table:     "blend_position_snapshots_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"address", "asset_id", "position_type"},
			valueCols: []string{"share_amount", "asset_amount"},
		},
		{
			table:     "blend_reserve_snapshots_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"asset_id"},
			valueCols: []string{"total_supplied", "total_borrowed"},
		},
		{
			table:     "position_summary_snapshots_current",
			groupCols: []string{"protocol"},
			orderCols: []string{"address"},
			valueCols: []string{"deposited_usd", "borrowed_usd", "health_factor", "borrow_limit_pct"},
		},
		{
			table:     "blend_backstop_snapshots_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"contract"},
			valueCols: []string{"shares", "lp_tokens", "q4w_shares"},
		},
		// Per-ledger snapshot history, scoped to the replay range.
		{
			table:        "blend_position_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"address", "asset_id", "position_type", "ledger"},
			valueCols:    []string{"share_amount", "asset_amount"},
			ledgerScoped: true,
		},
		{
			table:        "blend_reserve_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"asset_id", "ledger"},
			valueCols:    []string{"total_supplied", "total_borrowed", "b_rate", "d_rate"},
			ledgerScoped: true,
		},
		{
			table:        "position_summary_snapshots",
			groupCols:    []string{"protocol"},
			orderCols:    []string{"address", "ledger"},
			valueCols:    []string{"deposited_usd", "borrowed_usd", "health_factor", "borrow_limit_pct"},
			ledgerScoped: true,
		},
		{
			table:        "blend_backstop_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"ledger"},
			valueCols:    []string{"shares", "lp_tokens", "q4w_shares"},
			ledgerScoped: true,
		},
		// Adapter config snapshots. The content hash covers the opaque payload +
		// removed flag; the reconstructed generated column (decimals / status /
		// reserve_index) is a pure function of payload, so it too must be identical.
		// observed_at (now()) is deliberately excluded — a re-fold reuses the same
		// (entity_key, ledger) row, so the compared columns stay byte-identical.
		{
			table:        "blend_oracle_config",
			groupCols:    []string{"entity_key"},
			orderCols:    []string{"ledger", "removed", "payload"},
			valueCols:    []string{"ledger", "decimals", "asset_count"},
			ledgerScoped: true,
		},
		{
			table:        "blend_oracle_price",
			groupCols:    []string{"entity_key"},
			orderCols:    []string{"ledger", "removed", "payload"},
			valueCols:    []string{"ledger", "price_raw"},
			ledgerScoped: true,
		},
		{
			table:        "blend_pool_config",
			groupCols:    []string{"entity_key"},
			orderCols:    []string{"ledger", "removed", "payload"},
			valueCols:    []string{"ledger", "backstop_take_rate"},
			ledgerScoped: true,
		},
		{
			table:        "blend_reserve_config",
			groupCols:    []string{"entity_key"},
			orderCols:    []string{"ledger", "removed", "payload"},
			valueCols:    []string{"ledger", "reserve_index", "c_factor", "l_factor"},
			ledgerScoped: true,
		},
		// Temporary-state lifecycle history (relay#97/#98), scoped to the
		// replay range. block / unlock_time_raw are the summable deterministic
		// value columns; the content hash covers the canonical JSON payloads
		// and the active flag, so a lifecycle drift anywhere is caught.
		{
			table:        "blend_auction_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"user_address", "auction_type", "ledger"},
			valueCols:    []string{"block"},
			ledgerScoped: true,
		},
		{
			table:        "blend_queued_reserve_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"asset_id", "ledger"},
			valueCols:    []string{"unlock_time_raw"},
			ledgerScoped: true,
		},
	}, append(append(aquariusGoldEntities(), soroswapGoldEntities()...), fxdaoGoldEntities()...)...)
}

// aquariusGoldEntities is the aquarius wing of the gold surface — the four
// frozen tables plus the positions-current view. These carry the cross-engine
// gate against the reference engine's fold of the same window, so the
// compared columns are exactly the columns BOTH engines derive from chain
// state: identity, amounts, shares, tick frame, reserves (via the tokens
// JSON) and the pool's reward checkpoints. Engine-tagged columns are
// deliberately absent — `metadata` carries each engine's source stamp, and
// `usd_value` exists only in engines that load the pricing bindings — so
// their exclusion is a scope statement, not a tolerance.
func aquariusGoldEntities() []goldEntity {
	return []goldEntity{
		{
			table:     "aquarius_positions_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"address", "component_kind", "asset_id", "tick_lower", "tick_upper"},
			valueCols: []string{"amount", "share_amount"},
		},
		{
			table:        "aquarius_pool_snapshots",
			groupCols:    []string{"protocol", "contract", "pool_type"},
			orderCols:    []string{"ledger", "tokens", "reward_token"},
			valueCols:    []string{"total_shares", "fee_fraction", "protocol_fee_fraction", "amplification", "tick_spacing", "sqrt_price_x96", "current_tick", "active_liquidity", "fee_growth_global_0_x128", "fee_growth_global_1_x128", "reward_tps", "reward_expired_at", "reward_accumulated", "reward_last_time", "working_supply"},
			ledgerScoped: true,
		},
		{
			table:        "aquarius_position_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"address", "component_kind", "asset_id", "tick_lower", "tick_upper", "ledger"},
			valueCols:    []string{"amount", "share_amount"},
			ledgerScoped: true,
		},
		{
			table:        "aquarius_reward_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"address", "reward_token", "reward_kind", "ledger"},
			valueCols:    []string{"amount"},
			ledgerScoped: true,
		},
		{
			table:        "aquarius_activities",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"activity_type", "tx_hash", "event_index", "address", "asset_id", "ledger"},
			valueCols:    []string{"amount", "ledger"},
			ledgerScoped: true,
		},
	}
}

// soroswapGoldEntities is the soroswap wing of the gold surface — the three
// frozen tables plus the positions-current view. Same scope statement as the
// aquarius wing: compared columns are exactly the columns BOTH engines derive
// from chain state; `metadata` (engine source stamps) and `usd_value`/`apr`
// (pricing-binding-dependent) are deliberately absent. Soroswap pairs are
// constant-product only, so there is no tick frame and no reward table.
func soroswapGoldEntities() []goldEntity {
	return []goldEntity{
		{
			table:     "soroswap_positions_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"address", "component_kind", "asset_id"},
			valueCols: []string{"amount", "share_amount"},
		},
		{
			table:        "soroswap_pair_snapshots",
			groupCols:    []string{"protocol", "contract", "pool_type"},
			orderCols:    []string{"ledger", "tokens", "router_contract", "wasm_hash"},
			valueCols:    []string{"total_shares", "fee_fraction", "protocol_fee_fraction"},
			ledgerScoped: true,
		},
		{
			table:        "soroswap_position_snapshots",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"address", "component_kind", "asset_id", "ledger"},
			valueCols:    []string{"amount", "share_amount"},
			ledgerScoped: true,
		},
		{
			table:        "soroswap_activities",
			groupCols:    []string{"protocol", "contract"},
			orderCols:    []string{"activity_type", "tx_hash", "event_index", "address", "asset_id", "ledger"},
			valueCols:    []string{"amount", "share_amount", "ledger"},
			ledgerScoped: true,
		},
	}
}

// fxdaoGoldEntities is the fxdao wing — the one frozen snapshot table plus
// the vaults-current view. There is deliberately NO activities entity: the
// protocol registers activity-feed-less and no fxdao activity table exists.
// status (active|closed) rides the ordered/hashed columns so a missed closure
// diverges the content hash even when the amount columns are NULL on both
// sides; ratio and the USD columns are honest-null in both engines and are
// summed anyway — a fabricated valuation on either side breaks the sum.
func fxdaoGoldEntities() []goldEntity {
	return []goldEntity{
		{
			table:     "fxdao_vaults_current",
			groupCols: []string{"protocol", "contract"},
			orderCols: []string{"address", "denomination", "status"},
			valueCols: []string{"vault_index", "collateral", "debt", "ratio"},
		},
		{
			table:        "fxdao_vault_snapshots",
			groupCols:    []string{"protocol", "contract", "denomination"},
			orderCols:    []string{"address", "status", "ledger"},
			valueCols:    []string{"vault_index", "collateral", "debt", "ratio"},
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
	// stay in Postgres numeric and are read as ::text — floating-point addition is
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
	// rows by entity, and hash each bucket. Go map iteration is randomized, so the
	// byte-identical/hash legs would flap unless rows are ordered before
	// serialization — the ORDER BY here is load-bearing, not cosmetic.
	rowCols := append(append(append([]string{}, e.groupCols...), e.orderCols...), e.valueCols...)
	textCols := make([]string, len(rowCols))
	for i, c := range rowCols {
		// COALESCE to '' so a nullable column (e.g. an account with no health_factor)
		// renders as a stable empty token instead of scanning a SQL NULL into a Go
		// string. The empty token is deterministic, so the content hash stays exact.
		textCols[i] = fmt.Sprintf("COALESCE((%s)::text, '')", c)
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
// SORTED entity set: map order is randomized, so the keys must be sorted before
// hashing or the digest is non-deterministic.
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

// assertByteIdentical is the reference-twice leg: run the same range twice into
// the same gold DB and assert the gold is byte-identical (counts AND summed
// aggregates AND content hash AND the rolled-up digest all match). A divergence
// here is an idempotency / already-stored-guard / orphan-sweep / determinism bug.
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

// assertUnionEqualsReference is the N-way leg: union(test DBs) == reference.
// Each replica replays the same range independently; the SET union of their
// per-entity signatures (count|sum|hash) must collapse to exactly the reference's
// signature for every entity. If any replica diverges (or drops/adds an entity),
// the union carries a conflicting signature and this fails — so it is genuine
// cross-replica determinism, not a single-DB self-check.
func assertUnionEqualsReference(testDBs []*goldSnapshot, ref *goldSnapshot) error {
	if len(testDBs) == 0 {
		return fmt.Errorf("no replica snapshots to union")
	}
	// Iterate the entity set in sorted order so the first reported divergence is
	// stable across runs (map order is randomized).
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

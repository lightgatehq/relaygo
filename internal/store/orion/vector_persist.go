package orion

// Vectorized gold persistence: the write half of the fold's remaining wall.
//
// The row-at-a-time writers issue one INSERT round-trip per entity per ledger —
// measured at ~135 l/s gold wall against ~432 l/s bronze on the originating
// benchmark, and each snapshot INSERT also pays a per-row "latest earlier row"
// index lookback for its change-only filter. This path replaces the per-row
// loops for the seven high-volume tables with, per batch transaction:
//
//	COPY all staged rows into per-table TEMP tables (one network round-trip
//	per table), then ONE set-based INSERT ... SELECT per table.
//
// The change-only semantics are preserved exactly, including in-batch chains:
// the row-wise writers compare each row against the latest EARLIER row in the
// table — and because they insert sequentially inside the same transaction, a
// batch's earlier rows are part of that baseline. Set-based, that baseline
// splits in two:
//
//	rn = 1 (a key's first staged row)  -> LATERAL lookup of the key's latest
//	                                      row already in the table;
//	rn > 1 (subsequent staged rows)    -> LAG() over the staged window.
//
// Comparing to LAG is equivalent to comparing to "last row actually inserted":
// a staged row is skipped only when it equals its predecessor on the compared
// columns, so every skipped predecessor is transitively equal to the last
// inserted one. Rows are deduped per conflict key (last staged wins) before
// insert, mirroring the sequential writers' last-wins upserts, and PostgreSQL's
// "ON CONFLICT cannot affect row a second time" can then never fire.
//
// What is NOT vectorized, deliberately: protocol/contract/asset/health
// upserts (per-adapter or curated-CASE upserts, low cardinality per batch),
// config records, fold checkpoints, and the cursor — they keep their existing
// per-row order inside the same transaction. The reproject-with-sweep write
// mode also keeps the row-wise path wholesale: its per-ledger orphan sweep is
// interleaved with per-ledger writes by design, and it is the rare corrective
// path, not the bulk one. Everything still commits in ONE transaction — the
// atomic checkpoint+cursor+gold-write contract is unchanged.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daccred/lidapters/bindings"
	"github.com/jackc/pgx/v5"
)

// withChangeOnlyFloor splices the change-only lookback floor into an insert
// statement's LATERAL baseline (see PersistLedgersBounded). The value is an
// int64 formatted here, never request input.
func withChangeOnlyFloor(sql string, floor int64) string {
	return strings.ReplaceAll(sql, "__CHANGE_ONLY_FLOOR__", strconv.FormatInt(floor, 10))
}

// vectorRows collects a batch's high-volume rows flattened across ledgers,
// each row carrying its ledger context. Slice order is fold order (ledger
// ascending, output order within a ledger), which the window functions and
// last-wins dedupe below rely on.
type vectorRows struct {
	activities     [][]any
	positions      [][]any
	reserves       [][]any
	emissions      [][]any
	userEmissions  [][]any
	auctions       [][]any
	queuedReserves [][]any
	backstops      [][]any
	summaries      [][]any
	quarantine     [][]any
}

func (v *vectorRows) collectLedger(lp LedgerPersist) {
	closeTime := lp.CloseTime.UTC()
	for _, write := range lp.Writes {
		if write.Output == nil {
			continue
		}
		protocol := write.Protocol
		for _, a := range write.Output.Activities {
			meta := cloneMap(a.Metadata)
			if a.Direction != "" {
				meta["direction"] = a.Direction
			}
			v.activities = append(v.activities, []any{
				a.Address, protocol, normalizeActivityType(string(a.ActivityType)), a.ContractID, a.AssetID, a.AssetSymbol,
				a.AmountRaw, a.USDValue, a.ShareAmount, a.ShareType, a.Counterparty,
				mapJSON(meta), a.TxHash, a.LedgerSeq, a.EventIndex, a.Timestamp.UTC(),
			})
		}
		for _, p := range write.Output.Positions {
			meta := map[string]any{}
			for k, val := range p.Metadata {
				meta[k] = val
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
			v.positions = append(v.positions, []any{
				closeTime, p.Address, protocol, p.ContractID, p.AssetID, normalizePositionType(string(p.PositionType)),
				p.ShareAmount, p.AssetAmount, p.USDValue, p.APY, p.LedgerSeq, mapJSONAny(meta),
			})
		}
		for _, r := range write.Output.Reserves {
			meta := map[string]any{}
			for k, val := range r.Metadata {
				meta[k] = val
			}
			reserveConfig := map[string]string{}
			for _, key := range []string{"util_target", "max_util", "r_base", "r_one", "r_two", "r_three", "rate_modifier", "reactivity", "enabled"} {
				if value := r.Metadata[key]; value != "" {
					reserveConfig[key] = value
				}
			}
			v.reserves = append(v.reserves, []any{
				closeTime, protocol, r.ContractID, r.AssetID, r.TotalSupplied, r.TotalBorrowed,
				r.Utilization, r.SupplyAPY, r.BorrowAPY, r.SupplyCap, r.BorrowCap,
				r.CFactor, r.LFactor, r.Metadata["b_rate"], r.Metadata["d_rate"], r.Metadata["accrual_last_time"], r.OracleContract,
				mapJSON(reserveConfig), mapJSONAny(meta), r.LedgerSeq,
			})
		}
		for _, e := range write.Output.ReserveEmissions {
			meta := map[string]any{}
			for k, val := range e.Metadata {
				meta[k] = val
			}
			var expiration *time.Time
			if !e.Expiration.IsZero() {
				t := e.Expiration.UTC()
				expiration = &t
			}
			v.emissions = append(v.emissions, []any{
				closeTime, protocol, e.ContractID, e.AssetID, e.Side, e.EPSRaw, expiration, e.APY,
				e.IndexRaw, e.LastTimeRaw, mapJSONAny(meta), e.LedgerSeq,
			})
		}
		for _, u := range write.Output.UserEmissions {
			meta := map[string]any{}
			for k, val := range u.Metadata {
				meta[k] = val
			}
			v.userEmissions = append(v.userEmissions, []any{
				closeTime, u.Address, protocol, u.ContractID, u.ReserveTokenID, u.AssetID, u.Side,
				u.IndexRaw, u.AccruedRaw, mapJSONAny(meta), u.LedgerSeq,
			})
		}
		for _, a := range write.Output.AuctionLifecycle {
			meta := map[string]any{}
			for k, val := range a.Metadata {
				meta[k] = val
			}
			// Inactive rows carry NULL payloads (identity only); active rows
			// carry the start block and the canonical, adapter-sorted lot/bid.
			var block *int64
			var lot, bid []byte
			if a.Active {
				startBlock := a.Block
				block = &startBlock
				lot = auctionAmountsJSON(a.Lot)
				bid = auctionAmountsJSON(a.Bid)
			}
			v.auctions = append(v.auctions, []any{
				closeTime, protocol, a.ContractID, a.UserAddress, a.AuctionType,
				a.Active, block, lot, bid, mapJSONAny(meta), a.LedgerSeq,
			})
		}
		for _, q := range write.Output.QueuedReserveLifecycle {
			meta := map[string]any{}
			for k, val := range q.Metadata {
				meta[k] = val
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
			v.queuedReserves = append(v.queuedReserves, []any{
				closeTime, protocol, q.ContractID, q.AssetID,
				q.Active, unlockRaw, unlockTime, newConfig, mapJSONAny(meta), q.LedgerSeq,
			})
		}
		for _, b := range write.Output.Backstops {
			meta := map[string]any{}
			for k, val := range b.Metadata {
				meta[k] = val
			}
			v.backstops = append(v.backstops, []any{
				closeTime, protocol, b.ContractID, b.BackstopContract, b.SharesRaw, b.LPTokensRaw,
				b.Q4WSharesRaw, b.Q4WPct, b.BLNDAmountRaw, b.USDCAmountRaw, b.USDValue, mapJSONAny(meta), b.LedgerSeq,
			})
		}
		for _, s := range write.Output.Summaries {
			v.summaries = append(v.summaries, []any{
				closeTime, s.Address, s.Protocol, s.DepositedUSD, s.BorrowedUSD,
				s.EffectiveCollateralUSD, s.EffectiveLiabilityUSD, s.NetAPY,
				s.NetAPYWeightUSD, s.HealthFactor, s.BorrowLimitPct, s.BorrowCapUSD,
				s.LiquidationPrice, mapJSONAny(summaryMetadataMap(s.Metadata, s.StructuredMetadata)), s.LedgerSeq,
			})
		}
		for _, q := range write.Output.Quarantine {
			v.quarantine = append(v.quarantine, quarantineRow(q))
		}
	}
	for _, q := range lp.RoutingQuarantine {
		v.quarantine = append(v.quarantine, quarantineRow(q))
	}
}

func quarantineRow(q bindings.QuarantineEvent) []any {
	return []any{q.ID, q.AdapterID, q.LedgerSeq, q.TxHash, q.EventIndex, q.ContractID, q.Reason, q.RawEvent, mapJSON(q.Metadata)}
}

// stageAndInsert copies rows into a TEMP staging table (created ON COMMIT DROP
// inside the batch transaction) and runs the table's single set-based insert.
func stageAndInsert(ctx context.Context, tx pgx.Tx, stage string, ddl string, cols []string, rows [][]any, insertSQL string) error {
	return stageAndInsertWithCleanup(ctx, tx, stage, ddl, cols, rows, "", insertSQL)
}

func stageAndInsertWithCleanup(ctx context.Context, tx pgx.Tx, stage string, ddl string, cols []string, rows [][]any, cleanupSQL, insertSQL string) error {
	if len(rows) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("create %s: %w", stage, err)
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{stage}, cols, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy %s: %w", stage, err)
	}
	if cleanupSQL != "" {
		if _, err := tx.Exec(ctx, cleanupSQL); err != nil {
			return fmt.Errorf("clean %s conflicts: %w", stage, err)
		}
	}
	if _, err := tx.Exec(ctx, insertSQL); err != nil {
		return fmt.Errorf("flush %s: %w", stage, err)
	}
	return nil
}

// persistVectorized writes the collected high-volume rows. Ordinal column "ord"
// is the staged fold order — the dedupe and window tie-break that reproduces
// the sequential writers' last-wins behavior exactly. changeOnlyFloor bounds
// the change-only LATERAL baselines (see PersistLedgersBounded); 0 keeps the
// unbounded serial lookback.
func persistVectorized(ctx context.Context, tx pgx.Tx, v *vectorRows, changeOnlyFloor int64) error {
	withOrd := func(rows [][]any) [][]any {
		out := make([][]any, len(rows))
		for i, r := range rows {
			out[i] = append(append(make([]any, 0, len(r)+1), r...), int64(i))
		}
		return out
	}

	// blend_activities: plain upsert, dedupe per conflict key (tx_hash,
	// event_index, timestamp), last staged wins.
	if err := stageAndInsert(ctx, tx, "_stage_activities", `
		CREATE TEMP TABLE _stage_activities (
			address TEXT, protocol TEXT, activity_type TEXT, contract TEXT, asset_id TEXT, asset_symbol TEXT,
			amount TEXT, usd_value TEXT, share_amount TEXT, share_type TEXT, counterparty TEXT,
			metadata TEXT, tx_hash TEXT, ledger BIGINT, event_index INT, ts TIMESTAMPTZ, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"address", "protocol", "activity_type", "contract", "asset_id", "asset_symbol", "amount", "usd_value", "share_amount", "share_type", "counterparty", "metadata", "tx_hash", "ledger", "event_index", "ts", "ord"},
		withOrd(v.activities), `
		INSERT INTO blend_activities (
			address, protocol, activity_type, contract, asset_id, asset_symbol,
			amount, usd_value, share_amount, share_type, counterparty,
			metadata, tx_hash, ledger, event_index, timestamp
		)
		SELECT DISTINCT ON (tx_hash, event_index, ts)
			address, protocol, activity_type::activity_type, contract, NULLIF(asset_id,''), NULLIF(asset_symbol,''),
			NULLIF(amount,'')::numeric, NULLIF(usd_value,'')::numeric, NULLIF(share_amount,'')::numeric, NULLIF(share_type,''), NULLIF(counterparty,''),
			metadata::jsonb, tx_hash, ledger, event_index, ts
		FROM _stage_activities
		ORDER BY tx_hash, event_index, ts, ord DESC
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
			ledger = EXCLUDED.ledger`); err != nil {
		return err
	}

	// adapter_quarantine_events: upsert by id, last staged wins.
	if err := stageAndInsert(ctx, tx, "_stage_quarantine", `
		CREATE TEMP TABLE _stage_quarantine (
			id TEXT, adapter_id TEXT, ledger_seq BIGINT, tx_hash TEXT, event_index INT,
			contract_id TEXT, reason TEXT, raw_event BYTEA, metadata TEXT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"id", "adapter_id", "ledger_seq", "tx_hash", "event_index", "contract_id", "reason", "raw_event", "metadata", "ord"},
		withOrd(v.quarantine), `
		INSERT INTO adapter_quarantine_events (
			id, adapter_id, ledger_seq, tx_hash, event_index, contract_id, reason, raw_event, metadata, created_at
		)
		-- The sequential upsert refreshes only adapter_id/reason/raw_event/
		-- metadata on conflict: for duplicate ids within one batch the FIRST
		-- row's identity columns survive while the LAST row's updatable columns
		-- win. Reproduce that split exactly.
		SELECT f.id, l.adapter_id, f.ledger_seq, f.tx_hash, f.event_index, NULLIF(f.contract_id,''), l.reason, l.raw_event, l.metadata::jsonb, now()
		FROM (
			SELECT DISTINCT ON (id) * FROM _stage_quarantine ORDER BY id, ord ASC
		) f
		JOIN (
			SELECT DISTINCT ON (id) * FROM _stage_quarantine ORDER BY id, ord DESC
		) l USING (id)
		ON CONFLICT (id) DO UPDATE SET
			adapter_id = EXCLUDED.adapter_id,
			reason = EXCLUDED.reason,
			raw_event = EXCLUDED.raw_event,
			metadata = EXCLUDED.metadata`); err != nil {
		return err
	}

	// blend_position_snapshots: change-only against the last inserted row per
	// key (LAG in-batch, LATERAL for the key's first staged row).
	if err := stageAndInsert(ctx, tx, "_stage_positions", `
		CREATE TEMP TABLE _stage_positions (
			ts TIMESTAMPTZ, address TEXT, protocol TEXT, contract TEXT, asset_id TEXT, position_type TEXT,
			share_amount TEXT, asset_amount TEXT, usd_value TEXT, apy TEXT, ledger BIGINT, metadata TEXT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"ts", "address", "protocol", "contract", "asset_id", "position_type", "share_amount", "asset_amount", "usd_value", "apy", "ledger", "metadata", "ord"},
		withOrd(v.positions), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (address, protocol, contract, asset_id, position_type, ledger) *
			FROM _stage_positions
			ORDER BY address, protocol, contract, asset_id, position_type, ledger, ord DESC
		), staged AS (
			SELECT s.ts, s.address, s.protocol, s.contract, s.asset_id, s.position_type, s.ledger, s.metadata,
			       NULLIF(s.share_amount,'')::numeric AS share_amount,
			       NULLIF(s.asset_amount,'')::numeric AS asset_amount,
			       NULLIF(s.usd_value,'')::numeric    AS usd_value,
			       NULLIF(s.apy,'')::numeric          AS apy,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(NULLIF(s.share_amount,'')::numeric) OVER w AS l_share,
			       LAG(NULLIF(s.asset_amount,'')::numeric) OVER w AS l_asset,
			       LAG(NULLIF(s.usd_value,'')::numeric)    OVER w AS l_usd,
			       LAG(NULLIF(s.apy,'')::numeric)          OVER w AS l_apy
			FROM deduped s
			WINDOW w AS (PARTITION BY s.address, s.protocol, s.contract, s.asset_id, s.position_type ORDER BY s.ledger)
		)
		INSERT INTO blend_position_snapshots (
			time, address, protocol, contract, asset_id, position_type,
			share_amount, asset_amount, usd_value, apy, ledger, metadata
		)
		SELECT c.ts, c.address, c.protocol, c.contract, c.asset_id, c.position_type::position_type,
		       c.share_amount, c.asset_amount, c.usd_value, c.apy, c.ledger, c.metadata::jsonb
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.share_amount, t.asset_amount, t.usd_value, t.apy, TRUE AS found
			FROM blend_position_snapshots t
			WHERE t.address = c.address AND t.protocol = c.protocol AND t.contract = c.contract
			  AND t.asset_id = c.asset_id AND t.position_type = c.position_type::position_type
			  AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.share_amount ELSE c.l_share END) IS NOT DISTINCT FROM c.share_amount
			AND (CASE WHEN c.rn = 1 THEN prev.asset_amount ELSE c.l_asset END) IS NOT DISTINCT FROM c.asset_amount
			AND (CASE WHEN c.rn = 1 THEN prev.usd_value    ELSE c.l_usd   END) IS NOT DISTINCT FROM c.usd_value
			AND (CASE WHEN c.rn = 1 THEN prev.apy          ELSE c.l_apy   END) IS NOT DISTINCT FROM c.apy)
		ON CONFLICT (time, ledger, address, protocol, contract, asset_id, position_type) DO UPDATE SET
			share_amount = EXCLUDED.share_amount,
			asset_amount = EXCLUDED.asset_amount,
			usd_value = EXCLUDED.usd_value,
			apy = EXCLUDED.apy,
			metadata = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_reserve_snapshots.
	if err := stageAndInsert(ctx, tx, "_stage_reserves", `
		CREATE TEMP TABLE _stage_reserves (
			observed_at TIMESTAMPTZ, protocol TEXT, contract TEXT, asset_id TEXT,
			total_supplied TEXT, total_borrowed TEXT, utilization TEXT, supply_apy TEXT, borrow_apy TEXT,
			supply_cap TEXT, borrow_cap TEXT, c_factor TEXT, l_factor TEXT, b_rate TEXT, d_rate TEXT,
			accrual_last_time TEXT, oracle_contract TEXT, reserve_config TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "protocol", "contract", "asset_id", "total_supplied", "total_borrowed", "utilization", "supply_apy", "borrow_apy", "supply_cap", "borrow_cap", "c_factor", "l_factor", "b_rate", "d_rate", "accrual_last_time", "oracle_contract", "reserve_config", "metadata", "ledger", "ord"},
		withOrd(v.reserves), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (protocol, contract, asset_id, ledger) *
			FROM _stage_reserves
			ORDER BY protocol, contract, asset_id, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.protocol, s.contract, s.asset_id, s.ledger, s.metadata,
			       NULLIF(s.total_supplied,'')::numeric AS total_supplied,
			       NULLIF(s.total_borrowed,'')::numeric AS total_borrowed,
			       NULLIF(s.utilization,'')::numeric AS utilization,
			       NULLIF(s.supply_apy,'')::numeric AS supply_apy,
			       NULLIF(s.borrow_apy,'')::numeric AS borrow_apy,
			       NULLIF(s.supply_cap,'')::numeric AS supply_cap,
			       NULLIF(s.borrow_cap,'')::numeric AS borrow_cap,
			       NULLIF(s.c_factor,'')::numeric AS c_factor,
			       NULLIF(s.l_factor,'')::numeric AS l_factor,
			       NULLIF(s.b_rate,'')::numeric AS b_rate,
			       NULLIF(s.d_rate,'')::numeric AS d_rate,
			       NULLIF(s.accrual_last_time,'')::bigint AS accrual_last_time,
			       NULLIF(s.oracle_contract,'') AS oracle_contract,
			       s.reserve_config::jsonb AS reserve_config,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(NULLIF(s.total_supplied,'')::numeric) OVER w AS l_ts,
			       LAG(NULLIF(s.total_borrowed,'')::numeric) OVER w AS l_tb,
			       LAG(NULLIF(s.utilization,'')::numeric) OVER w AS l_util,
			       LAG(NULLIF(s.supply_apy,'')::numeric) OVER w AS l_sapy,
			       LAG(NULLIF(s.borrow_apy,'')::numeric) OVER w AS l_bapy,
			       LAG(NULLIF(s.supply_cap,'')::numeric) OVER w AS l_scap,
			       LAG(NULLIF(s.borrow_cap,'')::numeric) OVER w AS l_bcap,
			       LAG(NULLIF(s.c_factor,'')::numeric) OVER w AS l_cf,
			       LAG(NULLIF(s.l_factor,'')::numeric) OVER w AS l_lf,
			       LAG(NULLIF(s.b_rate,'')::numeric) OVER w AS l_br,
			       LAG(NULLIF(s.d_rate,'')::numeric) OVER w AS l_dr,
			       LAG(NULLIF(s.accrual_last_time,'')::bigint) OVER w AS l_alt,
			       LAG(NULLIF(s.oracle_contract,'')) OVER w AS l_oc,
			       LAG(s.reserve_config::jsonb) OVER w AS l_rc
			FROM deduped s
			WINDOW w AS (PARTITION BY s.protocol, s.contract, s.asset_id ORDER BY s.ledger)
		)
		INSERT INTO blend_reserve_snapshots (
			observed_at, protocol, contract, asset_id, total_supplied, total_borrowed,
			utilization, supply_apy, borrow_apy, supply_cap, borrow_cap,
			c_factor, l_factor, b_rate, d_rate, accrual_last_time, oracle_contract, reserve_config, metadata, ledger
		)
		SELECT c.observed_at, c.protocol, c.contract, c.asset_id, c.total_supplied, c.total_borrowed,
		       c.utilization, c.supply_apy, c.borrow_apy, c.supply_cap, c.borrow_cap,
		       c.c_factor, c.l_factor, c.b_rate, c.d_rate, c.accrual_last_time, c.oracle_contract, c.reserve_config, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.total_supplied, t.total_borrowed, t.utilization, t.supply_apy, t.borrow_apy,
			       t.supply_cap, t.borrow_cap, t.c_factor, t.l_factor, t.b_rate, t.d_rate, t.accrual_last_time,
			       t.oracle_contract, t.reserve_config, TRUE AS found
			FROM blend_reserve_snapshots t
			WHERE t.protocol = c.protocol AND t.contract = c.contract AND t.asset_id = c.asset_id
			  AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.total_supplied ELSE c.l_ts END) IS NOT DISTINCT FROM c.total_supplied
			AND (CASE WHEN c.rn = 1 THEN prev.total_borrowed ELSE c.l_tb END) IS NOT DISTINCT FROM c.total_borrowed
			AND (CASE WHEN c.rn = 1 THEN prev.utilization ELSE c.l_util END) IS NOT DISTINCT FROM c.utilization
			AND (CASE WHEN c.rn = 1 THEN prev.supply_apy ELSE c.l_sapy END) IS NOT DISTINCT FROM c.supply_apy
			AND (CASE WHEN c.rn = 1 THEN prev.borrow_apy ELSE c.l_bapy END) IS NOT DISTINCT FROM c.borrow_apy
			AND (CASE WHEN c.rn = 1 THEN prev.supply_cap ELSE c.l_scap END) IS NOT DISTINCT FROM c.supply_cap
			AND (CASE WHEN c.rn = 1 THEN prev.borrow_cap ELSE c.l_bcap END) IS NOT DISTINCT FROM c.borrow_cap
			AND (CASE WHEN c.rn = 1 THEN prev.c_factor ELSE c.l_cf END) IS NOT DISTINCT FROM c.c_factor
			AND (CASE WHEN c.rn = 1 THEN prev.l_factor ELSE c.l_lf END) IS NOT DISTINCT FROM c.l_factor
			AND (CASE WHEN c.rn = 1 THEN prev.b_rate ELSE c.l_br END) IS NOT DISTINCT FROM c.b_rate
			AND (CASE WHEN c.rn = 1 THEN prev.d_rate ELSE c.l_dr END) IS NOT DISTINCT FROM c.d_rate
			AND (CASE WHEN c.rn = 1 THEN prev.accrual_last_time ELSE c.l_alt END) IS NOT DISTINCT FROM c.accrual_last_time
			AND (CASE WHEN c.rn = 1 THEN prev.oracle_contract ELSE c.l_oc END) IS NOT DISTINCT FROM c.oracle_contract
			AND (CASE WHEN c.rn = 1 THEN prev.reserve_config ELSE c.l_rc END) IS NOT DISTINCT FROM c.reserve_config)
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
			metadata = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_reserve_emission_snapshots.
	if err := stageAndInsert(ctx, tx, "_stage_emissions", `
		CREATE TEMP TABLE _stage_emissions (
			observed_at TIMESTAMPTZ, protocol TEXT, contract TEXT, asset_id TEXT, side TEXT,
			eps TEXT, expiration TIMESTAMPTZ, emission_apy TEXT, emission_index TEXT,
			emission_last_time TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "protocol", "contract", "asset_id", "side", "eps", "expiration", "emission_apy", "emission_index", "emission_last_time", "metadata", "ledger", "ord"},
		withOrd(v.emissions), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (protocol, contract, asset_id, side, ledger) *
			FROM _stage_emissions
			ORDER BY protocol, contract, asset_id, side, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.protocol, s.contract, s.asset_id, s.side, s.ledger, s.metadata, s.expiration,
			       NULLIF(s.eps,'')::numeric AS eps,
			       NULLIF(s.emission_apy,'')::numeric AS emission_apy,
			       NULLIF(s.emission_index,'')::numeric AS emission_index,
			       NULLIF(s.emission_last_time,'')::bigint AS emission_last_time,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(NULLIF(s.eps,'')::numeric) OVER w AS l_eps,
			       LAG(s.expiration) OVER w AS l_exp,
			       LAG(NULLIF(s.emission_apy,'')::numeric) OVER w AS l_apy,
			       LAG(NULLIF(s.emission_index,'')::numeric) OVER w AS l_idx,
			       LAG(NULLIF(s.emission_last_time,'')::bigint) OVER w AS l_lt,
			       LAG(TRUE) OVER w AS l_present
			FROM deduped s
			WINDOW w AS (PARTITION BY s.protocol, s.contract, s.asset_id, s.side ORDER BY s.ledger)
		)
		INSERT INTO blend_reserve_emission_snapshots (
			observed_at, protocol, contract, asset_id, side, eps, expiration, emission_apy,
			emission_index, emission_last_time, metadata, ledger
		)
		SELECT c.observed_at, c.protocol, c.contract, c.asset_id, c.side, c.eps, c.expiration, c.emission_apy,
		       c.emission_index, c.emission_last_time, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.eps, t.expiration, t.emission_apy, t.emission_index, t.emission_last_time, TRUE AS found
			FROM blend_reserve_emission_snapshots t
			WHERE t.protocol = c.protocol AND t.contract = c.contract AND t.asset_id = c.asset_id
			  AND t.side = c.side AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.eps ELSE c.l_eps END) IS NOT DISTINCT FROM c.eps
			AND (CASE WHEN c.rn = 1 THEN prev.expiration ELSE c.l_exp END) IS NOT DISTINCT FROM c.expiration
			AND (CASE WHEN c.rn = 1 THEN prev.emission_apy ELSE c.l_apy END) IS NOT DISTINCT FROM c.emission_apy
			AND (CASE WHEN c.rn = 1 THEN prev.emission_index ELSE c.l_idx END) IS NOT DISTINCT FROM c.emission_index
			AND (CASE WHEN c.rn = 1 THEN prev.emission_last_time ELSE c.l_lt END) IS NOT DISTINCT FROM c.emission_last_time)
		ON CONFLICT (protocol, contract, asset_id, side, ledger) DO UPDATE SET
			observed_at        = EXCLUDED.observed_at,
			eps                = EXCLUDED.eps,
			expiration         = EXCLUDED.expiration,
			emission_apy       = EXCLUDED.emission_apy,
			emission_index     = EXCLUDED.emission_index,
			emission_last_time = EXCLUDED.emission_last_time,
			metadata           = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_user_emission_snapshots.
	if err := stageAndInsert(ctx, tx, "_stage_user_emissions", `
		CREATE TEMP TABLE _stage_user_emissions (
			observed_at TIMESTAMPTZ, address TEXT, protocol TEXT, contract TEXT, reserve_token_id INT,
			asset_id TEXT, side TEXT, emission_index TEXT, accrued TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "address", "protocol", "contract", "reserve_token_id", "asset_id", "side", "emission_index", "accrued", "metadata", "ledger", "ord"},
		withOrd(v.userEmissions), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (address, protocol, contract, reserve_token_id, ledger) *
			FROM _stage_user_emissions
			ORDER BY address, protocol, contract, reserve_token_id, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.address, s.protocol, s.contract, s.reserve_token_id, s.side, s.ledger, s.metadata,
			       NULLIF(s.asset_id,'') AS asset_id,
			       NULLIF(s.emission_index,'')::numeric AS emission_index,
			       NULLIF(s.accrued,'')::numeric AS accrued,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(NULLIF(s.asset_id,'')) OVER w AS l_asset,
			       LAG(s.side) OVER w AS l_side,
			       LAG(NULLIF(s.emission_index,'')::numeric) OVER w AS l_idx,
			       LAG(NULLIF(s.accrued,'')::numeric) OVER w AS l_acc
			FROM deduped s
			WINDOW w AS (PARTITION BY s.address, s.protocol, s.contract, s.reserve_token_id ORDER BY s.ledger)
		)
		INSERT INTO blend_user_emission_snapshots (
			observed_at, address, protocol, contract, reserve_token_id, asset_id, side,
			emission_index, accrued, metadata, ledger
		)
		SELECT c.observed_at, c.address, c.protocol, c.contract, c.reserve_token_id, c.asset_id, c.side,
		       c.emission_index, c.accrued, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.asset_id, t.side, t.emission_index, t.accrued, TRUE AS found
			FROM blend_user_emission_snapshots t
			WHERE t.address = c.address AND t.protocol = c.protocol AND t.contract = c.contract
			  AND t.reserve_token_id = c.reserve_token_id AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.asset_id ELSE c.l_asset END) IS NOT DISTINCT FROM c.asset_id
			AND (CASE WHEN c.rn = 1 THEN prev.side ELSE c.l_side END) IS NOT DISTINCT FROM c.side
			AND (CASE WHEN c.rn = 1 THEN prev.emission_index ELSE c.l_idx END) IS NOT DISTINCT FROM c.emission_index
			AND (CASE WHEN c.rn = 1 THEN prev.accrued ELSE c.l_acc END) IS NOT DISTINCT FROM c.accrued)
		ON CONFLICT (address, protocol, contract, reserve_token_id, ledger) DO UPDATE SET
			observed_at    = EXCLUDED.observed_at,
			asset_id       = EXCLUDED.asset_id,
			side           = EXCLUDED.side,
			emission_index = EXCLUDED.emission_index,
			accrued        = EXCLUDED.accrued,
			metadata       = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_auction_snapshots: change-only over (active, block, lot, bid) —
	// an unchanged live auction adds no rows, a removal after a removal adds
	// none, and a restore after a removal IS a change (the active flag is part
	// of the comparison) and lands a new active row. Inactive rows carry NULL
	// payloads and are preserved as rows.
	if err := stageAndInsertWithCleanup(ctx, tx, "_stage_auctions", `
		CREATE TEMP TABLE _stage_auctions (
			observed_at TIMESTAMPTZ, protocol TEXT, contract TEXT, user_address TEXT, auction_type TEXT,
			active BOOLEAN, block BIGINT, lot TEXT, bid TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "protocol", "contract", "user_address", "auction_type", "active", "block", "lot", "bid", "metadata", "ledger", "ord"},
		withOrd(v.auctions), `
		DELETE FROM blend_auction_snapshots t
		USING _stage_auctions s
		WHERE t.protocol = s.protocol AND t.contract = s.contract
		  AND t.user_address = s.user_address AND t.auction_type = s.auction_type
		  AND t.ledger = s.ledger`, withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (protocol, contract, user_address, auction_type, ledger) *
			FROM _stage_auctions
			ORDER BY protocol, contract, user_address, auction_type, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.protocol, s.contract, s.user_address, s.auction_type, s.ledger, s.metadata,
			       s.active, s.block,
			       s.lot::jsonb AS lot,
			       s.bid::jsonb AS bid,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(s.active) OVER w AS l_active,
			       LAG(s.block) OVER w AS l_block,
			       LAG(s.lot::jsonb) OVER w AS l_lot,
			       LAG(s.bid::jsonb) OVER w AS l_bid
			FROM deduped s
			WINDOW w AS (PARTITION BY s.protocol, s.contract, s.user_address, s.auction_type ORDER BY s.ledger)
		)
		INSERT INTO blend_auction_snapshots (
			observed_at, protocol, contract, user_address, auction_type,
			active, block, lot, bid, metadata, ledger
		)
		SELECT c.observed_at, c.protocol, c.contract, c.user_address, c.auction_type,
		       c.active, c.block, c.lot, c.bid, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.active, t.block, t.lot, t.bid, TRUE AS found
			FROM blend_auction_snapshots t
			WHERE t.protocol = c.protocol AND t.contract = c.contract AND t.user_address = c.user_address
			  AND t.auction_type = c.auction_type
			  AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.active ELSE c.l_active END) IS NOT DISTINCT FROM c.active
			AND (CASE WHEN c.rn = 1 THEN prev.block  ELSE c.l_block  END) IS NOT DISTINCT FROM c.block
			AND (CASE WHEN c.rn = 1 THEN prev.lot    ELSE c.l_lot    END) IS NOT DISTINCT FROM c.lot
			AND (CASE WHEN c.rn = 1 THEN prev.bid    ELSE c.l_bid    END) IS NOT DISTINCT FROM c.bid)
		ON CONFLICT (protocol, contract, user_address, auction_type, ledger) DO UPDATE SET
			observed_at = EXCLUDED.observed_at,
			active      = EXCLUDED.active,
			block       = EXCLUDED.block,
			lot         = EXCLUDED.lot,
			bid         = EXCLUDED.bid,
			metadata    = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_queued_reserve_snapshots: same lifecycle contract as auctions over
	// (active, unlock_time_raw, unlock_time, new_config). The queued config
	// carries only fields present on-chain; inactive payloads are NULL.
	if err := stageAndInsertWithCleanup(ctx, tx, "_stage_queued_reserves", `
		CREATE TEMP TABLE _stage_queued_reserves (
			observed_at TIMESTAMPTZ, protocol TEXT, contract TEXT, asset_id TEXT,
			active BOOLEAN, unlock_time_raw TEXT, unlock_time TIMESTAMPTZ, new_config TEXT,
			metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "protocol", "contract", "asset_id", "active", "unlock_time_raw", "unlock_time", "new_config", "metadata", "ledger", "ord"},
		withOrd(v.queuedReserves), `
		DELETE FROM blend_queued_reserve_snapshots t
		USING _stage_queued_reserves s
		WHERE t.protocol = s.protocol AND t.contract = s.contract
		  AND t.asset_id = s.asset_id AND t.ledger = s.ledger`, withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (protocol, contract, asset_id, ledger) *
			FROM _stage_queued_reserves
			ORDER BY protocol, contract, asset_id, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.protocol, s.contract, s.asset_id, s.ledger, s.metadata,
			       s.active,
			       NULLIF(s.unlock_time_raw,'')::numeric AS unlock_time_raw,
			       s.unlock_time,
			       s.new_config::jsonb AS new_config,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(s.active) OVER w AS l_active,
			       LAG(NULLIF(s.unlock_time_raw,'')::numeric) OVER w AS l_utr,
			       LAG(s.unlock_time) OVER w AS l_ut,
			       LAG(s.new_config::jsonb) OVER w AS l_nc
			FROM deduped s
			WINDOW w AS (PARTITION BY s.protocol, s.contract, s.asset_id ORDER BY s.ledger)
		)
		INSERT INTO blend_queued_reserve_snapshots (
			observed_at, protocol, contract, asset_id,
			active, unlock_time_raw, unlock_time, new_config, metadata, ledger
		)
		SELECT c.observed_at, c.protocol, c.contract, c.asset_id,
		       c.active, c.unlock_time_raw, c.unlock_time, c.new_config, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.active, t.unlock_time_raw, t.unlock_time, t.new_config, TRUE AS found
			FROM blend_queued_reserve_snapshots t
			WHERE t.protocol = c.protocol AND t.contract = c.contract AND t.asset_id = c.asset_id
			  AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.active          ELSE c.l_active END) IS NOT DISTINCT FROM c.active
			AND (CASE WHEN c.rn = 1 THEN prev.unlock_time_raw ELSE c.l_utr    END) IS NOT DISTINCT FROM c.unlock_time_raw
			AND (CASE WHEN c.rn = 1 THEN prev.unlock_time     ELSE c.l_ut     END) IS NOT DISTINCT FROM c.unlock_time
			AND (CASE WHEN c.rn = 1 THEN prev.new_config      ELSE c.l_nc     END) IS NOT DISTINCT FROM c.new_config)
		ON CONFLICT (protocol, contract, asset_id, ledger) DO UPDATE SET
			observed_at     = EXCLUDED.observed_at,
			active          = EXCLUDED.active,
			unlock_time_raw = EXCLUDED.unlock_time_raw,
			unlock_time     = EXCLUDED.unlock_time,
			new_config      = EXCLUDED.new_config,
			metadata        = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// blend_backstop_snapshots.
	if err := stageAndInsert(ctx, tx, "_stage_backstops", `
		CREATE TEMP TABLE _stage_backstops (
			observed_at TIMESTAMPTZ, protocol TEXT, contract TEXT, backstop_contract TEXT,
			shares TEXT, lp_tokens TEXT, q4w_shares TEXT, q4w_pct TEXT,
			blnd_amount TEXT, usdc_amount TEXT, usd_value TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "protocol", "contract", "backstop_contract", "shares", "lp_tokens", "q4w_shares", "q4w_pct", "blnd_amount", "usdc_amount", "usd_value", "metadata", "ledger", "ord"},
		withOrd(v.backstops), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (protocol, contract, ledger) *
			FROM _stage_backstops
			ORDER BY protocol, contract, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.protocol, s.contract, s.backstop_contract, s.ledger, s.metadata,
			       NULLIF(s.shares,'')::numeric AS shares,
			       NULLIF(s.lp_tokens,'')::numeric AS lp_tokens,
			       NULLIF(s.q4w_shares,'')::numeric AS q4w_shares,
			       NULLIF(s.q4w_pct,'')::numeric AS q4w_pct,
			       NULLIF(s.blnd_amount,'')::numeric AS blnd_amount,
			       NULLIF(s.usdc_amount,'')::numeric AS usdc_amount,
			       NULLIF(s.usd_value,'')::numeric AS usd_value,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(s.backstop_contract) OVER w AS l_bc,
			       LAG(NULLIF(s.shares,'')::numeric) OVER w AS l_sh,
			       LAG(NULLIF(s.lp_tokens,'')::numeric) OVER w AS l_lp,
			       LAG(NULLIF(s.q4w_shares,'')::numeric) OVER w AS l_qs,
			       LAG(NULLIF(s.q4w_pct,'')::numeric) OVER w AS l_qp,
			       LAG(NULLIF(s.blnd_amount,'')::numeric) OVER w AS l_bl,
			       LAG(NULLIF(s.usdc_amount,'')::numeric) OVER w AS l_us,
			       LAG(NULLIF(s.usd_value,'')::numeric) OVER w AS l_uv
			FROM deduped s
			WINDOW w AS (PARTITION BY s.protocol, s.contract ORDER BY s.ledger)
		)
		INSERT INTO blend_backstop_snapshots (
			observed_at, protocol, contract, backstop_contract, shares, lp_tokens,
			q4w_shares, q4w_pct, blnd_amount, usdc_amount, usd_value, metadata, ledger
		)
		SELECT c.observed_at, c.protocol, c.contract, c.backstop_contract, c.shares, c.lp_tokens,
		       c.q4w_shares, c.q4w_pct, c.blnd_amount, c.usdc_amount, c.usd_value, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.backstop_contract, t.shares, t.lp_tokens, t.q4w_shares, t.q4w_pct,
			       t.blnd_amount, t.usdc_amount, t.usd_value, TRUE AS found
			FROM blend_backstop_snapshots t
			WHERE t.protocol = c.protocol AND t.contract = c.contract AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.backstop_contract ELSE c.l_bc END) IS NOT DISTINCT FROM c.backstop_contract
			AND (CASE WHEN c.rn = 1 THEN prev.shares ELSE c.l_sh END) IS NOT DISTINCT FROM c.shares
			AND (CASE WHEN c.rn = 1 THEN prev.lp_tokens ELSE c.l_lp END) IS NOT DISTINCT FROM c.lp_tokens
			AND (CASE WHEN c.rn = 1 THEN prev.q4w_shares ELSE c.l_qs END) IS NOT DISTINCT FROM c.q4w_shares
			AND (CASE WHEN c.rn = 1 THEN prev.q4w_pct ELSE c.l_qp END) IS NOT DISTINCT FROM c.q4w_pct
			AND (CASE WHEN c.rn = 1 THEN prev.blnd_amount ELSE c.l_bl END) IS NOT DISTINCT FROM c.blnd_amount
			AND (CASE WHEN c.rn = 1 THEN prev.usdc_amount ELSE c.l_us END) IS NOT DISTINCT FROM c.usdc_amount
			AND (CASE WHEN c.rn = 1 THEN prev.usd_value ELSE c.l_uv END) IS NOT DISTINCT FROM c.usd_value)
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
			metadata = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	// position_summary_snapshots. The four always-present USD/APY columns use
	// plain equality with COALESCE-to-0 exactly like the row-wise writer.
	if err := stageAndInsert(ctx, tx, "_stage_summaries", `
		CREATE TEMP TABLE _stage_summaries (
			observed_at TIMESTAMPTZ, address TEXT, protocol TEXT, deposited_usd TEXT, borrowed_usd TEXT,
			effective_collateral_usd TEXT, effective_liability_usd TEXT, net_apy TEXT,
			net_apy_weight_usd TEXT, health_factor TEXT, borrow_limit_pct TEXT, borrow_cap_usd TEXT,
			liquidation_price TEXT, metadata TEXT, ledger BIGINT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"observed_at", "address", "protocol", "deposited_usd", "borrowed_usd", "effective_collateral_usd", "effective_liability_usd", "net_apy", "net_apy_weight_usd", "health_factor", "borrow_limit_pct", "borrow_cap_usd", "liquidation_price", "metadata", "ledger", "ord"},
		withOrd(v.summaries), withChangeOnlyFloor(`
		WITH deduped AS (
			SELECT DISTINCT ON (address, protocol, ledger) *
			FROM _stage_summaries
			ORDER BY address, protocol, ledger, ord DESC
		), staged AS (
			SELECT s.observed_at, s.address, s.protocol, s.ledger, s.metadata,
			       COALESCE(NULLIF(s.deposited_usd,''), '0')::numeric AS deposited_usd,
			       COALESCE(NULLIF(s.borrowed_usd,''), '0')::numeric AS borrowed_usd,
			       COALESCE(NULLIF(s.effective_collateral_usd,''), '0')::numeric AS effective_collateral_usd,
			       COALESCE(NULLIF(s.effective_liability_usd,''), '0')::numeric AS effective_liability_usd,
			       COALESCE(NULLIF(s.net_apy,''), '0')::numeric AS net_apy,
			       COALESCE(NULLIF(s.net_apy_weight_usd,''), '0')::numeric AS net_apy_weight_usd,
			       NULLIF(s.health_factor,'')::numeric AS health_factor,
			       NULLIF(s.borrow_limit_pct,'')::numeric AS borrow_limit_pct,
			       NULLIF(s.borrow_cap_usd,'')::numeric AS borrow_cap_usd,
			       NULLIF(s.liquidation_price,'')::numeric AS liquidation_price,
			       ROW_NUMBER() OVER w AS rn,
			       LAG(COALESCE(NULLIF(s.deposited_usd,''), '0')::numeric) OVER w AS l_dep,
			       LAG(COALESCE(NULLIF(s.borrowed_usd,''), '0')::numeric) OVER w AS l_bor,
			       LAG(COALESCE(NULLIF(s.effective_collateral_usd,''), '0')::numeric) OVER w AS l_col,
			       LAG(COALESCE(NULLIF(s.effective_liability_usd,''), '0')::numeric) OVER w AS l_lia,
			       LAG(COALESCE(NULLIF(s.net_apy,''), '0')::numeric) OVER w AS l_apy,
			       LAG(COALESCE(NULLIF(s.net_apy_weight_usd,''), '0')::numeric) OVER w AS l_wgt,
			       LAG(NULLIF(s.health_factor,'')::numeric) OVER w AS l_hf,
			       LAG(NULLIF(s.borrow_limit_pct,'')::numeric) OVER w AS l_blp,
			       LAG(NULLIF(s.borrow_cap_usd,'')::numeric) OVER w AS l_bcu,
			       LAG(NULLIF(s.liquidation_price,'')::numeric) OVER w AS l_liq
			FROM deduped s
			WINDOW w AS (PARTITION BY s.address, s.protocol ORDER BY s.ledger)
		)
		INSERT INTO position_summary_snapshots (
			observed_at, address, protocol, deposited_usd, borrowed_usd,
			effective_collateral_usd, effective_liability_usd, net_apy,
			net_apy_weight_usd, health_factor, borrow_limit_pct, borrow_cap_usd,
			liquidation_price, metadata, ledger
		)
		SELECT c.observed_at, c.address, c.protocol, c.deposited_usd, c.borrowed_usd,
		       c.effective_collateral_usd, c.effective_liability_usd, c.net_apy,
		       c.net_apy_weight_usd, c.health_factor, c.borrow_limit_pct, c.borrow_cap_usd,
		       c.liquidation_price, c.metadata::jsonb, c.ledger
		FROM staged c
		LEFT JOIN LATERAL (
			SELECT t.deposited_usd, t.borrowed_usd, t.effective_collateral_usd, t.effective_liability_usd,
			       t.net_apy, t.net_apy_weight_usd, t.health_factor, t.borrow_limit_pct,
			       t.borrow_cap_usd, t.liquidation_price, TRUE AS found
			FROM position_summary_snapshots t
			WHERE t.address = c.address AND t.protocol = c.protocol AND t.ledger < c.ledger AND t.ledger >= __CHANGE_ONLY_FLOOR__
			ORDER BY t.ledger DESC
			LIMIT 1
		) prev ON c.rn = 1
		WHERE NOT ((CASE WHEN c.rn = 1 THEN COALESCE(prev.found, FALSE) ELSE TRUE END)
			AND (CASE WHEN c.rn = 1 THEN prev.deposited_usd ELSE c.l_dep END) = c.deposited_usd
			AND (CASE WHEN c.rn = 1 THEN prev.borrowed_usd ELSE c.l_bor END) = c.borrowed_usd
			AND (CASE WHEN c.rn = 1 THEN prev.effective_collateral_usd ELSE c.l_col END) = c.effective_collateral_usd
			AND (CASE WHEN c.rn = 1 THEN prev.effective_liability_usd ELSE c.l_lia END) = c.effective_liability_usd
			AND (CASE WHEN c.rn = 1 THEN prev.net_apy ELSE c.l_apy END) = c.net_apy
			AND (CASE WHEN c.rn = 1 THEN prev.net_apy_weight_usd ELSE c.l_wgt END) = c.net_apy_weight_usd
			AND (CASE WHEN c.rn = 1 THEN prev.health_factor ELSE c.l_hf END) IS NOT DISTINCT FROM c.health_factor
			AND (CASE WHEN c.rn = 1 THEN prev.borrow_limit_pct ELSE c.l_blp END) IS NOT DISTINCT FROM c.borrow_limit_pct
			AND (CASE WHEN c.rn = 1 THEN prev.borrow_cap_usd ELSE c.l_bcu END) IS NOT DISTINCT FROM c.borrow_cap_usd
			AND (CASE WHEN c.rn = 1 THEN prev.liquidation_price ELSE c.l_liq END) IS NOT DISTINCT FROM c.liquidation_price)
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
			metadata = EXCLUDED.metadata`, changeOnlyFloor)); err != nil {
		return err
	}

	return nil
}

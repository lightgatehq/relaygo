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
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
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
	// AMM rows land in per-protocol prefixed tables (aquarius_*, soroswap_*),
	// routed by each write's registration-supplied table map (AMMTables).
	// Unlike the blend snapshot tables there is NO LAG/LATERAL change-only
	// filter for them: AMM emission is write-driven at the relay layer
	// (shapeAMMEmission keys rows to this ledger's entry writes), so every
	// staged row is already a row the chain wrote — the upserts only provide
	// re-run idempotence. Collected by BOTH write modes (collectLedger and
	// collectAMMLedger) and flushed by the shared persistAMM.
	amm map[string]*ammStage
	// Vault rows land in fxdao_vault_snapshots — the snapshot-only vault
	// family. Change-only selection is relay-side (shapeVaultEmission keys
	// rows to this ledger's vault entry writes); same write-driven contract
	// as the AMM rows, so the flush is a plain idempotence upsert.
	vaults [][]any
}

// ammStage is one AMM protocol's staged rows plus the table map they flush
// through.
type ammStage struct {
	tables     AMMGoldTables
	pools      [][]any
	components [][]any
	rewards    [][]any
	activities [][]any
}

func (v *vectorRows) ammStageFor(write AdapterLedgerWrite) *ammStage {
	if v.amm == nil {
		v.amm = map[string]*ammStage{}
	}
	stage := v.amm[write.Protocol]
	if stage == nil {
		stage = &ammStage{tables: write.AMMTables}
		v.amm[write.Protocol] = stage
	}
	return stage
}

func (v *vectorRows) collectLedger(lp LedgerPersist) {
	closeTime := lp.CloseTime.UTC()
	for _, write := range lp.Writes {
		if write.Output == nil {
			continue
		}
		protocol := write.Protocol
		v.collectAMMWrite(closeTime, write)
		for _, a := range write.Output.Activities {
			if write.AMMTables.Activities != "" {
				// Routed to the protocol's exact-name feed by collectAMMWrite.
				continue
			}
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

// collectAMMLedger collects ONLY the AMM-owned rows of one ledger — the
// reproject (row-wise) write mode's hook: its per-ledger writers cover the
// blend tables, while the per-protocol AMM tables are batch-collected here
// and flushed once by persistAMM, identically to the constructive path.
func (v *vectorRows) collectAMMLedger(lp LedgerPersist) {
	closeTime := lp.CloseTime.UTC()
	for _, write := range lp.Writes {
		if write.Output == nil {
			continue
		}
		v.collectAMMWrite(closeTime, write)
	}
}

// collectAMMWrite flattens one adapter write's AMM slices (and, when the
// write's table map names a feed table, its exact-name activity feed) into
// the protocol's staging rows, plus any vault snapshot rows. The collectors
// are protocol-parameterized: the write's registration-supplied AMMTables
// decides WHERE the rows flush, never a copied collector.
func (v *vectorRows) collectAMMWrite(closeTime time.Time, write AdapterLedgerWrite) {
	protocol := write.Protocol
	for _, vault := range write.Output.Vaults {
		v.vaults = append(v.vaults, []any{
			closeTime, vault.Address, protocol, vault.ContractID, vault.Denomination,
			vault.VaultIndexRaw, vault.CollateralRaw, vault.DebtRaw, vault.RatioRaw,
			vault.CollateralUSD, vault.DebtUSD, vault.Status, vault.LedgerSeq,
			mapJSON(vault.Metadata),
		})
	}
	if write.AMMTables == (AMMGoldTables{}) {
		return
	}
	stage := v.ammStageFor(write)
	if stage.tables.Activities != "" {
		for _, a := range write.Output.Activities {
			meta := cloneMap(a.Metadata)
			if a.Direction != "" {
				meta["direction"] = a.Direction
			}
			// The per-protocol feeds store the EXACT on-chain event name (the
			// adapter's era table keeps the vocabulary inside the table's
			// CHECK constraint) — no normalization.
			stage.activities = append(stage.activities, []any{
				a.Address, protocol, string(a.ActivityType), a.ContractID, a.AssetID,
				a.AmountRaw, a.ShareAmount, a.USDValue,
				mapJSON(meta), a.TxHash, a.LedgerSeq, a.EventIndex, a.Timestamp.UTC(),
			})
		}
	}
	for _, p := range write.Output.AMMPools {
		stage.pools = append(stage.pools, ammPoolRow(closeTime, protocol, p))
	}
	for _, c := range write.Output.AMMComponents {
		var lower, upper any
		if c.TickLower != nil {
			lower = *c.TickLower
		}
		if c.TickUpper != nil {
			upper = *c.TickUpper
		}
		stage.components = append(stage.components, []any{
			closeTime, c.Address, protocol, c.PoolContractID, c.ComponentKind, c.AssetID,
			c.AmountRaw, c.ShareAmountRaw, lower, upper, c.USDValue, c.APR,
			c.LedgerSeq, mapJSON(c.Metadata),
		})
	}
	for _, r := range write.Output.AMMRewards {
		stage.rewards = append(stage.rewards, []any{
			closeTime, r.Address, protocol, r.PoolContractID, r.RewardContract, r.RewardTokenID,
			r.RewardKind, r.AmountRaw, r.USDValue, r.LedgerSeq, mapJSON(r.Metadata),
		})
	}
}

// ammPoolRow flattens one AMMPool into the aquarius_pool_snapshots stage row.
// The reward machinery and concentrated fee-growth accumulators ride the
// output's Metadata (the relay's AMM emission lifts them off the folded pool
// state; the neutral AMMPool shape does not carry them as fields); they are
// read back out here into their dedicated columns. The tokens column mirrors
// the frozen DDL's ordered-array shape:
// [{"asset_id": ..., "reserve_raw": ...}, ...] in on-chain token order.
// An unwritten reserve (a concentrated pool before its first deposit has no
// Reserve0/Reserve1 key) is JSON null — absent is not zero, and "" is not a
// decimal string. relay.rs renders the same entry identically.
func ammPoolRow(closeTime time.Time, protocol string, p bindings.AMMPool) []any {
	tokensJSON := ammTokensJSON(p.Tokens)

	meta := p.Metadata
	get := func(key string) string { return meta[key] }

	// Concentrated frame columns hold values only for concentrated pools —
	// the zero int is a real tick there, but for share-based types the whole
	// frame is absent (SQL NULL).
	var tickSpacing, currentTick any
	if p.PoolType == "concentrated" {
		tickSpacing = p.TickSpacing
		currentTick = p.CurrentTick
	}

	return []any{
		closeTime, protocol, p.ContractID, p.RouterContract, p.PoolHash, p.WasmHash, p.PoolType,
		string(tokensJSON), p.TotalSharesRaw, p.FeeFractionRaw, p.ProtocolFeeFractionRaw,
		p.AmplificationRaw, tickSpacing, p.SqrtPriceX96, currentTick, p.ActiveLiquidityRaw,
		get("fee_growth_global_0_x128"), get("fee_growth_global_1_x128"), get("reward_tps"),
		get("reward_expired_at"), get("reward_accumulated"), get("reward_last_time"),
		get("working_supply"), get("reward_token"),
		p.LedgerSeq, mapJSON(meta),
	}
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

// persistAMM flushes every protocol's staged AMM rows (and the vault family)
// — the shared write half for BOTH gold write modes (the constructive path
// calls it from persistVectorized's caller, the reproject path directly after
// its per-ledger loop). Each protocol's rows flush into the tables its
// registration's table map names; the SQL frame is shared, so a new AMM
// protocol never copies a collector or a flush. Plain upserts on each table's
// dedupe key: row selection is write-driven upstream, so the conflict
// handling only makes re-runs idempotent. NOTE: the reproject orphan-sweep
// does not cover the AMM/vault tables yet — a corrected reprojection over a
// previously folded range should start from a fresh gold DB until it does.
func persistAMM(ctx context.Context, tx pgx.Tx, v *vectorRows) error {
	protocols := make([]string, 0, len(v.amm))
	for protocol := range v.amm {
		protocols = append(protocols, protocol)
	}
	sort.Strings(protocols)
	for i, protocol := range protocols {
		if err := persistAMMProtocol(ctx, tx, v.amm[protocol], i); err != nil {
			return fmt.Errorf("persist amm %s: %w", protocol, err)
		}
	}
	return persistVaults(ctx, tx, v.vaults)
}

// persistAMMProtocol flushes one protocol's staged rows through its table
// map. stageOrd keeps the per-transaction TEMP staging table names unique
// when several AMM protocols flush in one batch.
func persistAMMProtocol(ctx context.Context, tx pgx.Tx, stage *ammStage, stageOrd int) error {
	withOrd := func(rows [][]any) [][]any {
		out := make([][]any, len(rows))
		for i, r := range rows {
			out[i] = append(append(make([]any, 0, len(r)+1), r...), int64(i))
		}
		return out
	}
	tables := stage.tables
	stageName := func(kind string) string { return fmt.Sprintf("_stage_amm_%s_%d", kind, stageOrd) }

	// Pool snapshots: one row per pool-instance write ledger. The staging
	// frame is the wide (concentrated) column set for every protocol; the
	// INSERT selects the frozen DDL's columns — the wide reward/tick frame
	// for concentrated-capable protocols, the narrow constant-product frame
	// otherwise.
	poolStage := stageName("pools")
	poolInsert := fmt.Sprintf(`
		INSERT INTO %[1]s (
			time, protocol, contract, router_contract, pool_hash, wasm_hash, pool_type, tokens,
			total_shares, fee_fraction, protocol_fee_fraction, amplification, tick_spacing,
			sqrt_price_x96, current_tick, active_liquidity, fee_growth_global_0_x128,
			fee_growth_global_1_x128, reward_tps, reward_expired_at, reward_accumulated,
			reward_last_time, working_supply, reward_token, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, contract)
			ts, protocol, contract, NULLIF(router_contract,''), NULLIF(pool_hash,''), NULLIF(wasm_hash,''), pool_type,
			tokens::jsonb, NULLIF(total_shares,'')::numeric, NULLIF(fee_fraction,'')::numeric,
			NULLIF(protocol_fee_fraction,'')::numeric, NULLIF(amplification,'')::numeric, tick_spacing,
			NULLIF(sqrt_price_x96,'')::numeric, current_tick, NULLIF(active_liquidity,'')::numeric,
			NULLIF(fee_growth_0,'')::numeric, NULLIF(fee_growth_1,'')::numeric,
			NULLIF(reward_tps,'')::numeric, NULLIF(reward_expired_at,'')::numeric,
			NULLIF(reward_accumulated,'')::numeric, NULLIF(reward_last_time,'')::numeric,
			NULLIF(working_supply,'')::numeric, NULLIF(reward_token,''), ledger, metadata::jsonb
		FROM %[2]s
		ORDER BY ts, ledger, contract, ord DESC
		ON CONFLICT (time, ledger, contract) DO UPDATE SET
			router_contract = EXCLUDED.router_contract,
			pool_hash = EXCLUDED.pool_hash,
			wasm_hash = EXCLUDED.wasm_hash,
			pool_type = EXCLUDED.pool_type,
			tokens = EXCLUDED.tokens,
			total_shares = EXCLUDED.total_shares,
			fee_fraction = EXCLUDED.fee_fraction,
			protocol_fee_fraction = EXCLUDED.protocol_fee_fraction,
			amplification = EXCLUDED.amplification,
			tick_spacing = EXCLUDED.tick_spacing,
			sqrt_price_x96 = EXCLUDED.sqrt_price_x96,
			current_tick = EXCLUDED.current_tick,
			active_liquidity = EXCLUDED.active_liquidity,
			fee_growth_global_0_x128 = EXCLUDED.fee_growth_global_0_x128,
			fee_growth_global_1_x128 = EXCLUDED.fee_growth_global_1_x128,
			reward_tps = EXCLUDED.reward_tps,
			reward_expired_at = EXCLUDED.reward_expired_at,
			reward_accumulated = EXCLUDED.reward_accumulated,
			reward_last_time = EXCLUDED.reward_last_time,
			working_supply = EXCLUDED.working_supply,
			reward_token = EXCLUDED.reward_token,
			metadata = EXCLUDED.metadata`, tables.PoolSnapshots, poolStage)
	if !tables.ConcentratedFrame {
		poolInsert = fmt.Sprintf(`
		INSERT INTO %[1]s (
			time, protocol, contract, router_contract, pool_hash, wasm_hash, pool_type, tokens,
			total_shares, fee_fraction, protocol_fee_fraction, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, contract)
			ts, protocol, contract, NULLIF(router_contract,''), NULLIF(pool_hash,''), NULLIF(wasm_hash,''), pool_type,
			tokens::jsonb, NULLIF(total_shares,'')::numeric, NULLIF(fee_fraction,'')::numeric,
			NULLIF(protocol_fee_fraction,'')::numeric, ledger, metadata::jsonb
		FROM %[2]s
		ORDER BY ts, ledger, contract, ord DESC
		ON CONFLICT (time, ledger, contract) DO UPDATE SET
			router_contract = EXCLUDED.router_contract,
			pool_hash = EXCLUDED.pool_hash,
			wasm_hash = EXCLUDED.wasm_hash,
			pool_type = EXCLUDED.pool_type,
			tokens = EXCLUDED.tokens,
			total_shares = EXCLUDED.total_shares,
			fee_fraction = EXCLUDED.fee_fraction,
			protocol_fee_fraction = EXCLUDED.protocol_fee_fraction,
			metadata = EXCLUDED.metadata`, tables.PoolSnapshots, poolStage)
	}
	if err := stageAndInsert(ctx, tx, poolStage, fmt.Sprintf(`
		CREATE TEMP TABLE %s (
			ts TIMESTAMPTZ, protocol TEXT, contract TEXT, router_contract TEXT, pool_hash TEXT,
			wasm_hash TEXT, pool_type TEXT, tokens TEXT, total_shares TEXT, fee_fraction TEXT,
			protocol_fee_fraction TEXT, amplification TEXT, tick_spacing INT, sqrt_price_x96 TEXT,
			current_tick INT, active_liquidity TEXT, fee_growth_0 TEXT, fee_growth_1 TEXT,
			reward_tps TEXT, reward_expired_at TEXT, reward_accumulated TEXT, reward_last_time TEXT,
			working_supply TEXT, reward_token TEXT, ledger BIGINT, metadata TEXT, ord BIGINT
		) ON COMMIT DROP`, poolStage),
		[]string{"ts", "protocol", "contract", "router_contract", "pool_hash", "wasm_hash", "pool_type", "tokens", "total_shares", "fee_fraction", "protocol_fee_fraction", "amplification", "tick_spacing", "sqrt_price_x96", "current_tick", "active_liquidity", "fee_growth_0", "fee_growth_1", "reward_tps", "reward_expired_at", "reward_accumulated", "reward_last_time", "working_supply", "reward_token", "ledger", "metadata", "ord"},
		withOrd(stage.pools), poolInsert); err != nil {
		return err
	}

	// Position snapshots: one row per dirty position COMPONENT. In the
	// concentrated frame the dedupe identity carries COALESCEd tick bounds so
	// distinct range positions of one owner in one pool stay distinct rows;
	// share-only protocols have no tick columns at all.
	componentStage := stageName("components")
	componentInsert := fmt.Sprintf(`
		INSERT INTO %[1]s (
			time, address, protocol, contract, component_kind, asset_id, amount, share_amount,
			tick_lower, tick_upper, usd_value, apr, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, address, contract, component_kind, asset_id, COALESCE(tick_lower, 0), COALESCE(tick_upper, 0))
			ts, address, protocol, contract, component_kind, asset_id,
			NULLIF(amount,'')::numeric, NULLIF(share_amount,'')::numeric,
			tick_lower, tick_upper, NULLIF(usd_value,'')::numeric, NULLIF(apr,'')::numeric,
			ledger, metadata::jsonb
		FROM %[2]s
		ORDER BY ts, ledger, address, contract, component_kind, asset_id, COALESCE(tick_lower, 0), COALESCE(tick_upper, 0), ord DESC
		ON CONFLICT (time, ledger, address, contract, component_kind, asset_id, COALESCE(tick_lower, 0), COALESCE(tick_upper, 0)) DO UPDATE SET
			amount = EXCLUDED.amount,
			share_amount = EXCLUDED.share_amount,
			usd_value = EXCLUDED.usd_value,
			apr = EXCLUDED.apr,
			metadata = EXCLUDED.metadata`, tables.PositionSnapshots, componentStage)
	if !tables.ConcentratedFrame {
		componentInsert = fmt.Sprintf(`
		INSERT INTO %[1]s (
			time, address, protocol, contract, component_kind, asset_id, amount, share_amount,
			usd_value, apr, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, address, contract, component_kind, asset_id)
			ts, address, protocol, contract, component_kind, asset_id,
			NULLIF(amount,'')::numeric, NULLIF(share_amount,'')::numeric,
			NULLIF(usd_value,'')::numeric, NULLIF(apr,'')::numeric,
			ledger, metadata::jsonb
		FROM %[2]s
		ORDER BY ts, ledger, address, contract, component_kind, asset_id, ord DESC
		ON CONFLICT (time, ledger, address, contract, component_kind, asset_id) DO UPDATE SET
			amount = EXCLUDED.amount,
			share_amount = EXCLUDED.share_amount,
			usd_value = EXCLUDED.usd_value,
			apr = EXCLUDED.apr,
			metadata = EXCLUDED.metadata`, tables.PositionSnapshots, componentStage)
	}
	if err := stageAndInsert(ctx, tx, componentStage, fmt.Sprintf(`
		CREATE TEMP TABLE %s (
			ts TIMESTAMPTZ, address TEXT, protocol TEXT, contract TEXT, component_kind TEXT,
			asset_id TEXT, amount TEXT, share_amount TEXT, tick_lower INT, tick_upper INT,
			usd_value TEXT, apr TEXT, ledger BIGINT, metadata TEXT, ord BIGINT
		) ON COMMIT DROP`, componentStage),
		[]string{"ts", "address", "protocol", "contract", "component_kind", "asset_id", "amount", "share_amount", "tick_lower", "tick_upper", "usd_value", "apr", "ledger", "metadata", "ord"},
		withOrd(stage.components), componentInsert); err != nil {
		return err
	}

	// Reward snapshots: one row per reward checkpoint write. Only protocols
	// with reward machinery declare the table.
	if tables.RewardSnapshots != "" {
		rewardStage := stageName("rewards")
		if err := stageAndInsert(ctx, tx, rewardStage, fmt.Sprintf(`
		CREATE TEMP TABLE %s (
			ts TIMESTAMPTZ, address TEXT, protocol TEXT, contract TEXT, reward_contract TEXT,
			reward_token TEXT, reward_kind TEXT, amount TEXT, usd_value TEXT, ledger BIGINT,
			metadata TEXT, ord BIGINT
		) ON COMMIT DROP`, rewardStage),
			[]string{"ts", "address", "protocol", "contract", "reward_contract", "reward_token", "reward_kind", "amount", "usd_value", "ledger", "metadata", "ord"},
			withOrd(stage.rewards), fmt.Sprintf(`
		INSERT INTO %[1]s (
			time, address, protocol, contract, reward_contract, reward_token, reward_kind,
			amount, usd_value, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, address, contract, reward_token, reward_kind)
			ts, address, protocol, contract, NULLIF(reward_contract,''), reward_token, reward_kind,
			NULLIF(amount,'')::numeric, NULLIF(usd_value,'')::numeric, ledger, metadata::jsonb
		FROM %[2]s
		ORDER BY ts, ledger, address, contract, reward_token, reward_kind, ord DESC
		ON CONFLICT (time, ledger, address, contract, reward_token, reward_kind) DO UPDATE SET
			reward_contract = EXCLUDED.reward_contract,
			amount = EXCLUDED.amount,
			usd_value = EXCLUDED.usd_value,
			metadata = EXCLUDED.metadata`, tables.RewardSnapshots, rewardStage)); err != nil {
			return err
		}
	}

	// Activities: the exact-name activity feed, upsert per
	// (tx_hash, event_index, timestamp) like the blend feed.
	if tables.Activities != "" {
		activityStage := stageName("activities")
		if err := stageAndInsert(ctx, tx, activityStage, fmt.Sprintf(`
		CREATE TEMP TABLE %s (
			address TEXT, protocol TEXT, activity_type TEXT, contract TEXT, asset_id TEXT,
			amount TEXT, share_amount TEXT, usd_value TEXT, metadata TEXT, tx_hash TEXT,
			ledger BIGINT, event_index INT, ts TIMESTAMPTZ, ord BIGINT
		) ON COMMIT DROP`, activityStage),
			[]string{"address", "protocol", "activity_type", "contract", "asset_id", "amount", "share_amount", "usd_value", "metadata", "tx_hash", "ledger", "event_index", "ts", "ord"},
			withOrd(stage.activities), fmt.Sprintf(`
		INSERT INTO %[1]s (
			address, protocol, activity_type, contract, asset_id, amount, share_amount,
			usd_value, metadata, tx_hash, ledger, event_index, timestamp
		)
		SELECT DISTINCT ON (tx_hash, event_index, ts)
			address, protocol, activity_type, contract, NULLIF(asset_id,''),
			NULLIF(amount,'')::numeric, NULLIF(share_amount,'')::numeric, NULLIF(usd_value,'')::numeric,
			metadata::jsonb, tx_hash, ledger, event_index, ts
		FROM %[2]s
		ORDER BY tx_hash, event_index, ts, ord DESC
		ON CONFLICT (tx_hash, event_index, timestamp) DO UPDATE SET
			address = EXCLUDED.address,
			protocol = EXCLUDED.protocol,
			activity_type = EXCLUDED.activity_type,
			contract = EXCLUDED.contract,
			asset_id = EXCLUDED.asset_id,
			amount = EXCLUDED.amount,
			share_amount = EXCLUDED.share_amount,
			usd_value = EXCLUDED.usd_value,
			metadata = EXCLUDED.metadata,
			ledger = EXCLUDED.ledger`, tables.Activities, activityStage)); err != nil {
			return err
		}
	}

	return nil
}

// persistVaults flushes the vault snapshot family (fxdao_vault_snapshots) —
// change-only rows shaped relay-side (shapeVaultEmission), upserted on the
// frozen dedupe key for re-run idempotence. A closed vault's terminal row
// carries absent amounts (NULL, never zero); fxdao_vaults_current is a
// DISTINCT-ON view over this history, never a second write path.
func persistVaults(ctx context.Context, tx pgx.Tx, rows [][]any) error {
	withOrd := func(in [][]any) [][]any {
		out := make([][]any, len(in))
		for i, r := range in {
			out[i] = append(append(make([]any, 0, len(r)+1), r...), int64(i))
		}
		return out
	}
	return stageAndInsert(ctx, tx, "_stage_vaults", `
		CREATE TEMP TABLE _stage_vaults (
			ts TIMESTAMPTZ, address TEXT, protocol TEXT, contract TEXT, denomination TEXT,
			vault_index TEXT, collateral TEXT, debt TEXT, ratio TEXT, collateral_usd TEXT,
			debt_usd TEXT, status TEXT, ledger BIGINT, metadata TEXT, ord BIGINT
		) ON COMMIT DROP`,
		[]string{"ts", "address", "protocol", "contract", "denomination", "vault_index", "collateral", "debt", "ratio", "collateral_usd", "debt_usd", "status", "ledger", "metadata", "ord"},
		withOrd(rows), `
		INSERT INTO fxdao_vault_snapshots (
			time, address, protocol, contract, denomination, vault_index, collateral, debt,
			ratio, collateral_usd, debt_usd, status, ledger, metadata
		)
		SELECT DISTINCT ON (ts, ledger, address, contract, denomination)
			ts, address, protocol, contract, denomination,
			NULLIF(vault_index,'')::numeric, NULLIF(collateral,'')::numeric, NULLIF(debt,'')::numeric,
			NULLIF(ratio,'')::numeric, NULLIF(collateral_usd,'')::numeric, NULLIF(debt_usd,'')::numeric,
			status, ledger, metadata::jsonb
		FROM _stage_vaults
		ORDER BY ts, ledger, address, contract, denomination, ord DESC
		ON CONFLICT (time, ledger, address, contract, denomination) DO UPDATE SET
			vault_index = EXCLUDED.vault_index,
			collateral = EXCLUDED.collateral,
			debt = EXCLUDED.debt,
			ratio = EXCLUDED.ratio,
			collateral_usd = EXCLUDED.collateral_usd,
			debt_usd = EXCLUDED.debt_usd,
			status = EXCLUDED.status,
			metadata = EXCLUDED.metadata`)
}

// ammTokensJSON renders the tokens column: reserve_raw is the decimal string,
// or null when the adapter observed no reserve.
func ammTokensJSON(ts []bindings.AMMTokenReserve) []byte {
	tokens := make([]map[string]any, 0, len(ts))
	for _, t := range ts {
		var reserve any
		if t.ReserveRaw != "" {
			reserve = t.ReserveRaw
		}
		tokens = append(tokens, map[string]any{"asset_id": t.AssetID, "reserve_raw": reserve})
	}
	out, _ := json.Marshal(tokens)
	return out
}

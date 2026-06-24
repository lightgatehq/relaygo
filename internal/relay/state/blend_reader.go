package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"sync"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stellar/go-stellar-sdk/strkey"
)

type BlendStateReader interface {
	ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error)
	ReadLedgerStateForEvents(ctx context.Context, ledgerSeq int64, events []contractsv1.RawEventEnvelope) (*contractsv1.LedgerState, error)
}

type BlendFixtureStateReader struct {
	reader *blendDBStateReader
}

type BlendSnapshotStateReader struct {
	reader *blendDBStateReader
}

type blendDBStateReader struct {
	pool              *pgxpool.Pool
	ttl               time.Duration
	table             string
	syncPipeline      string
	requireCheckpoint bool
	mu                sync.Mutex
	cache             map[int64]cacheEntry
}

type cacheEntry struct {
	state    *contractsv1.LedgerState
	cachedAt time.Time
}

var scopedAddressRE = regexp.MustCompile(`[GC][A-Z2-7]{55}`)

type CoverageUnavailableError struct {
	Table     string
	LedgerSeq int64
}

func (e *CoverageUnavailableError) Error() string {
	return fmt.Sprintf("blend state coverage unavailable in %s at or before ledger %d", e.Table, e.LedgerSeq)
}

func IsCoverageUnavailable(err error) bool {
	var target *CoverageUnavailableError
	return errors.As(err, &target)
}

func NewBlendFixtureStateReader(pool *pgxpool.Pool, ttl time.Duration) *BlendFixtureStateReader {
	return &BlendFixtureStateReader{
		reader: newBlendDBStateReader(pool, ttl, "relay_blend_state_fixtures"),
	}
}

func NewBlendSnapshotStateReader(pool *pgxpool.Pool, ttl time.Duration, syncPipeline string) *BlendSnapshotStateReader {
	return &BlendSnapshotStateReader{
		reader: newBlendDBStateReader(pool, ttl, "relay_blend_state_snapshots", syncPipeline),
	}
}

func newBlendDBStateReader(pool *pgxpool.Pool, ttl time.Duration, table string, syncPipeline ...string) *blendDBStateReader {
	pipeline := ""
	if len(syncPipeline) > 0 {
		pipeline = syncPipeline[0]
	}
	return &blendDBStateReader{
		pool:              pool,
		ttl:               ttl,
		table:             table,
		syncPipeline:      pipeline,
		requireCheckpoint: table == "relay_blend_state_snapshots" && pipeline != "",
		cache:             map[int64]cacheEntry{},
	}
}

func (r *BlendFixtureStateReader) ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	return r.reader.readLedgerState(ctx, ledgerSeq)
}

func (r *BlendFixtureStateReader) ReadLedgerStateForEvents(ctx context.Context, ledgerSeq int64, _ []contractsv1.RawEventEnvelope) (*contractsv1.LedgerState, error) {
	return r.ReadLedgerState(ctx, ledgerSeq)
}

func (r *BlendSnapshotStateReader) ReadLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	return r.reader.readLedgerState(ctx, ledgerSeq)
}

func (r *BlendSnapshotStateReader) ReadLedgerStateForEvents(ctx context.Context, ledgerSeq int64, events []contractsv1.RawEventEnvelope) (*contractsv1.LedgerState, error) {
	return r.reader.readScopedLedgerState(ctx, ledgerSeq, events)
}

func (r *blendDBStateReader) readLedgerState(ctx context.Context, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	if err := r.requireLedgerCheckpoint(ctx, ledgerSeq); err != nil {
		return nil, err
	}

	r.mu.Lock()
	if cached, ok := r.cache[ledgerSeq]; ok && time.Since(cached.cachedAt) <= r.ttl {
		r.mu.Unlock()
		return cached.state, nil
	}
	r.mu.Unlock()

	var snapshotLedger int64
	var raw json.RawMessage
	query := fmt.Sprintf(`
		SELECT ledger_seq, state_json
		FROM %s
		WHERE ledger_seq <= $1
		ORDER BY ledger_seq DESC
		LIMIT 1
	`, r.table)
	err := r.pool.QueryRow(ctx, query, ledgerSeq).Scan(&snapshotLedger, &raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, &CoverageUnavailableError{
				Table:     r.table,
				LedgerSeq: ledgerSeq,
			}
		}
		return nil, fmt.Errorf("read blend state from %s at or before ledger %d: %w", r.table, ledgerSeq, err)
	}
	if r.requireCheckpoint && snapshotLedger < ledgerSeq {
		return nil, &CoverageUnavailableError{
			Table:     r.table,
			LedgerSeq: ledgerSeq,
		}
	}

	var state contractsv1.LedgerState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("decode blend state from %s: %w", r.table, err)
	}

	r.mu.Lock()
	r.cache[ledgerSeq] = cacheEntry{
		state:    &state,
		cachedAt: time.Now().UTC(),
	}
	r.mu.Unlock()

	return &state, nil
}

func (r *blendDBStateReader) readScopedLedgerState(ctx context.Context, ledgerSeq int64, events []contractsv1.RawEventEnvelope) (*contractsv1.LedgerState, error) {
	if r.table != "relay_blend_state_snapshots" {
		return r.readLedgerState(ctx, ledgerSeq)
	}
	if err := r.requireLedgerCheckpoint(ctx, ledgerSeq); err != nil {
		return nil, err
	}
	scope := scopedBlendEvents(events)
	if len(scope.addresses) == 0 && len(scope.contracts) == 0 {
		return &contractsv1.LedgerState{}, nil
	}

	poolIDs := map[string]struct{}{}
	for contractID := range scope.contracts {
		if isPool, err := r.contractIsTypedPool(ctx, contractID); err != nil {
			return nil, err
		} else if isPool {
			poolIDs[contractID] = struct{}{}
		}
		discoveredPools, err := r.poolsForDiscoveredContract(ctx, contractID)
		if err != nil {
			return nil, err
		}
		for _, poolID := range discoveredPools {
			poolIDs[poolID] = struct{}{}
		}
	}

	users, err := r.readUserPositions(ctx, mapKeys(scope.addresses))
	if err != nil {
		return nil, err
	}
	for _, user := range users {
		poolIDs[user.PoolContractID] = struct{}{}
	}
	backstops, err := r.readBackstopPositions(ctx, mapKeys(scope.addresses))
	if err != nil {
		return nil, err
	}
	for _, backstop := range backstops {
		poolIDs[backstop.PoolContractID] = struct{}{}
	}

	pools, err := r.readPools(ctx, mapKeys(poolIDs))
	if err != nil {
		return nil, err
	}
	reserves, err := r.readReserves(ctx, mapKeys(poolIDs))
	if err != nil {
		return nil, err
	}
	byPool := map[string][]contractsv1.ReserveState{}
	for _, reserve := range reserves {
		byPool[reserve.poolContractID] = append(byPool[reserve.poolContractID], reserve.reserve)
	}
	for i := range pools {
		pools[i].Reserves = byPool[pools[i].ContractID]
		sort.Slice(pools[i].Reserves, func(a, b int) bool {
			if pools[i].Reserves[a].ReserveIndex != pools[i].Reserves[b].ReserveIndex {
				return pools[i].Reserves[a].ReserveIndex < pools[i].Reserves[b].ReserveIndex
			}
			return pools[i].Reserves[a].AssetID < pools[i].Reserves[b].AssetID
		})
	}
	sort.Slice(pools, func(i, j int) bool { return pools[i].ContractID < pools[j].ContractID })
	sort.Slice(users, func(i, j int) bool {
		if users[i].Address != users[j].Address {
			return users[i].Address < users[j].Address
		}
		if users[i].PoolContractID != users[j].PoolContractID {
			return users[i].PoolContractID < users[j].PoolContractID
		}
		if users[i].AssetID != users[j].AssetID {
			return users[i].AssetID < users[j].AssetID
		}
		return users[i].PositionType < users[j].PositionType
	})
	sort.Slice(backstops, func(i, j int) bool {
		if backstops[i].Address != backstops[j].Address {
			return backstops[i].Address < backstops[j].Address
		}
		return backstops[i].PoolContractID < backstops[j].PoolContractID
	})
	return &contractsv1.LedgerState{Pools: pools, Users: users, Backstops: backstops}, nil
}

func (r *blendDBStateReader) requireLedgerCheckpoint(ctx context.Context, ledgerSeq int64) error {
	if !r.requireCheckpoint {
		return nil
	}
	var checkpoint int64
	err := r.pool.QueryRow(ctx, `
		SELECT last_ledger
		FROM relay_blend_state_sync_checkpoints
		WHERE pipeline = $1
	`, r.syncPipeline).Scan(&checkpoint)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return &CoverageUnavailableError{
				Table:     "relay_blend_state_sync_checkpoints",
				LedgerSeq: ledgerSeq,
			}
		}
		return fmt.Errorf("read blend state-sync checkpoint %s: %w", r.syncPipeline, err)
	}
	if checkpoint < ledgerSeq {
		return &CoverageUnavailableError{
			Table:     "relay_blend_state_sync_checkpoints",
			LedgerSeq: ledgerSeq,
		}
	}
	return nil
}

type scopedEventSet struct {
	addresses map[string]struct{}
	contracts map[string]struct{}
}

func scopedBlendEvents(events []contractsv1.RawEventEnvelope) scopedEventSet {
	out := scopedEventSet{addresses: map[string]struct{}{}, contracts: map[string]struct{}{}}
	for _, evt := range events {
		if strkey.IsValidContractAddress(evt.ContractID) {
			out.contracts[evt.ContractID] = struct{}{}
		}
		for _, value := range scopedAddressRE.FindAllString(evt.Topic+" "+string(evt.RawEvent), -1) {
			if strkey.IsValidEd25519PublicKey(value) {
				out.addresses[value] = struct{}{}
			} else if strkey.IsValidContractAddress(value) {
				out.contracts[value] = struct{}{}
			}
		}
	}
	return out
}

func (r *blendDBStateReader) contractIsTypedPool(ctx context.Context, contractID string) (bool, error) {
	if contractID == "" {
		return false, nil
	}
	var found bool
	err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM relay_blend_typed_pools WHERE contract_id = $1)`, contractID).Scan(&found)
	return found, err
}

func (r *blendDBStateReader) poolsForDiscoveredContract(ctx context.Context, contractID string) ([]string, error) {
	if contractID == "" {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT metadata->>'pool_contract'
		FROM relay_blend_discovered_contracts
		WHERE contract_id = $1
		  AND live = true
		  AND COALESCE(metadata->>'pool_contract', '') <> ''
	`, contractID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0, 1)
	for rows.Next() {
		var poolID string
		if err := rows.Scan(&poolID); err == nil && poolID != "" {
			out = append(out, poolID)
		}
	}
	return out, rows.Err()
}

func (r *blendDBStateReader) readPools(ctx context.Context, poolIDs []string) ([]contractsv1.PoolState, error) {
	if len(poolIDs) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT state_json
		FROM relay_blend_typed_pools
		WHERE contract_id = ANY($1::text[])
	`, poolIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contractsv1.PoolState, 0, len(poolIDs))
	for rows.Next() {
		var raw json.RawMessage
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var pool contractsv1.PoolState
		if err := json.Unmarshal(raw, &pool); err != nil {
			return nil, fmt.Errorf("decode typed Blend pool: %w", err)
		}
		out = append(out, pool)
	}
	return out, rows.Err()
}

type scopedReserve struct {
	poolContractID string
	reserve        contractsv1.ReserveState
}

func (r *blendDBStateReader) readReserves(ctx context.Context, poolIDs []string) ([]scopedReserve, error) {
	if len(poolIDs) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT pool_contract_id, state_json
		FROM relay_blend_typed_reserves
		WHERE pool_contract_id = ANY($1::text[])
	`, poolIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]scopedReserve, 0)
	for rows.Next() {
		var row scopedReserve
		var raw json.RawMessage
		if err := rows.Scan(&row.poolContractID, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &row.reserve); err != nil {
			return nil, fmt.Errorf("decode typed Blend reserve: %w", err)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *blendDBStateReader) readUserPositions(ctx context.Context, addresses []string) ([]contractsv1.UserReservePosition, error) {
	if len(addresses) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT state_json
		FROM relay_blend_typed_user_positions
		WHERE address = ANY($1::text[])
	`, addresses)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contractsv1.UserReservePosition, 0)
	for rows.Next() {
		var raw json.RawMessage
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var pos contractsv1.UserReservePosition
		if err := json.Unmarshal(raw, &pos); err != nil {
			return nil, fmt.Errorf("decode typed Blend user position: %w", err)
		}
		out = append(out, pos)
	}
	return out, rows.Err()
}

func (r *blendDBStateReader) readBackstopPositions(ctx context.Context, addresses []string) ([]contractsv1.BackstopPosition, error) {
	if len(addresses) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT state_json
		FROM relay_blend_typed_backstop_positions
		WHERE address = ANY($1::text[])
	`, addresses)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]contractsv1.BackstopPosition, 0)
	for rows.Next() {
		var raw json.RawMessage
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var pos contractsv1.BackstopPosition
		if err := json.Unmarshal(raw, &pos); err != nil {
			return nil, fmt.Errorf("decode typed Blend backstop position: %w", err)
		}
		out = append(out, pos)
	}
	return out, rows.Err()
}

func mapKeys(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		if value != "" {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

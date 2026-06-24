package blendstate

import (
	"encoding/json"
	"sort"
	"strings"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/stellar/go-stellar-sdk/xdr"
)

type TypedMirror struct {
	pools         map[string]*poolBuilder
	positionXDR   map[string]pendingUserPositions
	backstopPools map[string]backstopPoolBalance
	backstopUsers map[string]backstopUserBalance
}

type TypedLedgerStateChanges struct {
	Pools                  []contractsv1.PoolState
	Reserves               []TypedReserveState
	UserPositions          []TypedUserPositions
	BackstopPools          []TypedBackstopPoolState
	BackstopPositions      []contractsv1.BackstopPosition
	DeleteReserves         []TypedReserveKey
	DeleteUserPositions    []TypedUserKey
	DeleteBackstopPools    []string
	DeleteBackstopPosition []TypedBackstopKey
	Deltas                 []TypedStateDelta
}

type TypedReserveState struct {
	PoolContractID string
	Reserve        contractsv1.ReserveState
}

type TypedUserPositions struct {
	Address        string
	PoolContractID string
	Positions      []contractsv1.UserReservePosition
}

type TypedBackstopPoolState struct {
	PoolContractID string
	SharesRaw      string
	TokensRaw      string
	Q4WRaw         string
}

type TypedReserveKey struct {
	PoolContractID string
	AssetID        string
}

type TypedUserKey struct {
	Address        string
	PoolContractID string
}

type TypedBackstopKey struct {
	Address        string
	PoolContractID string
}

type TypedStateDelta struct {
	LedgerSeq  int64
	EntityType string
	EntityKey  string
	Live       bool
	StateJSON  json.RawMessage
}

func NewTypedMirror() *TypedMirror {
	return &TypedMirror{
		pools:         map[string]*poolBuilder{},
		positionXDR:   map[string]pendingUserPositions{},
		backstopPools: map[string]backstopPoolBalance{},
		backstopUsers: map[string]backstopUserBalance{},
	}
}

func (m *TypedMirror) Apply(changes []ContractDataChange, ledgerSeq int64) TypedLedgerStateChanges {
	var out TypedLedgerStateChanges
	for _, change := range changes {
		m.applyOne(change, ledgerSeq, &out)
	}
	sortTypedChanges(&out)
	return out
}

func (m *TypedMirror) BuildLedgerState() contractsv1.LedgerState {
	pools := make([]contractsv1.PoolState, 0, len(m.pools))
	users := make([]contractsv1.UserReservePosition, 0)
	backstops := make([]contractsv1.BackstopPosition, 0, len(m.backstopUsers))

	for _, pool := range m.pools {
		finalizePoolReserves(pool)
		pools = append(pools, pool.state)
	}
	for _, pending := range m.positionXDR {
		pool := m.pools[pending.poolContract]
		if pool == nil {
			continue
		}
		finalizePoolReserves(pool)
		users = append(users, buildUserPositionsForPending(pool, pending)...)
	}
	for _, userBalance := range m.backstopUsers {
		backstops = append(backstops, m.backstopPosition(userBalance))
	}

	sortLedgerState(pools, users, backstops)
	return contractsv1.LedgerState{Pools: pools, Users: users, Backstops: backstops}
}

func (m *TypedMirror) applyOne(change ContractDataChange, ledgerSeq int64, out *TypedLedgerStateChanges) {
	key, ok := decodeScValBase64(change.KeyXDR)
	if !ok {
		return
	}

	if change.ValueXDR == nil || !change.Live {
		m.applyDelete(change, key, ledgerSeq, out)
		return
	}
	value, ok := decodeScValBase64(*change.ValueXDR)
	if !ok {
		return
	}

	if wasmHash, ok := contractInstanceWasmHash(value); ok {
		pool := ensurePool(m.pools, change.ContractID)
		pool.state.WasmHash = wasmHash
		out.Pools = append(out.Pools, pool.state)
		out.addDelta(ledgerSeq, "pool", change.ContractID, true, pool.state)
		return
	}

	if sym, ok := scSymbol(key); ok {
		pool := ensurePool(m.pools, change.ContractID)
		switch sym {
		case "Config":
			if !isPoolConfig(value) {
				return
			}
			applyPoolConfig(pool, value)
			out.Pools = append(out.Pools, pool.state)
			out.addDelta(ledgerSeq, "pool", change.ContractID, true, pool.state)
		case "Backstop":
			if address, ok := scAddress(value); ok {
				pool.state.BackstopContract = address
				out.Pools = append(out.Pools, pool.state)
				out.addDelta(ledgerSeq, "pool", change.ContractID, true, pool.state)
			}
		case "ResList":
			pool.reserveList = nil
			applyReserveList(pool, value)
			finalizePoolReserves(pool)
			out.Pools = append(out.Pools, pool.state)
			out.addDelta(ledgerSeq, "pool", change.ContractID, true, pool.state)
			m.appendPoolReserves(change.ContractID, out, ledgerSeq)
			m.appendPoolUsers(change.ContractID, out, ledgerSeq)
		}
		return
	}

	variant, args, ok := scVariant(key)
	if !ok {
		return
	}
	switch variant {
	case "ResConfig":
		asset, ok := variantAddress(args)
		if !ok {
			return
		}
		pool := ensurePool(m.pools, change.ContractID)
		applyReserveConfig(ensureReserve(pool, asset), value)
		finalizePoolReserves(pool)
		out.Reserves = append(out.Reserves, TypedReserveState{PoolContractID: change.ContractID, Reserve: pool.reserves[asset].state})
		out.addDelta(ledgerSeq, "reserve", typedReserveEntityKey(change.ContractID, asset), true, pool.reserves[asset].state)
		m.appendPoolUsers(change.ContractID, out, ledgerSeq)
	case "ResData":
		asset, ok := variantAddress(args)
		if !ok {
			return
		}
		pool := ensurePool(m.pools, change.ContractID)
		applyReserveData(ensureReserve(pool, asset), value)
		finalizePoolReserves(pool)
		out.Reserves = append(out.Reserves, TypedReserveState{PoolContractID: change.ContractID, Reserve: pool.reserves[asset].state})
		out.addDelta(ledgerSeq, "reserve", typedReserveEntityKey(change.ContractID, asset), true, pool.reserves[asset].state)
	case "Positions":
		user, ok := variantAddress(args)
		if !ok {
			return
		}
		pending := pendingUserPositions{poolContract: change.ContractID, user: user, positions: value}
		m.positionXDR[typedUserEntityKey(user, change.ContractID)] = pending
		out.appendUserPositions(m, pending, ledgerSeq)
	case "PoolBalance":
		poolID, ok := variantAddress(args)
		if !ok {
			return
		}
		balance := decodeBackstopPoolBalance(poolID, value)
		m.backstopPools[poolID] = balance
		out.BackstopPools = append(out.BackstopPools, typedBackstopPool(balance))
		out.addDelta(ledgerSeq, "backstop_pool", poolID, true, typedBackstopPool(balance))
		m.appendBackstopUsersForPool(poolID, out, ledgerSeq)
	case "UserBalance":
		poolID, user, ok := backstopPoolUser(args)
		if !ok {
			return
		}
		balance := decodeBackstopUserBalance(poolID, user, value)
		m.backstopUsers[typedBackstopEntityKey(user, poolID)] = balance
		position := m.backstopPosition(balance)
		out.BackstopPositions = append(out.BackstopPositions, position)
		out.addDelta(ledgerSeq, "backstop_position", typedBackstopEntityKey(user, poolID), true, position)
	}
}

func (m *TypedMirror) applyDelete(change ContractDataChange, key xdr.ScVal, ledgerSeq int64, out *TypedLedgerStateChanges) {
	if sym, ok := scSymbol(key); ok {
		if sym == "Config" || sym == "ResList" {
			delete(m.pools, change.ContractID)
			out.addDelta(ledgerSeq, "pool", change.ContractID, false, nil)
		} else if sym == "Backstop" {
			if pool := m.pools[change.ContractID]; pool != nil {
				pool.state.BackstopContract = ""
				out.Pools = append(out.Pools, pool.state)
				out.addDelta(ledgerSeq, "pool", change.ContractID, true, pool.state)
			}
		}
		return
	}
	variant, args, ok := scVariant(key)
	if !ok {
		return
	}
	switch variant {
	case "ResConfig", "ResData":
		asset, ok := variantAddress(args)
		if !ok {
			return
		}
		if pool := m.pools[change.ContractID]; pool != nil {
			delete(pool.reserves, asset)
			delete(pool.reserveByIndex, 0)
			finalizePoolReserves(pool)
		}
		out.DeleteReserves = append(out.DeleteReserves, TypedReserveKey{PoolContractID: change.ContractID, AssetID: asset})
		out.addDelta(ledgerSeq, "reserve", typedReserveEntityKey(change.ContractID, asset), false, nil)
		m.appendPoolUsers(change.ContractID, out, ledgerSeq)
	case "Positions":
		user, ok := variantAddress(args)
		if !ok {
			return
		}
		delete(m.positionXDR, typedUserEntityKey(user, change.ContractID))
		out.DeleteUserPositions = append(out.DeleteUserPositions, TypedUserKey{Address: user, PoolContractID: change.ContractID})
		out.addDelta(ledgerSeq, "user_positions", typedUserEntityKey(user, change.ContractID), false, nil)
	case "PoolBalance":
		poolID, ok := variantAddress(args)
		if !ok {
			return
		}
		delete(m.backstopPools, poolID)
		out.DeleteBackstopPools = append(out.DeleteBackstopPools, poolID)
		out.addDelta(ledgerSeq, "backstop_pool", poolID, false, nil)
		m.appendBackstopUsersForPool(poolID, out, ledgerSeq)
	case "UserBalance":
		poolID, user, ok := backstopPoolUser(args)
		if !ok {
			return
		}
		delete(m.backstopUsers, typedBackstopEntityKey(user, poolID))
		out.DeleteBackstopPosition = append(out.DeleteBackstopPosition, TypedBackstopKey{Address: user, PoolContractID: poolID})
		out.addDelta(ledgerSeq, "backstop_position", typedBackstopEntityKey(user, poolID), false, nil)
	}
}

func (m *TypedMirror) appendPoolReserves(poolID string, out *TypedLedgerStateChanges, ledgerSeq int64) {
	pool := m.pools[poolID]
	if pool == nil {
		return
	}
	for asset, reserve := range pool.reserves {
		if reserve.state.AssetID == "" {
			reserve.state.AssetID = asset
		}
		out.Reserves = append(out.Reserves, TypedReserveState{PoolContractID: poolID, Reserve: reserve.state})
		out.addDelta(ledgerSeq, "reserve", typedReserveEntityKey(poolID, asset), true, reserve.state)
	}
}

func (m *TypedMirror) appendPoolUsers(poolID string, out *TypedLedgerStateChanges, ledgerSeq int64) {
	for _, pending := range m.positionXDR {
		if pending.poolContract == poolID {
			out.appendUserPositions(m, pending, ledgerSeq)
		}
	}
}

func (m *TypedMirror) appendBackstopUsersForPool(poolID string, out *TypedLedgerStateChanges, ledgerSeq int64) {
	for _, balance := range m.backstopUsers {
		if balance.poolContract != poolID {
			continue
		}
		position := m.backstopPosition(balance)
		out.BackstopPositions = append(out.BackstopPositions, position)
		out.addDelta(ledgerSeq, "backstop_position", typedBackstopEntityKey(balance.user, poolID), true, position)
	}
}

func (out *TypedLedgerStateChanges) appendUserPositions(m *TypedMirror, pending pendingUserPositions, ledgerSeq int64) {
	pool := m.pools[pending.poolContract]
	if pool == nil {
		return
	}
	finalizePoolReserves(pool)
	positions := buildUserPositionsForPending(pool, pending)
	out.UserPositions = append(out.UserPositions, TypedUserPositions{
		Address:        pending.user,
		PoolContractID: pending.poolContract,
		Positions:      positions,
	})
	out.addDelta(ledgerSeq, "user_positions", typedUserEntityKey(pending.user, pending.poolContract), true, positions)
}

func buildUserPositionsForPending(pool *poolBuilder, pending pendingUserPositions) []contractsv1.UserReservePosition {
	fields := scMapFields(pending.positions)
	out := make([]contractsv1.UserReservePosition, 0)
	out = append(out, positionsFromMap(pool, pending, fields["supply"], contractsv1.PositionTypeSupply)...)
	out = append(out, positionsFromMap(pool, pending, fields["collateral"], contractsv1.PositionTypeCollateral)...)
	out = append(out, positionsFromMap(pool, pending, fields["liabilities"], contractsv1.PositionTypeLiability)...)
	return out
}

func (m *TypedMirror) backstopPosition(userBalance backstopUserBalance) contractsv1.BackstopPosition {
	poolBalance := m.backstopPools[userBalance.poolContract]
	return contractsv1.BackstopPosition{
		Address:              userBalance.user,
		PoolContractID:       userBalance.poolContract,
		UserSharesRaw:        userBalance.sharesRaw,
		PoolSharesRaw:        poolBalance.sharesRaw,
		PoolTokensRaw:        poolBalance.tokensRaw,
		Q4W:                  userBalance.q4w,
		BLNDDecimals:         7,
		USDCDecimals:         7,
		LPTokenSupplyRaw:     "",
		LPBLNDReserveRaw:     "",
		LPUSDCReserveRaw:     "",
		BLNDPriceUSD:         "",
		USDCPriceUSD:         "",
		BackstopInterestAPY:  "",
		BackstopEmissionsAPY: "",
	}
}

func typedBackstopPool(balance backstopPoolBalance) TypedBackstopPoolState {
	return TypedBackstopPoolState{
		PoolContractID: balance.poolContract,
		SharesRaw:      balance.sharesRaw,
		TokensRaw:      balance.tokensRaw,
		Q4WRaw:         balance.q4wRaw,
	}
}

func (out *TypedLedgerStateChanges) addDelta(ledgerSeq int64, entityType, entityKey string, live bool, state any) {
	var raw json.RawMessage
	if state != nil {
		b, err := json.Marshal(state)
		if err == nil {
			raw = b
		}
	}
	out.Deltas = append(out.Deltas, TypedStateDelta{
		LedgerSeq:  ledgerSeq,
		EntityType: entityType,
		EntityKey:  entityKey,
		Live:       live,
		StateJSON:  raw,
	})
}

func typedReserveEntityKey(poolID, assetID string) string {
	return poolID + "|" + assetID
}

func typedUserEntityKey(address, poolID string) string {
	return address + "|" + poolID
}

func typedBackstopEntityKey(address, poolID string) string {
	return address + "|" + poolID
}

func sortTypedChanges(out *TypedLedgerStateChanges) {
	sort.Slice(out.Pools, func(i, j int) bool { return out.Pools[i].ContractID < out.Pools[j].ContractID })
	sort.Slice(out.Reserves, func(i, j int) bool {
		if out.Reserves[i].PoolContractID != out.Reserves[j].PoolContractID {
			return out.Reserves[i].PoolContractID < out.Reserves[j].PoolContractID
		}
		return out.Reserves[i].Reserve.AssetID < out.Reserves[j].Reserve.AssetID
	})
	sort.Slice(out.UserPositions, func(i, j int) bool {
		if out.UserPositions[i].Address != out.UserPositions[j].Address {
			return out.UserPositions[i].Address < out.UserPositions[j].Address
		}
		return out.UserPositions[i].PoolContractID < out.UserPositions[j].PoolContractID
	})
	sort.Slice(out.BackstopPositions, func(i, j int) bool {
		if out.BackstopPositions[i].Address != out.BackstopPositions[j].Address {
			return out.BackstopPositions[i].Address < out.BackstopPositions[j].Address
		}
		return out.BackstopPositions[i].PoolContractID < out.BackstopPositions[j].PoolContractID
	})
}

func sortLedgerState(pools []contractsv1.PoolState, users []contractsv1.UserReservePosition, backstops []contractsv1.BackstopPosition) {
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
}

func FilterRelevantChanges(changes []ContractDataChange, discovered map[string]DiscoveredContract, cfg config.BlendStateSyncDiscoveryConfig) []ContractDataChange {
	if len(changes) == 0 {
		return nil
	}
	known := discoveredContractSet(discovered, cfg)
	out := make([]ContractDataChange, 0, len(changes))
	for _, change := range changes {
		if _, ok := known[change.ContractID]; ok && isTypedBlendContractData(change) {
			out = append(out, change)
			continue
		}
		if isDiscoveryProofChange(change, cfg) {
			out = append(out, change)
		}
	}
	return dedupeContractDataChanges(out)
}

func discoveredContractSet(discovered map[string]DiscoveredContract, cfg config.BlendStateSyncDiscoveryConfig) map[string]struct{} {
	known := map[string]struct{}{}
	for contractID := range discovered {
		if strings.TrimSpace(contractID) != "" {
			known[contractID] = struct{}{}
		}
	}
	for _, item := range SeedDiscoveredContracts(cfg, 1) {
		known[item.ContractID] = struct{}{}
	}
	return known
}

func isTypedBlendContractData(change ContractDataChange) bool {
	key, ok := decodeScValBase64(change.KeyXDR)
	if !ok {
		return false
	}
	if sym, ok := scSymbol(key); ok {
		switch sym {
		case "Config", "Backstop", "ResList":
			return true
		}
	}
	variant, _, ok := scVariant(key)
	if !ok {
		return false
	}
	switch variant {
	case "ResConfig", "ResData", "Positions", "PoolBalance", "UserBalance":
		return true
	default:
		return false
	}
}

func isDiscoveryProofChange(change ContractDataChange, cfg config.BlendStateSyncDiscoveryConfig) bool {
	if change.ValueXDR == nil || !change.Live {
		return false
	}
	key, ok := decodeScValBase64(change.KeyXDR)
	if !ok {
		return false
	}
	value, ok := decodeScValBase64(*change.ValueXDR)
	if !ok {
		return false
	}
	if wasmHash, ok := contractInstanceWasmHash(value); ok {
		for _, configured := range cfg.V2WasmHashes {
			if strings.TrimSpace(configured) == wasmHash {
				return true
			}
		}
	}
	if sym, ok := scSymbol(key); ok {
		switch sym {
		case "Config":
			return isPoolConfig(value)
		case "Backstop", "ResList":
			return true
		}
	}
	return false
}

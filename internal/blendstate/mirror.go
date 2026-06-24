package blendstate

import (
	"sort"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/stellar/go-stellar-sdk/xdr"
)

type Mirror struct {
	entries map[string]ContractDataChange
}

type poolBuilder struct {
	state          contractsv1.PoolState
	reserves       map[string]*reserveBuilder
	reserveList    []string
	reserveByIndex map[int32]string
	positions      []pendingUserPositions
}

type reserveBuilder struct {
	state contractsv1.ReserveState
}

type pendingUserPositions struct {
	poolContract string
	user         string
	positions    xdr.ScVal
}

type backstopPoolBalance struct {
	poolContract string
	sharesRaw    string
	tokensRaw    string
	q4wRaw       string
}

type backstopUserBalance struct {
	poolContract string
	user         string
	sharesRaw    string
	q4w          []contractsv1.Q4WEntry
}

func NewMirror() *Mirror {
	return &Mirror{entries: map[string]ContractDataChange{}}
}

func (m *Mirror) Clone() *Mirror {
	next := NewMirror()
	for k, v := range m.entries {
		next.entries[k] = v
	}
	return next
}

func (m *Mirror) Apply(changes []ContractDataChange) {
	for _, change := range changes {
		key := mirrorKey(change)
		if change.Live {
			m.entries[key] = change
		} else {
			delete(m.entries, key)
		}
	}
}

func (m *Mirror) LiveCount() int {
	return len(m.entries)
}

func (m *Mirror) BuildLedgerState() contractsv1.LedgerState {
	pools := map[string]*poolBuilder{}
	wasmHashes := map[string]string{}
	backstopPools := map[string]backstopPoolBalance{}
	backstopUsers := make([]backstopUserBalance, 0)

	for _, entry := range m.entries {
		key, ok := decodeScValBase64(entry.KeyXDR)
		if !ok || entry.ValueXDR == nil {
			continue
		}
		value, ok := decodeScValBase64(*entry.ValueXDR)
		if !ok {
			continue
		}

		if wasmHash, ok := contractInstanceWasmHash(value); ok {
			wasmHashes[entry.ContractID] = wasmHash
			continue
		}

		if sym, ok := scSymbol(key); ok {
			switch sym {
			case "Config":
				if isPoolConfig(value) {
					applyPoolConfig(ensurePool(pools, entry.ContractID), value)
				}
			case "Backstop":
				if address, ok := scAddress(value); ok {
					ensurePool(pools, entry.ContractID).state.BackstopContract = address
				}
			case "ResList":
				applyReserveList(ensurePool(pools, entry.ContractID), value)
			}
			continue
		}

		variant, args, ok := scVariant(key)
		if !ok {
			continue
		}
		switch variant {
		case "ResConfig":
			asset, ok := variantAddress(args)
			if ok {
				applyReserveConfig(ensureReserve(ensurePool(pools, entry.ContractID), asset), value)
			}
		case "ResData":
			asset, ok := variantAddress(args)
			if ok {
				applyReserveData(ensureReserve(ensurePool(pools, entry.ContractID), asset), value)
			}
		case "Positions":
			user, ok := variantAddress(args)
			if ok {
				pool := ensurePool(pools, entry.ContractID)
				pool.positions = append(pool.positions, pendingUserPositions{
					poolContract: entry.ContractID,
					user:         user,
					positions:    value,
				})
			}
		case "PoolBalance":
			poolID, ok := variantAddress(args)
			if ok {
				backstopPools[poolID] = decodeBackstopPoolBalance(poolID, value)
			}
		case "UserBalance":
			poolID, user, ok := backstopPoolUser(args)
			if ok {
				backstopUsers = append(backstopUsers, decodeBackstopUserBalance(poolID, user, value))
			}
		}
	}

	for contractID, wasmHash := range wasmHashes {
		if pool, ok := pools[contractID]; ok {
			pool.state.WasmHash = wasmHash
		}
	}

	statePools := make([]contractsv1.PoolState, 0, len(pools))
	stateUsers := make([]contractsv1.UserReservePosition, 0)
	for _, pool := range pools {
		finalizePoolReserves(pool)
		statePools = append(statePools, pool.state)
		stateUsers = append(stateUsers, buildUserPositions(pool)...)
	}

	stateBackstops := make([]contractsv1.BackstopPosition, 0, len(backstopUsers))
	for _, userBalance := range backstopUsers {
		poolBalance := backstopPools[userBalance.poolContract]
		stateBackstops = append(stateBackstops, contractsv1.BackstopPosition{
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
		})
	}

	sort.Slice(statePools, func(i, j int) bool { return statePools[i].ContractID < statePools[j].ContractID })
	sort.Slice(stateUsers, func(i, j int) bool {
		if stateUsers[i].Address != stateUsers[j].Address {
			return stateUsers[i].Address < stateUsers[j].Address
		}
		if stateUsers[i].PoolContractID != stateUsers[j].PoolContractID {
			return stateUsers[i].PoolContractID < stateUsers[j].PoolContractID
		}
		if stateUsers[i].AssetID != stateUsers[j].AssetID {
			return stateUsers[i].AssetID < stateUsers[j].AssetID
		}
		return stateUsers[i].PositionType < stateUsers[j].PositionType
	})
	sort.Slice(stateBackstops, func(i, j int) bool {
		if stateBackstops[i].Address != stateBackstops[j].Address {
			return stateBackstops[i].Address < stateBackstops[j].Address
		}
		return stateBackstops[i].PoolContractID < stateBackstops[j].PoolContractID
	})

	return contractsv1.LedgerState{
		Pools:     statePools,
		Users:     stateUsers,
		Backstops: stateBackstops,
	}
}

func LoadMirror(entries []ContractDataChange) *Mirror {
	m := NewMirror()
	m.Apply(entries)
	return m
}

func ensurePool(pools map[string]*poolBuilder, contractID string) *poolBuilder {
	pool, ok := pools[contractID]
	if !ok {
		pool = &poolBuilder{
			state: contractsv1.PoolState{
				ContractID: contractID,
				PoolStatus: "unknown",
			},
			reserves:       map[string]*reserveBuilder{},
			reserveByIndex: map[int32]string{},
		}
		pools[contractID] = pool
	}
	return pool
}

func ensureReserve(pool *poolBuilder, assetID string) *reserveBuilder {
	reserve, ok := pool.reserves[assetID]
	if !ok {
		reserve = &reserveBuilder{state: contractsv1.ReserveState{AssetID: assetID}}
		pool.reserves[assetID] = reserve
	}
	return reserve
}

func isPoolConfig(value xdr.ScVal) bool {
	fields := scMapFields(value)
	if fields == nil {
		return false
	}
	_, hasOracle := fieldAddress(fields, "oracle")
	_, hasBackstopTake := fieldIntString(fields, "bstop_rate")
	_, hasStatus := fieldInt32(fields, "status")
	return hasOracle && hasBackstopTake && hasStatus
}

func applyPoolConfig(pool *poolBuilder, value xdr.ScVal) {
	fields := scMapFields(value)
	if oracle, ok := fieldAddress(fields, "oracle"); ok {
		pool.state.OracleContract = oracle
	}
	if bstopRate, ok := fieldIntString(fields, "bstop_rate"); ok {
		pool.state.BackstopTakeRate = bstopRate
	}
	if statusRaw, ok := fieldInt32(fields, "status"); ok {
		pool.state.PoolStatus = blendPoolStatus(statusRaw)
	}
}

func applyReserveList(pool *poolBuilder, value xdr.ScVal) {
	items, ok := scVec(value)
	if !ok {
		return
	}
	seen := map[string]struct{}{}
	for _, item := range items {
		assetID, ok := scAddress(item)
		if !ok {
			continue
		}
		if _, exists := seen[assetID]; exists {
			continue
		}
		seen[assetID] = struct{}{}
		pool.reserveList = append(pool.reserveList, assetID)
		ensureReserve(pool, assetID)
	}
}

func applyReserveConfig(reserve *reserveBuilder, value xdr.ScVal) {
	fields := scMapFields(value)
	if index, ok := fieldInt32(fields, "index"); ok {
		reserve.state.ReserveIndex = index
	}
	if decimals, ok := fieldInt32(fields, "decimals"); ok {
		reserve.state.AssetDecimals = decimals
	}
	if cFactor, ok := fieldIntString(fields, "c_factor"); ok {
		reserve.state.CFactorRaw = cFactor
	}
	if lFactor, ok := fieldIntString(fields, "l_factor"); ok {
		reserve.state.LFactorRaw = lFactor
	}
	if util, ok := fieldIntString(fields, "util"); ok {
		reserve.state.UtilTargetRaw = util
	}
	if maxUtil, ok := fieldIntString(fields, "max_util"); ok {
		reserve.state.MaxUtilRaw = maxUtil
	}
	if rBase, ok := fieldIntString(fields, "r_base"); ok {
		reserve.state.RBaseRaw = rBase
	}
	if rOne, ok := fieldIntString(fields, "r_one"); ok {
		reserve.state.ROneRaw = rOne
	}
	if rTwo, ok := fieldIntString(fields, "r_two"); ok {
		reserve.state.RTwoRaw = rTwo
	}
	if rThree, ok := fieldIntString(fields, "r_three"); ok {
		reserve.state.RThreeRaw = rThree
	}
	if supplyCap, ok := fieldIntString(fields, "supply_cap"); ok {
		reserve.state.SupplyCapRaw = supplyCap
	}
}

func applyReserveData(reserve *reserveBuilder, value xdr.ScVal) {
	fields := scMapFields(value)
	if dRate, ok := fieldIntString(fields, "d_rate"); ok {
		reserve.state.DRateRaw = dRate
	}
	if bRate, ok := fieldIntString(fields, "b_rate"); ok {
		reserve.state.BRateRaw = bRate
	}
	if irMod, ok := fieldIntString(fields, "ir_mod"); ok {
		reserve.state.RateModifierRaw = irMod
	}
	if bSupply, ok := fieldIntString(fields, "b_supply"); ok {
		reserve.state.BSupplyRaw = bSupply
	}
	if dSupply, ok := fieldIntString(fields, "d_supply"); ok {
		reserve.state.DSupplyRaw = dSupply
	}
}

func finalizePoolReserves(pool *poolBuilder) {
	pool.reserveByIndex = map[int32]string{}
	for assetID, reserve := range pool.reserves {
		if reserve.state.AssetID == "" {
			reserve.state.AssetID = assetID
		}
		pool.reserveByIndex[reserve.state.ReserveIndex] = assetID
	}
	reserves := make([]contractsv1.ReserveState, 0, len(pool.reserves))
	for _, reserve := range pool.reserves {
		reserves = append(reserves, reserve.state)
	}
	sort.Slice(reserves, func(i, j int) bool {
		if reserves[i].ReserveIndex != reserves[j].ReserveIndex {
			return reserves[i].ReserveIndex < reserves[j].ReserveIndex
		}
		return reserves[i].AssetID < reserves[j].AssetID
	})
	pool.state.Reserves = reserves
}

func buildUserPositions(pool *poolBuilder) []contractsv1.UserReservePosition {
	out := make([]contractsv1.UserReservePosition, 0)
	for _, pending := range pool.positions {
		fields := scMapFields(pending.positions)
		out = append(out, positionsFromMap(pool, pending, fields["supply"], contractsv1.PositionTypeSupply)...)
		out = append(out, positionsFromMap(pool, pending, fields["collateral"], contractsv1.PositionTypeCollateral)...)
		out = append(out, positionsFromMap(pool, pending, fields["liabilities"], contractsv1.PositionTypeLiability)...)
	}
	return out
}

func positionsFromMap(pool *poolBuilder, pending pendingUserPositions, value xdr.ScVal, kind contractsv1.PositionType) []contractsv1.UserReservePosition {
	raw, ok := value.GetMap()
	if !ok || raw == nil {
		return nil
	}
	out := make([]contractsv1.UserReservePosition, 0, len(*raw))
	for _, entry := range *raw {
		index, ok := scInt32(entry.Key)
		if !ok {
			continue
		}
		assetID := pool.reserveByIndex[index]
		if assetID == "" {
			continue
		}
		amount, ok := scIntString(entry.Val)
		if !ok || amount == "0" {
			continue
		}
		pos := contractsv1.UserReservePosition{
			Address:        pending.user,
			PoolContractID: pending.poolContract,
			AssetID:        assetID,
			PositionType:   kind,
		}
		if kind == contractsv1.PositionTypeLiability {
			pos.DTokensRaw = amount
		} else {
			pos.BTokensRaw = amount
		}
		out = append(out, pos)
	}
	return out
}

func decodeBackstopPoolBalance(poolID string, value xdr.ScVal) backstopPoolBalance {
	fields := scMapFields(value)
	balance := backstopPoolBalance{poolContract: poolID}
	if shares, ok := fieldIntString(fields, "shares"); ok {
		balance.sharesRaw = shares
	}
	if tokens, ok := fieldIntString(fields, "tokens"); ok {
		balance.tokensRaw = tokens
	}
	if q4w, ok := fieldIntString(fields, "q4w"); ok {
		balance.q4wRaw = q4w
	}
	return balance
}

func decodeBackstopUserBalance(poolID, user string, value xdr.ScVal) backstopUserBalance {
	fields := scMapFields(value)
	balance := backstopUserBalance{poolContract: poolID, user: user}
	if shares, ok := fieldIntString(fields, "shares"); ok {
		balance.sharesRaw = shares
	}
	items, ok := scVec(fields["q4w"])
	if !ok {
		return balance
	}
	for _, item := range items {
		qFields := scMapFields(item)
		amount, amountOK := fieldIntString(qFields, "amount")
		exp, expOK := fieldIntString(qFields, "exp")
		if !amountOK || !expOK {
			continue
		}
		expUnix, ok := scStringInt64(exp)
		if !ok {
			continue
		}
		balance.q4w = append(balance.q4w, contractsv1.Q4WEntry{
			SharesRaw: amount,
			UnlockAt:  time.Unix(expUnix, 0).UTC(),
		})
	}
	return balance
}

func variantAddress(args []xdr.ScVal) (string, bool) {
	if len(args) == 0 {
		return "", false
	}
	return scAddress(args[0])
}

func backstopPoolUser(args []xdr.ScVal) (string, string, bool) {
	if len(args) == 1 {
		fields := scMapFields(args[0])
		poolID, poolOK := fieldAddress(fields, "pool")
		user, userOK := fieldAddress(fields, "user")
		return poolID, user, poolOK && userOK
	}
	if len(args) >= 2 {
		poolID, poolOK := scAddress(args[0])
		user, userOK := scAddress(args[1])
		return poolID, user, poolOK && userOK
	}
	return "", "", false
}

func contractInstanceWasmHash(value xdr.ScVal) (string, bool) {
	instance, ok := value.GetInstance()
	if !ok {
		return "", false
	}
	wasmHash, ok := instance.Executable.GetWasmHash()
	if !ok {
		return "", false
	}
	return xdr.Hash(wasmHash).HexString(), true
}

func blendPoolStatus(status int32) string {
	switch status {
	case 0:
		return "admin_active"
	case 1:
		return "active"
	case 2:
		return "admin_on_ice"
	case 3:
		return "on_ice"
	case 4:
		return "admin_frozen"
	case 5:
		return "frozen"
	case 6:
		return "setup"
	default:
		return "unknown"
	}
}

func scStringInt64(raw string) (int64, bool) {
	var value int64
	for _, ch := range raw {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		value = value*10 + int64(ch-'0')
	}
	return value, true
}

func mirrorKey(change ContractDataChange) string {
	return change.ContractID + "|" + change.Durability + "|" + change.KeyHash
}

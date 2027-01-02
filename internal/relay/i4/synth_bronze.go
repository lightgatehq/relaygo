package i4

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"sort"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
)

// The synthetic bronze reconstructs one Blend testnet ledger entirely from
// frozen, in-repo inputs — the captured oracle storage layout and the per-wallet
// ground truth — so the conformance replay can fold bronze -> gold and check it
// against the same ground truth without any network access or a live capture.
// The live raw_ledgers table holds no ledgers in the Blend deploy band, so a real
// capture is impossible this sprint; this assembles the equivalent close meta by
// hand instead. It is the exact inverse of the Blend contract_data decoder: it
// encodes the raw reserve/position/oracle fields back into the contract_data
// ScVal entries the decoder reads.

// The standard Blend testnet deploy is pinned to one ledger. These are carried so
// the assembled close meta and the ground truth agree on sequence and close time.
const (
	syntheticLedgerSeq  = 3356416
	syntheticLedgerHash = "synthetic-3356416"
)

// Soroban reserve and position state lives under per-key contract_data entries
// whose ScVal keys carry these symbols / variant tags. They mirror the symbols
// the Blend decoder switches on.
const (
	symConfig    = "Config"
	symResList   = "ResList"
	symResConfig = "ResConfig"
	symResData   = "ResData"
	symPositions = "Positions"
)

// oracleLayout is the captured oracle storage: the contract ids, the pinned
// ledger, and the raw XDR for the contract instance plus one price entry per
// asset. The instance and price XDR are already valid ScVal/LedgerKey bytes, so
// they are reused verbatim rather than re-encoded.
type oracleLayout struct {
	OracleContract      string   `json:"oracle_contract"`
	PoolContract        string   `json:"pool_contract"`
	CloseTime           string   `json:"close_time"`
	OracleDecimals      int32    `json:"oracle_decimals"`
	InstanceKeyXDRB64   string   `json:"instance_key_xdr_base64"`
	InstanceValueXDRB64 string   `json:"instance_value_xdr_base64"`
	IndexToAsset        []string `json:"index_to_asset"`
	Assets              []struct {
		AssetID         string `json:"asset_id"`
		AssetIndex      int64  `json:"asset_index"`
		StoredKeyXDRB64 string `json:"stored_key_xdr_base64"`
		StoredValXDRB64 string `json:"stored_value_xdr_base64"`
	} `json:"assets"`
}

// groundTruthReserve is one reserve a wallet touches in the frozen ground truth:
// the global per-asset reserve parameters plus this wallet's raw token balances.
type groundTruthReserve struct {
	AssetID       string `json:"asset_id"`
	AssetCode     string `json:"asset_code"`
	BRateRaw      string `json:"b_rate_raw"`
	DRateRaw      string `json:"d_rate_raw"`
	BTokensRaw    string `json:"b_tokens_raw"`
	DTokensRaw    string `json:"d_tokens_raw"`
	CFactorRaw    string `json:"c_factor_raw"`
	LFactorRaw    string `json:"l_factor_raw"`
	AssetDecimals int32  `json:"asset_decimals"`
}

type groundTruthWallet struct {
	Address              string               `json:"address"`
	Name                 string               `json:"name"`
	CrossAsset           bool                 `json:"cross_asset"`
	Reserves             []groundTruthReserve `json:"reserves"`
	ExpectedHealthFactor string               `json:"expected_health_factor"`
	ExpectedBorrowUSD    string               `json:"expected_borrow_usd"`
	ExpectedBorrowLimit  string               `json:"expected_borrow_limit_pct"`
}

type groundTruthFile struct {
	Meta struct {
		PoolContract   string `json:"pool_contract"`
		OracleContract string `json:"oracle_contract"`
		LedgerSeq      int64  `json:"ledger_seq"`
	} `json:"meta"`
	Wallets []groundTruthWallet `json:"wallets"`
}

// syntheticBronzeEntry is one element of the harness bronze array the fixture is
// written as: the pinned sequence and close time plus the base64 close meta the
// replay decodes. It matches the shape the I4 harness loader reads.
type syntheticBronzeEntry struct {
	LedgerSeq     int64  `json:"ledger_seq"`
	LedgerHash    string `json:"ledger_hash"`
	CloseTimeUnix int64  `json:"close_time_unix"`
	RawMetaB64    string `json:"raw_meta_b64"`
}

// SyntheticBronze is the assembled fixture together with the contract ids and
// pinned ledger needed to fold it. The fold helper needs the pool and oracle ids
// to register ownership; the test reads them from here so it never has to crack
// the close meta open again.
type SyntheticBronze struct {
	JSON           []byte
	RawMeta        []byte
	RawMetaB64     string
	PoolContract   string
	OracleContract string
	LedgerSeq      int64
	CloseTimeUnix  int64
}

// AssembleSyntheticBronze builds the deterministic synthetic bronze for the
// pinned Blend ledger from the two frozen inputs and, when outPath is non-empty,
// writes the harness bronze array to it. It returns the bronze-array JSON bytes.
//
// The assembly is the inverse of the Blend contract_data decoder: the four oracle
// price entries are taken verbatim from the captured layout, and each wallet's
// reserve parameters and token balances are encoded back into the Config /
// ResList / ResConfig / ResData / Positions ScVal entries the decoder folds. All
// entries are wrapped as created changes in one close meta pinned to the frozen
// sequence and close time. The output is a pure function of the two inputs — no
// clock, no map-order — so two runs are byte-identical.
func AssembleSyntheticBronze(layoutPath, groundTruthPath, outPath string) ([]byte, error) {
	bronze, err := buildSyntheticBronze(layoutPath, groundTruthPath)
	if err != nil {
		return nil, err
	}
	if outPath != "" {
		if err := os.WriteFile(outPath, bronze.JSON, 0o644); err != nil {
			return nil, fmt.Errorf("write synthetic bronze %s: %w", outPath, err)
		}
	}
	return bronze.JSON, nil
}

// buildSyntheticBronze does the assembly and returns the rich result the fold
// helper and the round-trip checks consume.
func buildSyntheticBronze(layoutPath, groundTruthPath string) (*SyntheticBronze, error) {
	layout, err := loadOracleLayout(layoutPath)
	if err != nil {
		return nil, err
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		return nil, err
	}

	closeTime, err := time.Parse(time.RFC3339, layout.CloseTime)
	if err != nil {
		return nil, fmt.Errorf("parse oracle close time %q: %w", layout.CloseTime, err)
	}

	assetIndex := map[string]int64{}
	for i, asset := range layout.IndexToAsset {
		assetIndex[asset] = int64(i)
	}

	changes, err := assembleChanges(layout, gt, assetIndex)
	if err != nil {
		return nil, err
	}

	lcm, err := wrapInCloseMeta(changes, syntheticLedgerSeq, closeTime.Unix())
	if err != nil {
		return nil, err
	}
	rawMeta, err := lcm.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("marshal close meta: %w", err)
	}
	rawMetaB64, err := xdr.MarshalBase64(lcm)
	if err != nil {
		return nil, fmt.Errorf("base64 close meta: %w", err)
	}

	entry := syntheticBronzeEntry{
		LedgerSeq:     syntheticLedgerSeq,
		LedgerHash:    syntheticLedgerHash,
		CloseTimeUnix: closeTime.Unix(),
		RawMetaB64:    rawMetaB64,
	}
	pretty, err := json.MarshalIndent([]syntheticBronzeEntry{entry}, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode bronze array: %w", err)
	}
	pretty = append(pretty, '\n')

	return &SyntheticBronze{
		JSON:           pretty,
		RawMeta:        rawMeta,
		RawMetaB64:     rawMetaB64,
		PoolContract:   layout.PoolContract,
		OracleContract: layout.OracleContract,
		LedgerSeq:      syntheticLedgerSeq,
		CloseTimeUnix:  closeTime.Unix(),
	}, nil
}

// assembleChanges builds the full ordered set of created contract_data changes:
// the oracle instance, one price entry per asset, the pool config and reserve
// list, a reserve config + data entry per asset the ground truth references, and
// one positions entry per wallet.
func assembleChanges(layout *oracleLayout, gt *groundTruthFile, assetIndex map[string]int64) (xdr.LedgerEntryChanges, error) {
	oracleAddr, err := contractScAddress(layout.OracleContract)
	if err != nil {
		return nil, fmt.Errorf("oracle address: %w", err)
	}

	var changes xdr.LedgerEntryChanges

	// Oracle contract instance, carrying the asset list and price decimals. The
	// captured key is a full ledger key; only its inner ScVal key is needed here.
	instanceKey, err := contractDataKeyScVal(layout.InstanceKeyXDRB64)
	if err != nil {
		return nil, fmt.Errorf("oracle instance key: %w", err)
	}
	instanceVal, err := scValFromBase64(layout.InstanceValueXDRB64)
	if err != nil {
		return nil, fmt.Errorf("oracle instance value: %w", err)
	}
	changes = append(changes, createdChange(contractDataEntry(oracleAddr, instanceKey, instanceVal, xdr.ContractDataDurabilityPersistent)))

	// One temporary price entry per asset, taken verbatim from the captured layout.
	for _, asset := range layout.Assets {
		key, err := scValFromBase64(asset.StoredKeyXDRB64)
		if err != nil {
			return nil, fmt.Errorf("oracle price key for %s: %w", asset.AssetID, err)
		}
		val, err := scValFromBase64(asset.StoredValXDRB64)
		if err != nil {
			return nil, fmt.Errorf("oracle price value for %s: %w", asset.AssetID, err)
		}
		changes = append(changes, createdChange(contractDataEntry(oracleAddr, key, val, xdr.ContractDataDurabilityTemporary)))
	}

	poolAddr, err := contractScAddress(layout.PoolContract)
	if err != nil {
		return nil, fmt.Errorf("pool address: %w", err)
	}

	// Pool config: oracle binding, backstop take rate and status. The decoder needs
	// the oracle binding to resolve each reserve's price.
	configVal := scvMap([]xdr.ScMapEntry{
		{Key: scvSymbol("bstop_rate"), Val: scvU32(0)},
		{Key: scvSymbol("oracle"), Val: scvAddress(oracleAddr)},
		{Key: scvSymbol("status"), Val: scvU32(1)},
	})
	changes = append(changes, createdChange(contractDataEntry(poolAddr, scvSymbol(symConfig), configVal, xdr.ContractDataDurabilityPersistent)))

	// Collect the reserves the ground truth references, in canonical index order,
	// with their global parameters and this-ledger token balances per wallet.
	reserves, order, err := collectReserves(gt, assetIndex)
	if err != nil {
		return nil, err
	}

	// Reserve list: the assets in index order.
	listItems := make([]xdr.ScVal, 0, len(order))
	for _, assetID := range order {
		addr, err := contractScAddress(assetID)
		if err != nil {
			return nil, fmt.Errorf("reserve list asset %s: %w", assetID, err)
		}
		listItems = append(listItems, scvAddress(addr))
	}
	changes = append(changes, createdChange(contractDataEntry(poolAddr, scvSymbol(symResList), scvVec(listItems), xdr.ContractDataDurabilityPersistent)))

	// Reserve config + data per asset.
	for _, assetID := range order {
		r := reserves[assetID]
		assetAddr, err := contractScAddress(assetID)
		if err != nil {
			return nil, fmt.Errorf("reserve asset %s: %w", assetID, err)
		}

		cFactor, err := scvI128FromString(r.cFactorRaw)
		if err != nil {
			return nil, fmt.Errorf("reserve %s c_factor: %w", assetID, err)
		}
		lFactor, err := scvI128FromString(r.lFactorRaw)
		if err != nil {
			return nil, fmt.Errorf("reserve %s l_factor: %w", assetID, err)
		}
		configKey := scvVec([]xdr.ScVal{scvSymbol(symResConfig), scvAddress(assetAddr)})
		configVal := scvMap([]xdr.ScMapEntry{
			{Key: scvSymbol("c_factor"), Val: cFactor},
			{Key: scvSymbol("decimals"), Val: scvU32(uint32(r.assetDecimals))},
			{Key: scvSymbol("index"), Val: scvU32(uint32(r.index))},
			{Key: scvSymbol("l_factor"), Val: lFactor},
		})
		changes = append(changes, createdChange(contractDataEntry(poolAddr, configKey, configVal, xdr.ContractDataDurabilityPersistent)))

		bRate, err := scvI128FromString(r.bRateRaw)
		if err != nil {
			return nil, fmt.Errorf("reserve %s b_rate: %w", assetID, err)
		}
		dRate, err := scvI128FromString(r.dRateRaw)
		if err != nil {
			return nil, fmt.Errorf("reserve %s d_rate: %w", assetID, err)
		}
		dataKey := scvVec([]xdr.ScVal{scvSymbol(symResData), scvAddress(assetAddr)})
		dataVal := scvMap([]xdr.ScMapEntry{
			{Key: scvSymbol("b_rate"), Val: bRate},
			{Key: scvSymbol("d_rate"), Val: dRate},
		})
		changes = append(changes, createdChange(contractDataEntry(poolAddr, dataKey, dataVal, xdr.ContractDataDurabilityPersistent)))
	}

	// One positions entry per wallet: collateral keyed by reserve index for the
	// supplied b_tokens, liabilities keyed by reserve index for the borrowed
	// d_tokens. A zero balance is omitted, matching the decoder.
	for _, w := range gt.Wallets {
		userAddr, err := accountScAddress(w.Address)
		if err != nil {
			return nil, fmt.Errorf("wallet %s address: %w", w.Name, err)
		}
		collateral := make([]xdr.ScMapEntry, 0, len(w.Reserves))
		liabilities := make([]xdr.ScMapEntry, 0, len(w.Reserves))
		for _, r := range w.Reserves {
			idx, ok := assetIndex[r.AssetID]
			if !ok {
				return nil, fmt.Errorf("wallet %s reserve %s has no oracle index", w.Name, r.AssetID)
			}
			if isPositiveRaw(r.BTokensRaw) {
				amount, err := scvI128FromString(r.BTokensRaw)
				if err != nil {
					return nil, fmt.Errorf("wallet %s b_tokens: %w", w.Name, err)
				}
				collateral = append(collateral, xdr.ScMapEntry{Key: scvU32(uint32(idx)), Val: amount})
			}
			if isPositiveRaw(r.DTokensRaw) {
				amount, err := scvI128FromString(r.DTokensRaw)
				if err != nil {
					return nil, fmt.Errorf("wallet %s d_tokens: %w", w.Name, err)
				}
				liabilities = append(liabilities, xdr.ScMapEntry{Key: scvU32(uint32(idx)), Val: amount})
			}
		}
		sortMapEntriesByU32(collateral)
		sortMapEntriesByU32(liabilities)
		positionsVal := scvMap([]xdr.ScMapEntry{
			{Key: scvSymbol("collateral"), Val: scvMap(collateral)},
			{Key: scvSymbol("liabilities"), Val: scvMap(liabilities)},
		})
		positionsKey := scvVec([]xdr.ScVal{scvSymbol(symPositions), scvAddress(userAddr)})
		changes = append(changes, createdChange(contractDataEntry(poolAddr, positionsKey, positionsVal, xdr.ContractDataDurabilityPersistent)))
	}

	return changes, nil
}

// reserveParams is one asset's global reserve parameters resolved from the ground
// truth (identical across the wallets that hold it).
type reserveParams struct {
	index         int64
	assetDecimals int32
	bRateRaw      string
	dRateRaw      string
	cFactorRaw    string
	lFactorRaw    string
}

// collectReserves resolves the per-asset reserve parameters from the ground truth
// and returns them keyed by asset id plus the canonical (index-sorted) asset
// order. The first occurrence of each asset wins; the parameters are global per
// asset so later occurrences match.
func collectReserves(gt *groundTruthFile, assetIndex map[string]int64) (map[string]reserveParams, []string, error) {
	reserves := map[string]reserveParams{}
	for _, w := range gt.Wallets {
		for _, r := range w.Reserves {
			if _, seen := reserves[r.AssetID]; seen {
				continue
			}
			idx, ok := assetIndex[r.AssetID]
			if !ok {
				return nil, nil, fmt.Errorf("ground truth asset %s missing from oracle index", r.AssetID)
			}
			reserves[r.AssetID] = reserveParams{
				index:         idx,
				assetDecimals: r.AssetDecimals,
				bRateRaw:      r.BRateRaw,
				dRateRaw:      r.DRateRaw,
				cFactorRaw:    r.CFactorRaw,
				lFactorRaw:    r.LFactorRaw,
			}
		}
	}
	order := make([]string, 0, len(reserves))
	for assetID := range reserves {
		order = append(order, assetID)
	}
	sort.Slice(order, func(i, j int) bool {
		return reserves[order[i]].index < reserves[order[j]].index
	})
	return reserves, order, nil
}

// wrapInCloseMeta puts the created changes in a V1 close meta pinned to the given
// sequence and close time. The changes ride in the ledger's upgrade-processing
// slot: it is the one place the change reader yields entries without a full
// transaction, and the relay extract reads it the same as any other change.
func wrapInCloseMeta(changes xdr.LedgerEntryChanges, ledgerSeq int64, closeUnix int64) (xdr.LedgerCloseMeta, error) {
	upgrade, err := xdr.NewLedgerUpgrade(xdr.LedgerUpgradeTypeLedgerUpgradeBaseFee, xdr.Uint32(100))
	if err != nil {
		return xdr.LedgerCloseMeta{}, fmt.Errorf("build ledger upgrade: %w", err)
	}
	return xdr.LedgerCloseMeta{
		V: 1,
		V1: &xdr.LedgerCloseMetaV1{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					LedgerSeq: xdr.Uint32(ledgerSeq),
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(closeUnix)},
				},
			},
			TxSet: xdr.GeneralizedTransactionSet{V: 1, V1TxSet: &xdr.TransactionSetV1{}},
			UpgradesProcessing: []xdr.UpgradeEntryMeta{{
				Upgrade: upgrade,
				Changes: changes,
			}},
		},
	}, nil
}

// FoldBronzeToSummaries folds the synthetic bronze through the exact relay path —
// extract contract_data changes, decode to typed Blend state, transform to gold —
// and returns the resulting position summaries. The pool and oracle are both
// registered as owned so the oracle's price entries reach the decoder, which is
// what the live registry does once it discovers the pool's oracle binding.
func FoldBronzeToSummaries(rawMeta []byte, poolContract, oracleContract string, ledgerSeq int64) ([]bindings.PositionSummary, error) {
	gate, prior, err := syntheticFixtureGate(rawMeta, poolContract, oracleContract)
	if err != nil {
		return nil, err
	}
	adapter, err := blend.New(blend.Config{V2WasmHashes: map[string]struct{}{syntheticPoolBuild: {}}})
	if err != nil {
		return nil, fmt.Errorf("new blend adapter: %w", err)
	}
	adapter.RegisterContracts(poolContract, oracleContract)

	projector, err := relaystate.NewProjector(adapter, gate, networkPassphrase())
	if err != nil {
		return nil, err
	}
	ledgerState, err := projector.Project(prior, rawMeta, ledgerSeq)
	if err != nil {
		return nil, fmt.Errorf("project synthetic bronze: %w", err)
	}
	output, err := adapter.Transform(bindings.TransformInput{
		LedgerSeq: ledgerSeq,
		State:     ledgerState,
	})
	if err != nil {
		return nil, fmt.Errorf("transform folded state: %w", err)
	}
	return output.Summaries, nil
}

// networkPassphrase is the testnet passphrase. The fixture carries no
// transactions, so it is never used to hash anything; it only satisfies the
// change reader's signature.
// syntheticPoolBuild stands in for the pool build of the synthetic bronze,
// which writes the pool's storage but not its contract instance.
const syntheticPoolBuild = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e"

// syntheticFixtureGate is the version gate for folding the SYNTHETIC bronze
// only (it is never used by the relay): it approves exactly the fixture's
// builds — the stand-in pool build, carried in by a prior state as a hydrated
// pool would carry it, and the oracle build the fixture's oracle instance
// names.
func syntheticFixtureGate(rawMeta []byte, poolContract, oracleContract string) (*versions.Gate, *bindings.LedgerState, error) {
	changes, _, err := relaystate.ExtractContractDataChanges(networkPassphrase(), rawMeta)
	if err != nil {
		return nil, nil, err
	}
	allowances := []versions.Allowance{{Role: versions.RolePool, Hash: syntheticPoolBuild, Name: "synthetic pool", Evidence: "synthetic test fixture"}}
	for _, c := range changes {
		if c.ContractID != oracleContract || c.ValueXDR == nil {
			continue
		}
		if exec := versions.ExecutableOf(*c.ValueXDR); exec != "" && exec != versions.StellarAsset {
			allowances = append(allowances, versions.Allowance{Role: versions.RoleOracle, Hash: string(exec), Name: "fixture oracle", Evidence: "synthetic test fixture"})
			break
		}
	}
	policy, err := versions.NewPolicy("blend", allowances)
	if err != nil {
		return nil, nil, err
	}
	gate, err := versions.NewGate(policy)
	if err != nil {
		return nil, nil, err
	}
	if err := gate.Bind(versions.RolePool, poolContract); err != nil {
		return nil, nil, err
	}
	if err := gate.Bind(versions.RoleOracle, oracleContract); err != nil {
		return nil, nil, err
	}
	prior := &bindings.LedgerState{
		Pools:  []contracts.PoolState{{ContractID: poolContract, WasmHash: syntheticPoolBuild}},
		Builds: map[string]bindings.ContractBuild{poolContract: {Executable: syntheticPoolBuild}},
	}
	return gate, prior, nil
}

func networkPassphrase() string {
	return "Test SDF Network ; September 2015"
}

// --- ScVal / close-meta construction helpers ------------------------------

func loadOracleLayout(path string) (*oracleLayout, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read oracle layout %s: %w", path, err)
	}
	var layout oracleLayout
	if err := json.Unmarshal(b, &layout); err != nil {
		return nil, fmt.Errorf("decode oracle layout %s: %w", path, err)
	}
	return &layout, nil
}

func loadGroundTruthFile(path string) (*groundTruthFile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read ground truth %s: %w", path, err)
	}
	var gt groundTruthFile
	if err := json.Unmarshal(b, &gt); err != nil {
		return nil, fmt.Errorf("decode ground truth %s: %w", path, err)
	}
	if len(gt.Wallets) == 0 {
		return nil, fmt.Errorf("ground truth %s has no wallets", path)
	}
	return &gt, nil
}

func createdChange(entry xdr.ContractDataEntry) xdr.LedgerEntryChange {
	led := xdr.LedgerEntry{
		LastModifiedLedgerSeq: xdr.Uint32(syntheticLedgerSeq),
		Data: xdr.LedgerEntryData{
			Type:         xdr.LedgerEntryTypeContractData,
			ContractData: &entry,
		},
	}
	return xdr.LedgerEntryChange{
		Type:    xdr.LedgerEntryChangeTypeLedgerEntryCreated,
		Created: &led,
	}
}

func contractDataEntry(contract xdr.ScAddress, key, val xdr.ScVal, durability xdr.ContractDataDurability) xdr.ContractDataEntry {
	return xdr.ContractDataEntry{
		Contract:   contract,
		Key:        key,
		Durability: durability,
		Val:        val,
	}
}

// contractDataKeyScVal pulls the inner contract_data key ScVal out of a captured
// full ledger key (the oracle instance key is stored that way).
func contractDataKeyScVal(b64 string) (xdr.ScVal, error) {
	var lk xdr.LedgerKey
	if err := xdr.SafeUnmarshalBase64(b64, &lk); err != nil {
		return xdr.ScVal{}, fmt.Errorf("decode ledger key: %w", err)
	}
	if lk.ContractData == nil {
		return xdr.ScVal{}, fmt.Errorf("ledger key is not contract_data")
	}
	return lk.ContractData.Key, nil
}

func scValFromBase64(b64 string) (xdr.ScVal, error) {
	var sv xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(b64, &sv); err != nil {
		return xdr.ScVal{}, fmt.Errorf("decode scval: %w", err)
	}
	return sv, nil
}

func scvSymbol(s string) xdr.ScVal {
	sym := xdr.ScSymbol(s)
	return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym}
}

func scvU32(v uint32) xdr.ScVal {
	u := xdr.Uint32(v)
	return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &u}
}

func scvAddress(addr xdr.ScAddress) xdr.ScVal {
	a := addr
	return xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &a}
}

func scvVec(items []xdr.ScVal) xdr.ScVal {
	vec := xdr.ScVec(items)
	pv := &vec
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &pv}
}

func scvMap(entries []xdr.ScMapEntry) xdr.ScVal {
	m := xdr.ScMap(entries)
	pm := &m
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &pm}
}

// scvI128FromString encodes a base-10 integer string as a 128-bit ScVal, the way
// Blend stores rates, factors and token balances on chain.
func scvI128FromString(s string) (xdr.ScVal, error) {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return xdr.ScVal{}, fmt.Errorf("not a base-10 integer: %q", s)
	}
	parts := int128Parts(n)
	return xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &parts}, nil
}

// int128Parts splits a big.Int into the high/low 64-bit halves of a signed
// 128-bit value, two's-complement for negatives.
func int128Parts(v *big.Int) xdr.Int128Parts {
	mod := new(big.Int).Lsh(big.NewInt(1), 128)
	n := new(big.Int).Mod(v, mod)
	loMask := new(big.Int).SetUint64(^uint64(0))
	lo := new(big.Int).And(n, loMask).Uint64()
	hi := new(big.Int).Rsh(n, 64).Uint64()
	return xdr.Int128Parts{Hi: xdr.Int64(int64(hi)), Lo: xdr.Uint64(lo)}
}

func contractScAddress(contractID string) (xdr.ScAddress, error) {
	raw, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		return xdr.ScAddress{}, fmt.Errorf("decode contract id %s: %w", contractID, err)
	}
	var cid xdr.ContractId
	copy(cid[:], raw)
	return xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &cid}, nil
}

func accountScAddress(accountID string) (xdr.ScAddress, error) {
	aid, err := xdr.AddressToAccountId(accountID)
	if err != nil {
		return xdr.ScAddress{}, fmt.Errorf("decode account id %s: %w", accountID, err)
	}
	return xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &aid}, nil
}

func sortMapEntriesByU32(entries []xdr.ScMapEntry) {
	sort.SliceStable(entries, func(i, j int) bool {
		return uint32(*entries[i].Key.U32) < uint32(*entries[j].Key.U32)
	})
}

func isPositiveRaw(s string) bool {
	if s == "" {
		return false
	}
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return false
	}
	return n.Sign() > 0
}

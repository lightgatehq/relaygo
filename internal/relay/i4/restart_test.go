package i4

import (
	"errors"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"math/big"
	"strconv"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/shopspring/decimal"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// TestRelayRestart_ConfigReloadResolvesValuation is the RED->GREEN proof of the
// relay-restart fix, frozen as a golden regression fixture.
//
// The bug: on a live restart the in-memory fold accumulator (priorState) is nil,
// but the cursor is far past the oracle's deploy ledger. The oracle's asset->index
// map and its prices (written at deploy / on set_price, not re-emitted every ledger)
// are therefore empty, so every reserve resolves no price and every health factor
// goes null — and a re-folded reserve/user then overwrites good gold with the
// null-priced snapshot.
//
// The test folds a full deploy/floor ledger (config + prices + data), captures the
// adapter's config records (oracle map, oracle PRICES, pool + reserve config), and
// then folds a later activity ledger that carries ResData + positions but NO PRICES
// and NO config — the exact shape of a post-restart ledger where no set_price has
// arrived yet:
//
//   - GREEN (fix): seed priorState by hydrating the persisted config INCLUDING the
//     reloaded prices, then fold the price-less activity ledger. Prices come from the
//     reload (not from a set_price on this ledger) and the reloaded map+config resolve
//     the cross-asset health factor immediately — no null-HF window.
//   - RED (pre-fix): fold the same ledger with a nil prior (no reload). No map, no
//     prices, no config — the health factor is null, the durable bug.
func TestRelayRestart_ConfigReloadResolvesValuation(t *testing.T) {
	layout, err := loadOracleLayout(oracleLayoutPath)
	if err != nil {
		t.Fatalf("load oracle layout: %v", err)
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble floor bronze: %v", err)
	}

	newAdapter := func() *blend.Adapter {
		t.Helper()
		a, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
		if err != nil {
			t.Fatalf("new adapter: %v", err)
		}
		a.RegisterContracts(bronze.PoolContract, bronze.OracleContract)
		return a
	}

	floorSeq := bronze.LedgerSeq
	restartSeq := floorSeq + 100

	// --- 1. Fold the deploy/floor ledger; capture config records + baseline HF. ---
	floorAdapter := newAdapter()
	floorProjector := mustProjector(floorAdapter, networkPassphrase())
	floorState, configRecords, err := floorProjector.ProjectWithConfig(seededFixturePool(bronze.PoolContract), bronze.RawMeta, floorSeq)
	if err != nil {
		t.Fatalf("project floor: %v", err)
	}
	if len(configRecords) == 0 {
		t.Fatal("floor fold emitted no config records to persist")
	}
	floorHF := jasonHealthFactor(t, floorAdapter, floorState, floorSeq)
	if floorHF == "" {
		t.Fatal("floor fold did not value the cross-asset wallet (baseline broken)")
	}
	assertHFMatchesGroundTruth(t, "floor", floorHF, gt)

	// --- 2. Build the later post-restart activity ledger: ResData + positions but
	// NO prices and NO config. Valuation on this ledger can only resolve if the
	// prices were reloaded (no set_price arrives here). ---
	assetIndex := map[string]int64{}
	for i, asset := range layout.IndexToAsset {
		assetIndex[asset] = int64(i)
	}
	activityMeta := buildActivityLedger(t, layout, gt, assetIndex, restartSeq, false /* no prices */)

	// --- 3. RED: restart WITHOUT config reload (nil prior) → null HF. ---
	redAdapter := newAdapter()
	redProjector := mustProjector(redAdapter, networkPassphrase())
	// With contract-version enforcement the unhydrated restart no longer
	// folds at all: the pool's build is unknown to the fold (no instance in
	// this ledger, nothing hydrated), so the ledger is refused as a missing
	// version instead of folding to a null health factor.
	_, err = redProjector.Project(nil, activityMeta, restartSeq)
	var refused *versions.RefusedError
	if !errors.As(err, &refused) || refused.Reason != versions.ReasonMissing || refused.Contract != bronze.PoolContract {
		t.Fatalf("RED expectation broken: an unhydrated restart must refuse the pool as a missing version, got %v", err)
	}

	// --- 4. GREEN: restart WITH config reload (hydrated seed) → HF resolves. ---
	greenAdapter := newAdapter()
	// The adapter owns hydration (it satisfies bindings.ConfigStateful); the relay
	// reloads persisted records and hands them here on cold start.
	var _ bindings.ConfigStateful = greenAdapter
	seed, err := greenAdapter.HydrateConfig(configRecords)
	if err != nil {
		t.Fatalf("hydrate config: %v", err)
	}
	// The relay hydrates the verified builds alongside the config (they
	// persist in relay_contract_builds): the pool's build as of the floor.
	seed.Builds = floorState.Builds
	greenProjector := mustProjector(greenAdapter, networkPassphrase())
	greenState, err := greenProjector.Project(seed, activityMeta, restartSeq)
	if err != nil {
		t.Fatalf("project green (seeded prior): %v", err)
	}
	greenHF := jasonHealthFactor(t, greenAdapter, greenState, restartSeq)
	if greenHF == "" {
		t.Fatal("GREEN expectation broken: with config reload the health factor must resolve, got null")
	}
	assertHFMatchesGroundTruth(t, "restart+reload", greenHF, gt)

	// --- 5. No-null-overwrite (ResData axis): every reserve emitted after reload
	// carries real folded data AND resolves to a non-zero total — the emit-guard
	// skips config-only reserves, so a restart never writes a zero-valued reserve
	// snapshot over good gold. The fixture emits full ResData (b/d rate AND supply),
	// so a zero-valued reserve cannot slip past reserveHasFoldedData unnoticed. ---
	greenOut, err := greenAdapter.Transform(bindings.TransformInput{LedgerSeq: restartSeq, State: greenState})
	if err != nil {
		t.Fatalf("transform green: %v", err)
	}
	nonZeroTotals := 0
	for _, r := range greenOut.Reserves {
		if r.Metadata["b_rate"] == "" {
			t.Fatalf("reserve %s emitted after restart without folded data (would overwrite gold)", short(r.AssetID))
		}
		if isPositiveRaw(r.TotalSupplied) || isPositiveRaw(r.TotalBorrowed) {
			nonZeroTotals++
		}
	}
	if nonZeroTotals == 0 {
		t.Fatal("every reloaded reserve resolved to zero totals — the fixture is not exercising real ResData")
	}
	t.Logf("RED (nil prior) health factor: null;  GREEN (config reload) health factor: %s (expected ~%s); %d reserves with non-zero totals",
		greenHF, jasonExpectedHF(gt), nonZeroTotals)
}

// TestRelayRestart_PriceUnavailableSuppressesSummary is the price-axis guard: the
// reviewer's reproduction of the merge-blocker. It reloads config with the oracle
// MAP present but PRICES missing, folds a price-less activity ledger, and asserts
// no null-HF summary is written over good gold — the account is suppressed
// (stale-but-safe) exactly as the ResData axis is. RED on the map-only-suppression
// code (a null HF was emitted), GREEN with the price-axis predicate.
func TestRelayRestart_PriceUnavailableSuppressesSummary(t *testing.T) {
	layout, err := loadOracleLayout(oracleLayoutPath)
	if err != nil {
		t.Fatalf("load oracle layout: %v", err)
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble floor bronze: %v", err)
	}
	newAdapter := func() *blend.Adapter {
		t.Helper()
		a, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
		if err != nil {
			t.Fatalf("new adapter: %v", err)
		}
		a.RegisterContracts(bronze.PoolContract, bronze.OracleContract)
		return a
	}

	floorSeq := bronze.LedgerSeq
	restartSeq := floorSeq + 100

	// Floor fold → the full config records (map + prices + pool + reserve).
	floorProjector := mustProjector(newAdapter(), networkPassphrase())
	floorState, configRecords, err := floorProjector.ProjectWithConfig(seededFixturePool(bronze.PoolContract), bronze.RawMeta, floorSeq)
	if err != nil {
		t.Fatalf("project floor: %v", err)
	}

	assetIndex := map[string]int64{}
	for i, asset := range layout.IndexToAsset {
		assetIndex[asset] = int64(i)
	}
	// A post-restart activity ledger with ResData + positions but NO set_price: the
	// only way valuation could resolve is a reloaded price.
	activityMeta := buildActivityLedger(t, layout, gt, assetIndex, restartSeq, false)

	// foldWithSeed reloads the given records, folds the activity ledger, and returns
	// the emitted summaries.
	foldWithSeed := func(t *testing.T, records []bindings.ConfigRecord) []bindings.PositionSummary {
		t.Helper()
		adapter := newAdapter()
		seed, err := adapter.HydrateConfig(records)
		if err != nil {
			t.Fatalf("hydrate: %v", err)
		}
		seed.Builds = floorState.Builds // hydrated with the config, as the relay does
		state, err := mustProjector(adapter, networkPassphrase()).Project(seed, activityMeta, restartSeq)
		if err != nil {
			t.Fatalf("project activity: %v", err)
		}
		out, err := adapter.Transform(bindings.TransformInput{LedgerSeq: restartSeq, State: state})
		if err != nil {
			t.Fatalf("transform: %v", err)
		}
		return out.Summaries
	}

	// assertNoNullHF: no emitted summary carries an empty health factor, and the
	// named cross-asset account is absent (suppressed, not written null).
	assertNoNullHF := func(t *testing.T, summaries []bindings.PositionSummary, mustBeAbsent string) {
		t.Helper()
		for _, s := range summaries {
			if s.HealthFactor == "" {
				t.Fatalf("a price-unavailable reload wrote a NULL-HF summary for %s (must be suppressed)", short(s.Address))
			}
			if s.Address == mustBeAbsent {
				t.Fatalf("cross-asset account %s must be suppressed when its price is unavailable, got HF=%q", short(s.Address), s.HealthFactor)
			}
		}
	}

	// Baseline: with the FULL records (map + prices) the account resolves — proving
	// the activity ledger itself is valuable and the suppression below is caused by
	// the missing price, not a broken fixture.
	t.Run("baseline: full reload resolves the cross-asset account", func(t *testing.T) {
		summaries := foldWithSeed(t, configRecords)
		if summaryFor(summaries, jasonAddress) == nil {
			t.Fatal("baseline: JASON must resolve when prices are reloaded")
		}
	})

	// Case 1 — the price was never re-set after the reload window: the price records
	// are simply absent from the reload set. Every reserve is unpriced -> every
	// account suppressed.
	t.Run("price never re-set (records absent)", func(t *testing.T) {
		mapOnly := filterOutKind(configRecords, "blend.oracle_price")
		assertNoNullHF(t, foldWithSeed(t, mapOnly), jasonAddress)
	})

	// Case 2 — one asset's temporary price entry was evicted: its price record is a
	// tombstone (Removed), which HydrateConfig skips. The cross-asset account holding
	// that asset then has one unpriced leg -> incomplete HF -> suppressed.
	t.Run("temporary price evicted (tombstone skipped on reload)", func(t *testing.T) {
		jasonIdx := firstReserveIndex(t, gt, jasonAddress, assetIndex)
		evictedKey := bronze.OracleContract + "|" + strconv.FormatInt(jasonIdx, 10)
		withEviction := tombstoneEntity(configRecords, "blend.oracle_price", evictedKey)
		assertNoNullHF(t, foldWithSeed(t, withEviction), jasonAddress)
	})
}

func summaryFor(summaries []bindings.PositionSummary, address string) *bindings.PositionSummary {
	for i := range summaries {
		if summaries[i].Address == address {
			return &summaries[i]
		}
	}
	return nil
}

// filterOutKind returns the records with every record of the given kind removed —
// modelling config whose records for a kind were never captured/re-set.
func filterOutKind(records []bindings.ConfigRecord, kind string) []bindings.ConfigRecord {
	out := make([]bindings.ConfigRecord, 0, len(records))
	for _, r := range records {
		if r.Kind != kind {
			out = append(out, r)
		}
	}
	return out
}

// tombstoneEntity turns the record for (kind, entityKey) into a Removed tombstone —
// modelling an evicted temporary entry the reload must skip.
func tombstoneEntity(records []bindings.ConfigRecord, kind, entityKey string) []bindings.ConfigRecord {
	out := make([]bindings.ConfigRecord, 0, len(records))
	for _, r := range records {
		if r.Kind == kind && r.EntityKey == entityKey {
			out = append(out, bindings.ConfigRecord{Kind: kind, EntityKey: entityKey, Ledger: r.Ledger, Removed: true})
			continue
		}
		out = append(out, r)
	}
	return out
}

// firstReserveIndex returns the oracle index of the named wallet's first reserve.
func firstReserveIndex(t *testing.T, gt *groundTruthFile, address string, assetIndex map[string]int64) int64 {
	t.Helper()
	for _, w := range gt.Wallets {
		if w.Address != address {
			continue
		}
		for _, r := range w.Reserves {
			if idx, ok := assetIndex[r.AssetID]; ok {
				return idx
			}
		}
	}
	t.Fatalf("no reserve index found for %s", address)
	return -1
}

// jasonHealthFactor transforms the state and returns the cross-asset JASON wallet's
// folded health factor ("" when null).
func jasonHealthFactor(t *testing.T, adapter *blend.Adapter, state *bindings.LedgerState, ledgerSeq int64) string {
	t.Helper()
	out, err := adapter.Transform(bindings.TransformInput{LedgerSeq: ledgerSeq, State: state})
	if err != nil {
		t.Fatalf("transform: %v", err)
	}
	for _, s := range out.Summaries {
		if s.Address == jasonAddress {
			return s.HealthFactor
		}
	}
	return ""
}

func jasonExpectedHF(gt *groundTruthFile) string {
	for _, w := range gt.Wallets {
		if w.Address == jasonAddress {
			return w.ExpectedHealthFactor
		}
	}
	return ""
}

func assertHFMatchesGroundTruth(t *testing.T, label, hf string, gt *groundTruthFile) {
	t.Helper()
	want := jasonExpectedHF(gt)
	if want == "" {
		t.Fatal("ground truth has no JASON wallet")
	}
	tol := decimal.RequireFromString("0.001")
	if !withinTol(t, want, hf, tol) {
		t.Fatalf("%s: JASON health factor %s diverged from expected %s by more than %s", label, hf, want, tol)
	}
}

// buildActivityLedger assembles a post-restart activity close-meta: one ResData
// entry per reserve (b/d rate) and one Positions entry per wallet — with NO config
// (no oracle instance, no pool Config/ResList, no ResConfig). withPrices controls
// whether the oracle's set_price entries are also emitted: passing false is the
// "no set_price has arrived yet" case, where valuation resolves only if the prices
// were reloaded into priorState (the two-facet oracle persistence).
func buildActivityLedger(t *testing.T, layout *oracleLayout, gt *groundTruthFile, assetIndex map[string]int64, ledgerSeq int64, withPrices bool) []byte {
	t.Helper()

	oracleAddr, err := contractScAddress(layout.OracleContract)
	if err != nil {
		t.Fatalf("oracle address: %v", err)
	}
	poolAddr, err := contractScAddress(layout.PoolContract)
	if err != nil {
		t.Fatalf("pool address: %v", err)
	}

	var changes xdr.LedgerEntryChanges

	// Oracle prices (temporary entries) — only when the caller wants a set_price on
	// this ledger. The restart proof passes false, so prices must come from reload.
	if withPrices {
		for _, asset := range layout.Assets {
			key, err := scValFromBase64(asset.StoredKeyXDRB64)
			if err != nil {
				t.Fatalf("price key %s: %v", asset.AssetID, err)
			}
			val, err := scValFromBase64(asset.StoredValXDRB64)
			if err != nil {
				t.Fatalf("price value %s: %v", asset.AssetID, err)
			}
			changes = append(changes, createdChange(contractDataEntry(oracleAddr, key, val, xdr.ContractDataDurabilityTemporary)))
		}
	}

	// FULL ResData per reserve — b/d rate AND b/d supply — so a reloaded reserve
	// resolves to non-zero totals, not a zero that slips past reserveHasFoldedData
	// (which is satisfied by b_rate alone). The pool-level supplies are the sum of
	// the wallets' b/d tokens for that asset.
	reserves, order, err := collectReserves(gt, assetIndex)
	if err != nil {
		t.Fatalf("collect reserves: %v", err)
	}
	bSupplyByAsset := map[string]*big.Int{}
	dSupplyByAsset := map[string]*big.Int{}
	for _, w := range gt.Wallets {
		for _, r := range w.Reserves {
			if bSupplyByAsset[r.AssetID] == nil {
				bSupplyByAsset[r.AssetID] = big.NewInt(0)
				dSupplyByAsset[r.AssetID] = big.NewInt(0)
			}
			if n, ok := new(big.Int).SetString(r.BTokensRaw, 10); ok {
				bSupplyByAsset[r.AssetID].Add(bSupplyByAsset[r.AssetID], n)
			}
			if n, ok := new(big.Int).SetString(r.DTokensRaw, 10); ok {
				dSupplyByAsset[r.AssetID].Add(dSupplyByAsset[r.AssetID], n)
			}
		}
	}
	for _, assetID := range order {
		r := reserves[assetID]
		assetAddr, err := contractScAddress(assetID)
		if err != nil {
			t.Fatalf("reserve asset %s: %v", assetID, err)
		}
		bRate, err := scvI128FromString(r.bRateRaw)
		if err != nil {
			t.Fatalf("b_rate %s: %v", assetID, err)
		}
		dRate, err := scvI128FromString(r.dRateRaw)
		if err != nil {
			t.Fatalf("d_rate %s: %v", assetID, err)
		}
		bSupply, err := scvI128FromString(bSupplyByAsset[assetID].String())
		if err != nil {
			t.Fatalf("b_supply %s: %v", assetID, err)
		}
		dSupply, err := scvI128FromString(dSupplyByAsset[assetID].String())
		if err != nil {
			t.Fatalf("d_supply %s: %v", assetID, err)
		}
		dataKey := scvVec([]xdr.ScVal{scvSymbol(symResData), scvAddress(assetAddr)})
		dataVal := scvMap([]xdr.ScMapEntry{
			{Key: scvSymbol("b_rate"), Val: bRate},
			{Key: scvSymbol("b_supply"), Val: bSupply},
			{Key: scvSymbol("d_rate"), Val: dRate},
			{Key: scvSymbol("d_supply"), Val: dSupply},
		})
		changes = append(changes, createdChange(contractDataEntry(poolAddr, dataKey, dataVal, xdr.ContractDataDurabilityPersistent)))
	}

	// One Positions entry per wallet (collateral / liabilities by reserve index).
	for _, w := range gt.Wallets {
		userAddr, err := accountScAddress(w.Address)
		if err != nil {
			t.Fatalf("wallet %s address: %v", w.Name, err)
		}
		collateral := make([]xdr.ScMapEntry, 0, len(w.Reserves))
		liabilities := make([]xdr.ScMapEntry, 0, len(w.Reserves))
		for _, r := range w.Reserves {
			idx, ok := assetIndex[r.AssetID]
			if !ok {
				t.Fatalf("wallet %s reserve %s has no oracle index", w.Name, r.AssetID)
			}
			if isPositiveRaw(r.BTokensRaw) {
				amount, err := scvI128FromString(r.BTokensRaw)
				if err != nil {
					t.Fatalf("wallet %s b_tokens: %v", w.Name, err)
				}
				collateral = append(collateral, xdr.ScMapEntry{Key: scvU32(uint32(idx)), Val: amount})
			}
			if isPositiveRaw(r.DTokensRaw) {
				amount, err := scvI128FromString(r.DTokensRaw)
				if err != nil {
					t.Fatalf("wallet %s d_tokens: %v", w.Name, err)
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

	lcm, err := wrapInCloseMeta(changes, ledgerSeq, 1_700_000_000+ledgerSeq)
	if err != nil {
		t.Fatalf("wrap close meta: %v", err)
	}
	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal close meta: %v", err)
	}
	return raw
}

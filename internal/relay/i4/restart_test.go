package i4

import (
	"testing"

	blendadapter "github.com/daccred/lidapters/adapters/blend"
	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/shopspring/decimal"
	"github.com/stellar/go-stellar-sdk/xdr"

	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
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

	newAdapter := func() *blendadapter.Adapter {
		t.Helper()
		a, err := blendadapter.New(blendadapter.Config{AllowUnknownV2: true})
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
	floorProjector := relaystate.NewProjector(floorAdapter, networkPassphrase())
	floorState, configRecords, err := floorProjector.ProjectWithConfig(nil, bronze.RawMeta, floorSeq)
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
	redProjector := relaystate.NewProjector(redAdapter, networkPassphrase())
	redState, err := redProjector.Project(nil, activityMeta, restartSeq)
	if err != nil {
		t.Fatalf("project red (nil prior): %v", err)
	}
	if hf := jasonHealthFactor(t, redAdapter, redState, restartSeq); hf != "" {
		t.Fatalf("RED expectation broken: without config reload the health factor must be "+
			"null (the bug), got %q", hf)
	}

	// --- 4. GREEN: restart WITH config reload (hydrated seed) → HF resolves. ---
	greenAdapter := newAdapter()
	// The adapter owns hydration (it satisfies contractsv1.ConfigStateful); the relay
	// reloads persisted records and hands them here on cold start.
	var _ contractsv1.ConfigStateful = greenAdapter
	seed, err := greenAdapter.HydrateConfig(configRecords)
	if err != nil {
		t.Fatalf("hydrate config: %v", err)
	}
	greenProjector := relaystate.NewProjector(greenAdapter, networkPassphrase())
	greenState, err := greenProjector.Project(seed, activityMeta, restartSeq)
	if err != nil {
		t.Fatalf("project green (seeded prior): %v", err)
	}
	greenHF := jasonHealthFactor(t, greenAdapter, greenState, restartSeq)
	if greenHF == "" {
		t.Fatal("GREEN expectation broken: with config reload the health factor must resolve, got null")
	}
	assertHFMatchesGroundTruth(t, "restart+reload", greenHF, gt)

	// --- 5. No-null-overwrite: every reserve emitted after reload carries real
	// (non-empty) data — the emit-guard skips config-only reserves, so a restart
	// never writes a zero-valued reserve snapshot over good gold. ---
	greenOut, err := greenAdapter.Transform(contractsv1.TransformInput{LedgerSeq: restartSeq, State: greenState})
	if err != nil {
		t.Fatalf("transform green: %v", err)
	}
	for _, r := range greenOut.Reserves {
		if r.Metadata["b_rate"] == "" {
			t.Fatalf("reserve %s emitted after restart without folded data (would overwrite gold)", short(r.AssetID))
		}
	}
	t.Logf("RED (nil prior) health factor: null;  GREEN (config reload) health factor: %s (expected ~%s)",
		greenHF, jasonExpectedHF(gt))
}

// jasonHealthFactor transforms the state and returns the cross-asset JASON wallet's
// folded health factor ("" when null).
func jasonHealthFactor(t *testing.T, adapter *blendadapter.Adapter, state *contractsv1.LedgerState, ledgerSeq int64) string {
	t.Helper()
	out, err := adapter.Transform(contractsv1.TransformInput{LedgerSeq: ledgerSeq, State: state})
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

	// One ResData entry per reserve the ground truth references (b/d rate only —
	// the data half; ResConfig factors come from the reloaded config).
	reserves, order, err := collectReserves(gt, assetIndex)
	if err != nil {
		t.Fatalf("collect reserves: %v", err)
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
		dataKey := scvVec([]xdr.ScVal{scvSymbol(symResData), scvAddress(assetAddr)})
		dataVal := scvMap([]xdr.ScMapEntry{
			{Key: scvSymbol("b_rate"), Val: bRate},
			{Key: scvSymbol("d_rate"), Val: dRate},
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

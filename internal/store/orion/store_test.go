package orion

import (
	"testing"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
)

func TestSummaryMetadataMapParsesPoolBreakdownAndBooleans(t *testing.T) {
	t.Parallel()

	mapped := summaryMetadataMap(map[string]string{
		"risk_semantics":  "blend_pool_isolated",
		"net_apy_partial": "true",
		"pool_breakdown":  `{"CPOOL":{"health_factor":"0","apr_partial":true}}`,
	}, nil)

	if v, ok := mapped["net_apy_partial"].(bool); !ok || !v {
		t.Fatalf("expected net_apy_partial to be boolean true")
	}
	pb, ok := mapped["pool_breakdown"].(map[string]any)
	if !ok {
		t.Fatalf("expected parsed pool_breakdown object")
	}
	if _, ok := pb["CPOOL"]; !ok {
		t.Fatalf("expected CPOOL in pool_breakdown")
	}
}

func TestSummaryMetadataMapPrefersStructuredMetadata(t *testing.T) {
	t.Parallel()

	mapped := summaryMetadataMap(map[string]string{
		"pool_breakdown": `{"CPOOL":{"health_factor":"0"}}`,
	}, map[string]any{
		"pool_breakdown": map[string]any{
			"CPOOL": map[string]any{
				"liquidation_price_scenarios": map[string]string{"CASSET": "1.25"},
			},
		},
	})

	pb, ok := mapped["pool_breakdown"].(map[string]any)
	if !ok {
		t.Fatalf("expected structured pool_breakdown object")
	}
	pool, ok := pb["CPOOL"].(map[string]any)
	if !ok {
		t.Fatalf("expected CPOOL object")
	}
	if _, ok := pool["liquidation_price_scenarios"]; !ok {
		t.Fatalf("expected structured liquidation scenarios")
	}
}

func TestAdapterHealthForWriteDegradesWhenStateProducesNoNormalizedOutput(t *testing.T) {
	t.Parallel()

	status, errText := adapterHealthForWrite(AdapterLedgerWrite{
		Output:         &contractsv1.TransformOutput{},
		StatePoolCount: 4,
		StateUserCount: 24,
	})

	if status != "degraded" {
		t.Fatalf("expected degraded, got %s", status)
	}
	if errText == "" {
		t.Fatal("expected degradation reason")
	}
}

func TestAdapterHealthForWriteHealthyWithNormalizedOutput(t *testing.T) {
	t.Parallel()

	status, errText := adapterHealthForWrite(AdapterLedgerWrite{
		Output: &contractsv1.TransformOutput{
			Reserves: []contractsv1.Reserve{{AssetID: "CASSET"}},
		},
		StatePoolCount: 1,
	})

	if status != "healthy" || errText != "" {
		t.Fatalf("expected healthy without reason, got %s %q", status, errText)
	}
}

func TestReserveAssetDecimalsRejectsBlendZeroSentinel(t *testing.T) {
	t.Parallel()

	if _, ok := reserveAssetDecimals("blend", "0"); ok {
		t.Fatal("expected zero decimals to be treated as unavailable for blend")
	}

	decimals, ok := reserveAssetDecimals("blend", "7")
	if !ok || decimals != 7 {
		t.Fatalf("expected decimals=7, ok=true, got %d %t", decimals, ok)
	}
}

func TestReserveOraclePriceTreatsBlendZeroAsUnavailable(t *testing.T) {
	t.Parallel()

	meta := map[string]any{"oracle_price_usd": "0"}
	if price := reserveOraclePrice("blend", meta, "0"); price != "" {
		t.Fatalf("expected empty price, got %q", price)
	}
	if v, ok := meta["oracle_price_unavailable"].(bool); !ok || !v {
		t.Fatalf("expected oracle_price_unavailable=true, got %#v", meta["oracle_price_unavailable"])
	}
	if meta["oracle_price_usd"] != nil {
		t.Fatalf("expected oracle_price_usd=null, got %#v", meta["oracle_price_usd"])
	}
}

func TestSanitizeBlendPositionMetadataNullsZeroSentinels(t *testing.T) {
	t.Parallel()

	meta := map[string]any{
		"oracle_price_usd": "0",
		"oracle_price":     "0.0000",
		"c_factor":         "0",
		"l_factor":         "0",
	}
	sanitizeBlendPositionMetadata("blend", meta)

	for _, key := range []string{"oracle_price_usd", "oracle_price", "c_factor", "l_factor"} {
		if meta[key] != nil {
			t.Fatalf("expected %s to be null, got %#v", key, meta[key])
		}
	}
}

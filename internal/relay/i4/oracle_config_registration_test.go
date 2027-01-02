package i4

import (
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/shopspring/decimal"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/relay"
)

// TestOracleRegistrationDrivenByRunConfig is the Cause-A regression. The I4
// correctness leg registers the oracle inline via RegisterContracts, which masks
// that no run config lists oracle_contracts — so a real relay run filters the
// oracle's price contract_data out before decode and serves a null health factor
// for every position. This drives registration through relay.NewRegistry (the
// production wire) instead, folds the synthetic bronze through the registry's own
// projector + adapter, and asserts valuation is live ONLY when the oracle is in
// the config. It is DB-free so it runs on the default `go test ./...`, unlike the
// docker-gated correctness leg whose green was the false pass.
func TestOracleRegistrationDrivenByRunConfig(t *testing.T) {
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble synthetic bronze: %v", err)
	}
	gt, err := loadGroundTruthFile(groundTruthPath)
	if err != nil {
		t.Fatalf("load ground truth: %v", err)
	}

	// foldThroughConfig builds a registry from a run config (NOT inline
	// RegisterContracts), then folds the synthetic bronze through that registry's
	// projector + adapter — the exact owned-change filtering a live relay applies.
	foldThroughConfig := func(t *testing.T, oracleContracts []string) *bindings.TransformOutput {
		t.Helper()
		cfg := config.RelayRegistryConfig{Blend: config.RelayBlendConfig{
			Enabled:         true,
			AdapterID:       "blend",
			ProtocolID:      "blend",
			ContractIDs:     config.ContractRefs(bronze.PoolContract),
			OracleContracts: config.ContractRefs(oracleContracts...),
		}}
		// A nil pool is fine: the resolver only touches it on a discovery refresh
		// this fold never triggers.
		reg, err := relay.NewRegistryWithVersions(cfg, nil, networkPassphrase(), cvtest.Allowlist())
		if err != nil {
			t.Fatalf("new registry: %v", err)
		}
		registration, ok := reg.Get("blend")
		if !ok {
			t.Fatal("expected a blend adapter registration")
		}
		ledgerState, err := registration.Projector.Project(seededFixturePool(bronze.PoolContract), bronze.RawMeta, bronze.LedgerSeq)
		if err != nil {
			t.Fatalf("project synthetic bronze: %v", err)
		}
		output, err := registration.Adapter.Transform(bindings.TransformInput{
			LedgerSeq: bronze.LedgerSeq,
			State:     ledgerState,
		})
		if err != nil {
			t.Fatalf("transform folded state: %v", err)
		}
		return output
	}

	t.Run("oracle in run config yields non-null valuation", func(t *testing.T) {
		out := foldThroughConfig(t, []string{bronze.OracleContract})

		tol := decimal.RequireFromString(valuationTolerance)
		sawCrossAsset := false
		for _, w := range gt.Wallets {
			if !w.CrossAsset {
				continue
			}
			sawCrossAsset = true
			hf := summaryHealthFactor(out, w.Address)
			if hf == "" {
				t.Fatalf("%s: health factor null with the oracle registered via config", w.Name)
			}
			if err := assertWithinTolerance(w.Name+" health_factor", w.ExpectedHealthFactor, hf, tol); err != nil {
				t.Fatalf("config-driven fold diverged from ground truth: %v", err)
			}
		}
		if !sawCrossAsset {
			t.Fatal("ground truth has no cross-asset wallet; the price-sensitive assertion would be vacuous")
		}
		if !hasPricedUSDValue(out) {
			t.Fatal("expected at least one position carrying a non-null usd value")
		}
	})

	t.Run("oracle absent from run config yields null valuation", func(t *testing.T) {
		// The live default before Cause-A was fixed: with no oracle_contracts the
		// projector filters the oracle's price contract_data before decode, so every
		// reserve loses its price and every health factor goes null.
		out := foldThroughConfig(t, nil)
		for _, w := range gt.Wallets {
			if hf := summaryHealthFactor(out, w.Address); hf != "" {
				t.Fatalf("%s: expected a null health factor without the oracle registered, got %q", w.Name, hf)
			}
		}
		if hasPricedUSDValue(out) {
			t.Fatal("expected no priced position without the oracle registered")
		}
	})
}

func summaryHealthFactor(out *bindings.TransformOutput, address string) string {
	for _, s := range out.Summaries {
		if s.Address == address {
			return s.HealthFactor
		}
	}
	return ""
}

func hasPricedUSDValue(out *bindings.TransformOutput) bool {
	for _, p := range out.Positions {
		if p.USDValue != "" {
			return true
		}
	}
	return false
}

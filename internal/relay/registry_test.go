package relay

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/config"
)

// TestOracleContractsRegisteredAsOwned proves the relay-side wire that lets a
// reserve ever receive an oracle price: an oracle listed in oracle_contracts is
// seeded into the adapter's owned set at registry build, so its contract_data
// survives the projector's OwnsContract filter and reaches the price decoder.
func TestOracleContractsRegisteredAsOwned(t *testing.T) {
	t.Parallel()

	const oracleID = "CCSXSQDUZLCRIGRWLCYK3F547PLBGSFTUVJRQCIXRO2ZDI3VIZKN3NH2"

	cfg := config.RelayRegistryConfig{
		Blend: config.RelayBlendConfig{
			Enabled:         true,
			AdapterID:       "blend",
			ProtocolID:      "blend",
			ContractIDs:     config.ContractRefs("CANNO5MLDIANFGZBIFUAYLY2GZLMJOVQKIGBEGWYWQRCRR3QYKEKJAXU"),
			OracleContracts: config.ContractRefs(oracleID),
		},
	}

	// A nil pool is fine here: the resolver only touches it on discovery refresh,
	// which this ownership assertion never triggers.
	reg, err := NewRegistry(cfg, nil, "Test SDF Network ; September 2015")
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	registration, ok := reg.Get("blend")
	if !ok {
		t.Fatal("expected a blend adapter registration")
	}

	owner, ok := registration.Adapter.(interface{ OwnsContract(string) bool })
	if !ok {
		t.Fatal("adapter does not expose OwnsContract")
	}
	if !owner.OwnsContract(oracleID) {
		t.Fatalf("expected oracle %s to be owned by the adapter after registration", oracleID)
	}
}

func TestContractsTrackedCountsUniqueContracts(t *testing.T) {
	t.Parallel()

	reg := &AdapterRegistration{
		ContractIDs: map[string]struct{}{
			"C1": {},
			"C2": {},
		},
		FactoryContract: map[string]struct{}{
			"C2": {},
			"C3": {},
		},
	}

	if got := reg.ContractsTracked(); got != 3 {
		t.Fatalf("expected 3 tracked contracts, got %d", got)
	}
}

func TestMatchesContractUsesDiscoveredResolver(t *testing.T) {
	t.Parallel()

	reg := &AdapterRegistration{
		ContractIDs: map[string]struct{}{
			"STATIC": {},
		},
		ContractResolver: &BlendContractResolver{
			staticIDs: map[string]struct{}{
				"STATIC": {},
			},
			discovered: map[string]struct{}{
				"DISCOVERED": {},
			},
		},
	}

	if !reg.MatchesContract("STATIC") {
		t.Fatal("expected static contract to match")
	}
	if !reg.MatchesContract("DISCOVERED") {
		t.Fatal("expected discovered contract to match")
	}
	if reg.MatchesContract("UNKNOWN") {
		t.Fatal("did not expect unknown contract to match")
	}
	if got := reg.ContractsTracked(); got != 2 {
		t.Fatalf("expected 2 tracked contracts with resolver, got %d", got)
	}
}

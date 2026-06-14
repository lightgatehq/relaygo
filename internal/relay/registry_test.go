package relay

import "testing"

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

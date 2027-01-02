package relay

import (
	"context"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"io"
	"log/slog"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/aquarius"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// poolInstanceChange builds the contract-data write a pool makes to its own
// instance entry, with `TokenShare` naming the LP share token.
func poolInstanceChange(t *testing.T, poolID, shareToken string) bindings.ContractDataChange {
	t.Helper()
	keyXDR, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance})
	if err != nil {
		t.Fatalf("marshal instance key: %v", err)
	}
	sym := xdr.ScSymbol("TokenShare")
	shareAddr := contractScAddress(t, shareToken)
	storage := xdr.ScMap{{
		Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym},
		Val: xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &shareAddr},
	}}
	instance := xdr.ScContractInstance{
		Executable: xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &xdr.Hash{}},
		Storage:    &storage,
	}
	valXDR, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &instance})
	if err != nil {
		t.Fatalf("marshal instance value: %v", err)
	}
	return bindings.ContractDataChange{ContractID: poolID, KeyXDR: keyXDR, ValueXDR: &valXDR}
}

func newAMMRegistration(t *testing.T) (*AdapterRegistration, *aquarius.Adapter) {
	t.Helper()
	adapter, err := aquarius.NewWithConfig(aquarius.Config{AdapterID: "aquarius", Protocol: "aquarius", PoolWasmHashes: map[string]string{cvtest.FixtureBuild: "constant_product"}})
	if err != nil {
		t.Fatalf("build aquarius adapter: %v", err)
	}
	reg := &AdapterRegistration{
		ProtocolID:     "aquarius",
		AdapterID:      "aquarius",
		Adapter:        adapter,
		ContractIDs:    map[string]struct{}{},
		AMMShareTokens: map[string]string{},
		RegisterOwned:  adapter.RegisterContracts,
	}
	return reg, adapter
}

// A pool the relay discovered at runtime names its LP share token in its own
// instance write; that mapping must be learned from the write, not from config,
// or the pool's LP positions never fold.
func TestLearnAMMShareTokensFromDiscoveredPool(t *testing.T) {
	reg, adapter := newAMMRegistration(t)
	pool := testContractAddress(t, 1)
	share := testContractAddress(t, 2)
	adapter.RegisterContracts(pool) // as applyDiscoveries does at discovery time

	learned := learnAMMShareTokens(reg, []bindings.ContractDataChange{poolInstanceChange(t, pool, share)}, quietLogger(), 64118368)

	if len(learned) != 1 || learned[0] != share {
		t.Fatalf("learned = %v, want [%s]", learned, share)
	}
	if got := reg.AMMShareTokens[share]; got != pool {
		t.Fatalf("share token maps to %q, want %q", got, pool)
	}
	if !adapter.OwnsContract(share) {
		t.Fatal("share token was not registered adapter-owned; its Balance writes would be filtered out before decode")
	}
}

// The pass reads only contracts the adapter owns. An instance write by some
// unrelated contract that happens to carry a TokenShare key is not a pool.
func TestLearnAMMShareTokensIgnoresUnownedContracts(t *testing.T) {
	reg, _ := newAMMRegistration(t)
	stranger := testContractAddress(t, 3)
	share := testContractAddress(t, 4)

	if learned := learnAMMShareTokens(reg, []bindings.ContractDataChange{poolInstanceChange(t, stranger, share)}, quietLogger(), 1); len(learned) != 0 {
		t.Fatalf("learned %v from an unowned contract; want nothing", learned)
	}
	if len(reg.AMMShareTokens) != 0 {
		t.Fatalf("share token map = %v, want empty", reg.AMMShareTokens)
	}
}

// A second pool claiming a token already mapped elsewhere is refused, not
// re-pointed: attributing one token's balances to two pools would double-count.
func TestLearnAMMShareTokensRefusesConflictingClaim(t *testing.T) {
	reg, adapter := newAMMRegistration(t)
	first := testContractAddress(t, 5)
	second := testContractAddress(t, 6)
	share := testContractAddress(t, 7)
	adapter.RegisterContracts(first, second)

	learnAMMShareTokens(reg, []bindings.ContractDataChange{poolInstanceChange(t, first, share)}, quietLogger(), 1)
	learned := learnAMMShareTokens(reg, []bindings.ContractDataChange{poolInstanceChange(t, second, share)}, quietLogger(), 2)

	if len(learned) != 0 {
		t.Fatalf("learned %v on the conflicting claim; want nothing", learned)
	}
	if got := reg.AMMShareTokens[share]; got != first {
		t.Fatalf("share token remapped to %q, want the first pool %q", got, first)
	}
}

// Curated config mappings win: re-learning one is a no-op, so a config pin
// stays the source of truth for the pools it covers.
func TestLearnAMMShareTokensLeavesCuratedMappingsAlone(t *testing.T) {
	reg, adapter := newAMMRegistration(t)
	pool := testContractAddress(t, 8)
	share := testContractAddress(t, 9)
	adapter.RegisterContracts(pool)
	reg.AMMShareTokens[share] = pool

	if learned := learnAMMShareTokens(reg, []bindings.ContractDataChange{poolInstanceChange(t, pool, share)}, quietLogger(), 1); len(learned) != 0 {
		t.Fatalf("learned %v for an already-curated mapping; want nothing", learned)
	}
}

// Discovery grants adapter ownership even when the run does not auto-ratify.
// Mainnet ratifies by hand; if ownership waited for that, the pool's bootstrap
// writes would be filtered out of every ledger in between and the history could
// only be recovered by replaying from the pool's deploy ledger.
func TestApplyDiscoveriesOwnsWithoutAutoRatify(t *testing.T) {
	reg, adapter := newAMMRegistration(t)
	reg.DiscoveryAutoRatify = false
	pool := testContractAddress(t, 10)

	svc := &Service{Logger: quietLogger(), Registry: &Registry{
		byAdapterID: map[string]*AdapterRegistration{"aquarius": reg},
		all:         []*AdapterRegistration{reg},
	}}
	found := map[string][]DiscoveredContract{"aquarius": {{ContractID: pool, Kind: "pool", LedgerSeq: 64118368}}}
	if err := svc.applyDiscoveries(context.Background(), 64118368, found); err != nil {
		t.Fatalf("applyDiscoveries: %v", err)
	}

	if !adapter.OwnsContract(pool) {
		t.Fatal("discovered pool is not adapter-owned; its contract_data would never fold")
	}
	if _, routed := reg.ContractIDs[pool]; routed {
		t.Fatal("discovered pool was routed before ratification; owned must not imply served")
	}
}

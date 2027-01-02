package i4

import (
	"encoding/hex"
	"testing"

	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	state "github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// mustProjector builds a projector under a fixture version gate (see cvtest).
func mustProjector(adapter bindings.ProtocolAdapter, passphrase string) *state.Projector {
	p, err := state.NewProjector(adapter, cvtest.Gate(adapter.Protocol()), passphrase)
	if err != nil {
		panic(err)
	}
	return p
}

// seededFixturePool is the prior state of a synthetic-bronze fold: the pool,
// whose storage the synthetic bronze writes without its contract instance,
// carries the fixture build as a hydrated pool would, with the verified
// build a hydrated restart carries for it.
func seededFixturePool(pool string) *bindings.LedgerState {
	return &bindings.LedgerState{
		Pools:  []contracts.PoolState{{ContractID: pool, WasmHash: cvtest.FixtureBuild}},
		Builds: map[string]bindings.ContractBuild{pool: {Executable: cvtest.FixtureBuild}},
	}
}

// withPoolInstance adds the pool's contract-instance write, running build, to
// a synthetic close meta. The synthetic bronze captures pool storage but not
// the instance; a relay folding it from the floor with no hydrated build
// would refuse the pool as a missing version, so tests that fold it through
// a whole relay add the instance a deployment writes.
func withPoolInstance(t *testing.T, rawMeta []byte, pool, build string) []byte {
	t.Helper()
	var lcm xdr.LedgerCloseMeta
	if err := lcm.UnmarshalBinary(rawMeta); err != nil {
		t.Fatalf("decode synthetic meta: %v", err)
	}
	addr, err := contractScAddress(pool)
	if err != nil {
		t.Fatal(err)
	}
	h, err := hex.DecodeString(build)
	if err != nil || len(h) != 32 {
		t.Fatalf("bad build %q", build)
	}
	var wasm xdr.Hash
	copy(wasm[:], h)
	inst := xdr.ScContractInstance{Executable: xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &wasm}}
	change := createdChange(contractDataEntry(addr, xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance}, xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &inst}, xdr.ContractDataDurabilityPersistent))
	switch {
	case lcm.V1 != nil && len(lcm.V1.UpgradesProcessing) > 0:
		lcm.V1.UpgradesProcessing[0].Changes = append(xdr.LedgerEntryChanges{change}, lcm.V1.UpgradesProcessing[0].Changes...)
	default:
		t.Fatal("synthetic meta has no upgrade changes to extend")
	}
	out, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

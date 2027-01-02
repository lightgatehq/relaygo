package state

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"sort"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// fakeAdapter is a deterministic test double for bindings.ProtocolAdapter. It
// is injected at the projector's system boundary so the projector's
// extract -> OwnsContract filter -> DecodeState threading is observable without
// coupling the test to any real protocol decode. DecodeState is a pure function of
// (prior, changes): it carries prior pools then appends one synthetic pool per
// owned change, keyed by ContractID and sorted, so the output is run-twice
// byte-identical.
type fakeAdapter struct {
	ownAll bool
	owned  map[string]bool
}

func (f *fakeAdapter) ID() string                  { return "fake" }
func (f *fakeAdapter) Protocol() string            { return "fake" }
func (f *fakeAdapter) OwnsContract(id string) bool { return f.ownAll || f.owned[id] }

func (f *fakeAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, _ int64) (*bindings.LedgerState, error) {
	seen := map[string]bool{}
	pools := make([]contracts.PoolState, 0)
	if prior != nil {
		for _, p := range prior.Pools {
			if !seen[p.ContractID] {
				seen[p.ContractID] = true
				pools = append(pools, contracts.PoolState{ContractID: p.ContractID, PoolStatus: p.PoolStatus, WasmHash: cvtest.FixtureBuild})
			}
		}
	}
	for _, c := range changes {
		status := "dead"
		if c.Live {
			status = "live"
		}
		if !seen[c.ContractID] {
			seen[c.ContractID] = true
			pools = append(pools, contracts.PoolState{ContractID: c.ContractID, PoolStatus: status, WasmHash: cvtest.FixtureBuild})
		}
	}
	sort.Slice(pools, func(i, j int) bool { return pools[i].ContractID < pools[j].ContractID })
	return &bindings.LedgerState{Pools: pools}, nil
}

func (f *fakeAdapter) Transform(input bindings.TransformInput) (*bindings.TransformOutput, error) {
	return &bindings.TransformOutput{LedgerSeq: input.LedgerSeq}, nil
}

func TestProjector_FiltersToOwnedContracts(t *testing.T) {
	t.Parallel()

	hashA := xdr.Hash{0xaa}
	hashB := xdr.Hash{0xbb}
	idA := contractIDString(t, hashA)
	idB := contractIDString(t, hashB)

	rawMeta := closeMetaV0WithChanges(t, network.TestNetworkPassphrase, 100, xdr.LedgerEntryChanges{
		createChange(t, contractDataLedgerEntry(t, hashA, "Config", "a")),
		createChange(t, contractDataLedgerEntry(t, hashB, "Config", "b")),
	})

	adapter := &fakeAdapter{owned: map[string]bool{idA: true}}
	got, err := mustTestProjector(adapter, network.TestNetworkPassphrase).Project(nil, rawMeta, 100)
	if err != nil {
		t.Fatalf("project: %v", err)
	}

	if ids := poolIDs(got); len(ids) != 1 || ids[0] != idA {
		t.Fatalf("expected only owned contract %s in state, got %v (unowned %s must be filtered)", idA, ids, idB)
	}
}

func TestProjector_ThreadsPriorIntoNext(t *testing.T) {
	t.Parallel()

	hashA := xdr.Hash{0xaa}
	idA := contractIDString(t, hashA)
	priorID := contractIDString(t, xdr.Hash{0x01})

	prior := &bindings.LedgerState{Pools: []contracts.PoolState{{ContractID: priorID, PoolStatus: "live"}}}
	rawMeta := closeMetaV0WithChanges(t, network.TestNetworkPassphrase, 200, xdr.LedgerEntryChanges{
		createChange(t, contractDataLedgerEntry(t, hashA, "Config", "a")),
	})

	adapter := &fakeAdapter{owned: map[string]bool{idA: true}}
	got, err := mustTestProjector(adapter, network.TestNetworkPassphrase).Project(prior, rawMeta, 200)
	if err != nil {
		t.Fatalf("project: %v", err)
	}

	ids := poolIDs(got)
	if len(ids) != 2 {
		t.Fatalf("expected prior pool carried + new pool appended, got %v", ids)
	}
	if !contains(ids, priorID) || !contains(ids, idA) {
		t.Fatalf("expected both prior %s and new %s, got %v", priorID, idA, ids)
	}
}

// TestProjector_RunTwiceByteIdentical is the determinism gate for the full
// extract -> OwnsContract filter -> DecodeState path: projecting the same raw meta
// twice must yield byte-identical serialized state. A pure-reducer projector with no
// hidden accumulator makes this trivially true; the test pins it so a future
// map-order or clock leak anywhere in the path is caught.
func TestProjector_RunTwiceByteIdentical(t *testing.T) {
	t.Parallel()

	sc := scenarioByName(t, "restore")
	raw, err := base64.StdEncoding.DecodeString(sc.RawMetaB64)
	if err != nil {
		t.Fatalf("decode raw meta: %v", err)
	}

	p := mustTestProjector(&fakeAdapter{ownAll: true}, sc.Network)

	first, err := p.Project(nil, raw, sc.LedgerSeq)
	if err != nil {
		t.Fatalf("first project: %v", err)
	}
	second, err := p.Project(nil, raw, sc.LedgerSeq)
	if err != nil {
		t.Fatalf("second project: %v", err)
	}

	firstBytes, err := json.Marshal(first)
	if err != nil {
		t.Fatalf("marshal first: %v", err)
	}
	secondBytes, err := json.Marshal(second)
	if err != nil {
		t.Fatalf("marshal second: %v", err)
	}
	if !bytes.Equal(firstBytes, secondBytes) {
		t.Fatalf("run-twice not byte-identical:\n first=%s\nsecond=%s", firstBytes, secondBytes)
	}
}

func poolIDs(state *bindings.LedgerState) []string {
	if state == nil {
		return nil
	}
	out := make([]string, 0, len(state.Pools))
	for _, p := range state.Pools {
		out = append(out, p.ContractID)
	}
	return out
}

func contains(ss []string, want string) bool {
	for _, s := range ss {
		if s == want {
			return true
		}
	}
	return false
}

// --- shared close-meta test builders (reused by extract_test.go) -------------

func contractIDString(t *testing.T, contractHash xdr.Hash) string {
	t.Helper()
	addr, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(contractHash))
	if err != nil {
		t.Fatalf("contract address: %v", err)
	}
	id, err := addr.String()
	if err != nil {
		t.Fatalf("contract id string: %v", err)
	}
	return id
}

func contractDataLedgerEntry(t *testing.T, contractHash xdr.Hash, keySym, value string) xdr.LedgerEntry {
	t.Helper()
	contract, err := xdr.NewScAddress(xdr.ScAddressTypeScAddressTypeContract, xdr.ContractId(contractHash))
	if err != nil {
		t.Fatalf("contract address: %v", err)
	}
	key, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol(keySym))
	if err != nil {
		t.Fatalf("key scval: %v", err)
	}
	val, err := xdr.NewScVal(xdr.ScValTypeScvString, xdr.ScString(value))
	if err != nil {
		t.Fatalf("value scval: %v", err)
	}
	return xdr.LedgerEntry{
		Data: xdr.LedgerEntryData{
			Type: xdr.LedgerEntryTypeContractData,
			ContractData: &xdr.ContractDataEntry{
				Contract:   contract,
				Key:        key,
				Val:        val,
				Durability: xdr.ContractDataDurabilityPersistent,
			},
		},
	}
}

func createChange(t *testing.T, entry xdr.LedgerEntry) xdr.LedgerEntryChange {
	t.Helper()
	change, err := xdr.NewLedgerEntryChange(xdr.LedgerEntryChangeTypeLedgerEntryCreated, entry)
	if err != nil {
		t.Fatalf("ledger entry change: %v", err)
	}
	return change
}

// closeMetaV0WithChanges marshals a V0 LedgerCloseMeta carrying the given changes
// in one successful transaction's TxChangesAfter, with the header sequence set so
// ExtractContractDataChanges' LedgerSequence() reads ledgerSeq.
func closeMetaV0WithChanges(t *testing.T, networkPassphrase string, ledgerSeq uint32, changes xdr.LedgerEntryChanges) []byte {
	t.Helper()

	txEnv := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1: &xdr.TransactionV1Envelope{
			Tx: xdr.Transaction{
				Ext:           xdr.TransactionExt{V: 0},
				SourceAccount: xdr.MustMuxedAddress("GACMZD5VJXTRLKVET72CETCYKELPNCOTTBDC6DHFEUPLG5DHEK534JQX"),
				Fee:           100,
				SeqNum:        1,
				Operations:    []xdr.Operation{},
			},
			Signatures: []xdr.DecoratedSignature{},
		},
	}
	txHash, err := network.HashTransactionInEnvelope(txEnv, networkPassphrase)
	if err != nil {
		t.Fatalf("hash tx: %v", err)
	}

	lcm := xdr.LedgerCloseMeta{
		V: 0,
		V0: &xdr.LedgerCloseMetaV0{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{LedgerVersion: 20, LedgerSeq: xdr.Uint32(ledgerSeq)},
			},
			TxSet: xdr.TransactionSet{Txs: []xdr.TransactionEnvelope{txEnv}},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result: xdr.TransactionResultPair{
					TransactionHash: xdr.Hash(txHash),
					Result: xdr.TransactionResult{
						FeeCharged: 100,
						Result: xdr.TransactionResultResult{
							Code:    xdr.TransactionResultCodeTxSuccess,
							Results: &[]xdr.OperationResult{},
						},
						Ext: xdr.TransactionResultExt{V: 0},
					},
				},
				TxApplyProcessing: xdr.TransactionMeta{
					V:  2,
					V2: &xdr.TransactionMetaV2{TxChangesAfter: changes},
				},
			}},
		},
	}

	raw, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal lcm: %v", err)
	}
	return raw
}

// fakeCloseTimeAdapter wraps fakeAdapter with the close-time-aware decode
// seam, recording what the projector hands it. When the adapter offers
// DecodeStateAt, the projector must prefer it and thread the ledger's own
// close time from the raw meta — the input the mainnet oracle-aggregator
// staleness window depends on.
type fakeCloseTimeAdapter struct {
	fakeAdapter
	atCalls    int
	plainCalls int
	gotClose   time.Time
}

func (f *fakeCloseTimeAdapter) DecodeStateAt(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64, closeTime time.Time) (*bindings.LedgerState, error) {
	f.atCalls++
	f.gotClose = closeTime
	return f.fakeAdapter.DecodeState(prior, changes, ledgerSeq)
}

func (f *fakeCloseTimeAdapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	f.plainCalls++
	return f.fakeAdapter.DecodeState(prior, changes, ledgerSeq)
}

func TestProjector_PrefersCloseTimeDecoder(t *testing.T) {
	t.Parallel()

	const wantCloseUnix = 1782473124

	hashA := xdr.Hash{0xaa}
	rawMeta := closeMetaV0WithChanges(t, network.TestNetworkPassphrase, 300, xdr.LedgerEntryChanges{
		createChange(t, contractDataLedgerEntry(t, hashA, "Config", "a")),
	})
	// Stamp the ledger's close time into the meta (the shared helper leaves it
	// zero): unmarshal, set ScpValue.CloseTime, re-marshal.
	var lcm xdr.LedgerCloseMeta
	if err := lcm.UnmarshalBinary(rawMeta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	lcm.V0.LedgerHeader.Header.ScpValue.CloseTime = xdr.TimePoint(wantCloseUnix)
	stamped, err := lcm.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal meta: %v", err)
	}

	adapter := &fakeCloseTimeAdapter{fakeAdapter: fakeAdapter{ownAll: true}}
	if _, err := mustTestProjector(adapter, network.TestNetworkPassphrase).Project(nil, stamped, 300); err != nil {
		t.Fatalf("project: %v", err)
	}

	if adapter.atCalls != 1 || adapter.plainCalls != 0 {
		t.Fatalf("DecodeStateAt calls = %d, DecodeState calls = %d; the close-time decode must be preferred", adapter.atCalls, adapter.plainCalls)
	}
	if got := adapter.gotClose; !got.Equal(time.Unix(wantCloseUnix, 0)) {
		t.Fatalf("close time handed to decode = %v, want %v (the meta's own close time)", got, time.Unix(wantCloseUnix, 0).UTC())
	}
}

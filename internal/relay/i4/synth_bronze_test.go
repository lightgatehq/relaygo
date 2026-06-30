package i4

import (
	"bytes"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"

	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
)

// The two frozen inputs the synthetic bronze is assembled from. Paths are
// relative to this package directory.
const (
	oracleLayoutPath = "../../../../lidapters/adapters/blend/testdata/oracle_stored_layout.json"
	groundTruthPath  = "../../../testdata/testnet_ground_truth.json"
	syntheticOutPath = "testdata/bronze_synthetic_v2.json"
)

func TestSynthBronzeDeterministic(t *testing.T) {
	first, err := AssembleSyntheticBronze(oracleLayoutPath, groundTruthPath, "")
	if err != nil {
		t.Fatalf("assemble run 1: %v", err)
	}
	second, err := AssembleSyntheticBronze(oracleLayoutPath, groundTruthPath, "")
	if err != nil {
		t.Fatalf("assemble run 2: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("synthetic bronze is not byte-identical across two runs")
	}
}

// TestSynthBronzeRoundTrip proves the assembled raw_meta decodes back to a close
// meta whose extracted contract_data changes carry the oracle, at least one
// reserve and at least one position — the three shapes the fold consumes.
func TestSynthBronzeRoundTrip(t *testing.T) {
	bronze, err := buildSyntheticBronze(oracleLayoutPath, groundTruthPath)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	var lcm xdr.LedgerCloseMeta
	if err := lcm.UnmarshalBinary(bronze.RawMeta); err != nil {
		t.Fatalf("raw_meta does not decode to a close meta: %v", err)
	}
	if got := int64(lcm.LedgerSequence()); got != bronze.LedgerSeq {
		t.Fatalf("close meta ledger seq = %d, want %d", got, bronze.LedgerSeq)
	}

	changes, err := relaystate.ExtractContractDataChanges(networkPassphrase(), bronze.RawMeta)
	if err != nil {
		t.Fatalf("extract contract_data changes: %v", err)
	}

	var oracleEntries, reserveEntries, positionEntries int
	for _, c := range changes {
		key, ok := decodeKey(c.KeyXDR)
		if !ok {
			continue
		}
		switch {
		case key.Type == xdr.ScValTypeScvU128:
			oracleEntries++ // a price entry keyed by asset index
		case isVariant(key, symResConfig), isVariant(key, symResData):
			reserveEntries++
		case isVariant(key, symPositions):
			positionEntries++
		}
	}
	if oracleEntries == 0 {
		t.Error("no oracle price entries in extracted changes")
	}
	if reserveEntries == 0 {
		t.Error("no reserve entries in extracted changes")
	}
	if positionEntries == 0 {
		t.Error("no position entries in extracted changes")
	}
	t.Logf("extracted changes: %d total, %d oracle price, %d reserve, %d position",
		len(changes), oracleEntries, reserveEntries, positionEntries)
}

func decodeKey(keyXDR string) (xdr.ScVal, bool) {
	var sv xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(keyXDR, &sv); err != nil {
		return xdr.ScVal{}, false
	}
	return sv, true
}

func isVariant(key xdr.ScVal, name string) bool {
	if key.Type != xdr.ScValTypeScvVec || key.Vec == nil || *key.Vec == nil {
		return false
	}
	items := **key.Vec
	if len(items) == 0 || items[0].Type != xdr.ScValTypeScvSymbol || items[0].Sym == nil {
		return false
	}
	return string(*items[0].Sym) == name
}

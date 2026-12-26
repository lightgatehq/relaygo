package state

import (
	"encoding/base64"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/network"
)

// Pubnet ledger 65,633,433 is the first whose header carries a StellarValue
// extension of type 3. go-stellar-sdk v0.6.0 refuses to decode it ("'3' is
// not a valid StellarValueType enum value"), and with it every later pubnet
// ledger; v0.9.0 decodes it. The fixture is that ledger's close meta with
// its transaction processing stripped: the header alone is what fails.
func TestExtractDecodesPubnetLedgerHeaderExtension(t *testing.T) {
	t.Parallel()
	b64, err := os.ReadFile("testdata/pubnet_65633433_header.xdr.b64")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b64)))
	if err != nil {
		t.Fatal(err)
	}
	_, closeTime, err := ExtractContractDataChanges(network.PublicNetworkPassphrase, raw)
	if err != nil {
		t.Fatalf("decode pubnet ledger 65633433: %v", err)
	}
	if want := time.Date(2026, 11, 23, 17, 0, 11, 0, time.UTC); !closeTime.Equal(want) {
		t.Fatalf("close time = %s, want %s", closeTime.UTC(), want)
	}
}

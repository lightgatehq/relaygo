package blendstate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestScValJSONRawStripsNULs(t *testing.T) {
	t.Parallel()

	val, err := xdr.NewScVal(xdr.ScValTypeScvString, xdr.ScString("XDIAMOND\x00\x00\x00\x00"))
	if err != nil {
		t.Fatalf("new scval: %v", err)
	}

	raw := scValJSONRaw(val)
	if !json.Valid(raw) {
		t.Fatalf("expected valid json, got %s", string(raw))
	}
	if strings.Contains(string(raw), `\u0000`) {
		t.Fatalf("expected nul escapes to be stripped, got %s", string(raw))
	}
}

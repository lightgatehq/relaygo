package orion

import (
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// A concentrated pool at creation (aquarius CAO42BYI… at ledger 65,241,093)
// carries Token0/Token1 but no Reserve0/Reserve1 until its first deposit.
// The tokens column must render those reserves as JSON null, byte-matching
// relay.rs, never "" and never a fabricated "0".
func TestAMMTokensJSONUnwrittenReserveIsNull(t *testing.T) {
	got := string(ammTokensJSON([]bindings.AMMTokenReserve{
		{AssetID: "CDNDPEI4X6NYKEVAIOH2T3AIVYOWY6LDT7RITBTT3XXTIETTUSATZQ7A"},
		{AssetID: "CD3ZMWOS4PZS2RQITEHBOTS27DTDP4QKOK7IEO5IB64GQKHRJYTVL3SW"},
	}))
	want := `[{"asset_id":"CDNDPEI4X6NYKEVAIOH2T3AIVYOWY6LDT7RITBTT3XXTIETTUSATZQ7A","reserve_raw":null},` +
		`{"asset_id":"CD3ZMWOS4PZS2RQITEHBOTS27DTDP4QKOK7IEO5IB64GQKHRJYTVL3SW","reserve_raw":null}]`
	if got != want {
		t.Fatalf("unwritten reserves:\n got %s\nwant %s", got, want)
	}
}

// An observed reserve, zero included, stays a decimal string.
func TestAMMTokensJSONObservedReserveIsString(t *testing.T) {
	got := string(ammTokensJSON([]bindings.AMMTokenReserve{
		{AssetID: "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA", ReserveRaw: "0"},
		{AssetID: "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75", ReserveRaw: "4541883346199"},
	}))
	want := `[{"asset_id":"CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA","reserve_raw":"0"},` +
		`{"asset_id":"CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75","reserve_raw":"4541883346199"}]`
	if got != want {
		t.Fatalf("observed reserves:\n got %s\nwant %s", got, want)
	}
}

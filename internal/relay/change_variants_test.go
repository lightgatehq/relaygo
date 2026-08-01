package relay

import (
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/fxdao"
	"github.com/stellar/go-stellar-sdk/xdr"
)

const testVaultsContract = "CCUN4RXU5VNDHSF4S4RKV4ZJYMX2YWKOH6L4AKEKVNVDQ7HY5QIAO4UB"
const testVaultOwner = "GDVZ4XYYKURF6OE7AQQPGUYU744ULGIJAKZDEETH2YMDABFZQCS3PENZ"

// vaultKeyXDR builds the on-chain persistent Vault entry key — the
// enum-variant-with-tuple-payload shape
// Vec[Symbol("Vault"), Vec[Address(owner), Symbol(denomination)]].
func vaultKeyXDR(t *testing.T, owner, denomination string) string {
	t.Helper()
	aid, err := xdr.AddressToAccountId(owner)
	if err != nil {
		t.Fatalf("decode owner account id: %v", err)
	}
	addr := xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &aid}
	ownerVal := xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &addr}
	denomSym := xdr.ScSymbol(denomination)
	denomVal := xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &denomSym}
	tuple := xdr.ScVec{ownerVal, denomVal}
	tuplePtr := &tuple
	tupleVal := xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &tuplePtr}
	vaultSym := xdr.ScSymbol("Vault")
	outer := xdr.ScVec{{Type: xdr.ScValTypeScvSymbol, Sym: &vaultSym}, tupleVal}
	outerPtr := &outer
	key := xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &outerPtr}
	encoded, err := xdr.MarshalBase64(key)
	if err != nil {
		t.Fatalf("marshal vault key: %v", err)
	}
	return encoded
}

// TestFxdaoShortVariants_RemovalClosesAndRestorePreserved pins the change
// variant doctrine end to end at the relay seam: the extract threads the xdr
// enum's long .String() variant forms, the fxdao decoder compares the short
// names exactly, and the composition-root wrapper is the bridge. A genuine
// on-chain removal in the long form must close the vault (the terminal
// status='closed' row with absent amounts — synthesized from the key alone
// even when the live write predates the window), and a LedgerEntryRestored
// write must survive as a restore (live, `restored` metadata) — never
// collapsed to a plain update.
func TestFxdaoShortVariants_RemovalClosesAndRestorePreserved(t *testing.T) {
	t.Parallel()

	keyXDR := vaultKeyXDR(t, testVaultOwner, "USD")

	newWrapped := func() fxdaoShortVariants {
		adapter, err := fxdao.NewWithConfig(fxdao.Config{
			AdapterID: "fxdao", Protocol: "fxdao",
			VaultsContracts: map[string]struct{}{testVaultsContract: {}},
		})
		if err != nil {
			t.Fatalf("new fxdao adapter: %v", err)
		}
		return fxdaoShortVariants{adapter}
	}

	t.Run("LongFormRemovalCloses", func(t *testing.T) {
		wrapped := newWrapped()
		next, err := wrapped.DecodeState(nil, []bindings.ContractDataChange{{
			ContractID: testVaultsContract,
			KeyXDR:     keyXDR,
			ValueXDR:   nil,
			ChangeType: "LedgerEntryChangeTypeLedgerEntryRemoved",
		}}, 62_645_363)
		if err != nil {
			t.Fatalf("decode removal: %v", err)
		}
		if len(next.Vaults) != 1 {
			t.Fatalf("expected 1 vault after removal, got %d", len(next.Vaults))
		}
		v := next.Vaults[0]
		if !v.Closed || !v.HadVault {
			t.Fatalf("removal must close the vault (Closed && HadVault), got %+v", v)
		}
		if v.CollateralRaw != "" || v.DebtRaw != "" || v.IndexRaw != "" {
			t.Fatalf("closed vault amounts must be absent, not zero: %+v", v)
		}

		// The same long-form change WITHOUT the wrapper reads as a TTL
		// archival and closes nothing — the failure mode the wrapper exists
		// to prevent.
		bare := newWrapped().Adapter
		nakedNext, err := bare.DecodeState(nil, []bindings.ContractDataChange{{
			ContractID: testVaultsContract,
			KeyXDR:     keyXDR,
			ValueXDR:   nil,
			ChangeType: "LedgerEntryChangeTypeLedgerEntryRemoved",
		}}, 62_645_363)
		if err != nil {
			t.Fatalf("decode removal (unwrapped): %v", err)
		}
		if len(nakedNext.Vaults) != 0 {
			t.Fatal("unwrapped adapter closing on the long form means the wrapper is redundant — re-examine")
		}
	})

	t.Run("LongFormRestoreStaysRestored", func(t *testing.T) {
		wrapped := newWrapped()
		emptyMap := xdr.ScMap{}
		emptyMapPtr := &emptyMap
		emptyStruct := xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &emptyMapPtr}
		valueXDR, err := xdr.MarshalBase64(emptyStruct)
		if err != nil {
			t.Fatalf("marshal vault value: %v", err)
		}
		next, err := wrapped.DecodeState(nil, []bindings.ContractDataChange{{
			ContractID: testVaultsContract,
			KeyXDR:     keyXDR,
			ValueXDR:   &valueXDR,
			ChangeType: "LedgerEntryChangeTypeLedgerEntryRestored",
			Live:       true,
		}}, 62_448_349)
		if err != nil {
			t.Fatalf("decode restore: %v", err)
		}
		if len(next.Vaults) != 1 {
			t.Fatalf("expected 1 vault after restore, got %d", len(next.Vaults))
		}
		v := next.Vaults[0]
		if v.Closed || !v.Restored {
			t.Fatalf("a restored write is LIVE with the variant preserved, got %+v", v)
		}

		// And the variant reaches gold: Transform stamps the restore into the
		// snapshot row's metadata.
		out, err := wrapped.Transform(bindings.TransformInput{
			LedgerSeq: 62_448_349,
			CloseTime: time.Unix(1_746_557_393, 0).UTC(),
			State:     next,
		})
		if err != nil {
			t.Fatalf("transform: %v", err)
		}
		if len(out.Vaults) != 1 || out.Vaults[0].Metadata["restored"] != "true" {
			t.Fatalf("restore variant must flow into the gold row metadata, got %+v", out.Vaults)
		}
	})
}

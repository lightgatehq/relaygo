package relay

import (
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// Vault gold emission is WRITE-DRIVEN and change-only, the vault analog of
// the AMM emission: a row lands in fxdao_vault_snapshots exactly when the
// chain wrote the vault entry behind it this ledger. The adapter's Transform
// is a whole-state emitter (every HadVault vault, every call), so this layer
// filters its output down to the ledger's dirty set — the (contract, owner,
// denomination) keys whose persistent Vault entries this ledger's
// contract_data changes touched. That covers all three chain-true variants:
// a plain update, a LedgerEntryRestored write (live, restore variant
// preserved into the row's metadata — never collapsed to Updated), and a
// genuine Removed (the terminal status='closed' row with absent amounts; a
// removal whose live write predates the folded window still closes, from the
// entry key alone). A TTL lapse writes no Vault entry change and emits
// nothing — archival is not a state change, the entry restores later with
// its bytes intact.
//
// There is deliberately no window-end re-emission for vaults: the reference
// fold's vault history is the change log alone, and fxdao_vaults_current is
// a DISTINCT-ON projection over it.

type vaultDirtyKey struct {
	contract     string
	account      string
	denomination string
}

// vaultEntryKey decodes a persistent Vault entry key — the
// enum-variant-with-tuple-payload shape
// Vec[Symbol("Vault"), Vec[Address(owner), Symbol(denomination)]]. A flat
// Vec[Symbol, Address, Symbol] matches nothing on-chain, and matches nothing
// here.
func vaultEntryKey(key xdr.ScVal) (string, string, bool) {
	items, ok := scValVec(key)
	if !ok || len(items) != 2 {
		return "", "", false
	}
	sym, ok := items[0].GetSym()
	if !ok || string(sym) != "Vault" {
		return "", "", false
	}
	tuple, ok := scValVec(items[1])
	if !ok || len(tuple) != 2 {
		return "", "", false
	}
	owner, ok := scValAddress(tuple[0])
	if !ok {
		return "", "", false
	}
	denom, ok := tuple[1].GetSym()
	if !ok {
		return "", "", false
	}
	return owner, string(denom), true
}

// shapeVaultEmission computes the change-only vault rows for one folded
// ledger: the dirty (contract, owner, denomination) set from the raw entry
// writes, then the adapter's whole-state decomposition filtered to it.
// transform is called at most once, and only when the ledger touched a vault.
func shapeVaultEmission(
	reg *AdapterRegistration,
	next *bindings.LedgerState,
	changes []bindings.ContractDataChange,
	transform func() (*bindings.TransformOutput, error),
) ([]bindings.Vault, error) {
	if next == nil || len(next.Vaults) == 0 {
		return nil, nil
	}
	dirty := map[vaultDirtyKey]struct{}{}
	for _, change := range changes {
		if _, owned := reg.ContractIDs[change.ContractID]; !owned {
			continue
		}
		// Only live writes and genuine removals dirty a vault. A TTL lapse
		// or network eviction (value-less, non-Removed) is an archival — the
		// holder still owns the entry and no state changed, so re-emitting
		// the last snapshot would fabricate a write the chain never made.
		if change.ValueXDR == nil && !isOnChainRemoval(change.ChangeType) {
			continue
		}
		var key xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(change.KeyXDR, &key); err != nil {
			continue
		}
		if owner, denom, ok := vaultEntryKey(key); ok {
			dirty[vaultDirtyKey{change.ContractID, owner, denom}] = struct{}{}
		}
	}
	if len(dirty) == 0 {
		return nil, nil
	}
	decomposed, err := transform()
	if err != nil {
		return nil, err
	}
	var out []bindings.Vault
	for _, v := range decomposed.Vaults {
		if _, ok := dirty[vaultDirtyKey{v.ContractID, v.Address, v.Denomination}]; ok {
			out = append(out, v)
		}
	}
	return out, nil
}

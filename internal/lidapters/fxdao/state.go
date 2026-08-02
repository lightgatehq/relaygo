package fxdao

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// stateMirror is the carried fold builder (#67): the vault and info maps the
// paranoid path rebuilds from scratch every ledger, kept across calls so a
// continuation fold costs O(changes) instead of O(total vaults). base is the
// cloned prior it was seeded from — the source of any LedgerState fields this
// fold never touches, carried through to every materialized output.
type stateMirror struct {
	base   *bindings.LedgerState
	vaults map[string]bindings.VaultState
	infos  map[string]bindings.VaultsInfoState
}

// DecodeState is a pure reducer: (prior, changes, ledgerSeq) -> next. It folds
// persistent Vault entries, VaultIndex writes (dirty-signal only — the value
// duplicates the vault's own index field) and the instance VaultsInfo maps.
// Restored changes are LIVE writes with the raw variant preserved; only a
// genuine Removed change closes a vault.
//
// Two-strategy fold: when prior IS this adapter's own last output (pointer
// identity), the carried mirror continues — the JSON clone, map rebuild and
// slice re-sort all vanish, and a ledger that mutates nothing returns the
// last output unchanged (it is immutable by contract). Any other prior —
// first ledger, checkpoint restore, caller-side rewind — reseeds the mirror
// from prior via the full clone, which is exactly the paranoid reference
// path; purity of (prior content, changes) -> next holds either way.
func (a *Adapter) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	a.dirty = nil
	carried := a.lastOut != nil && prior == a.lastOut
	if !carried {
		a.lastOut = nil // a stale continuation must never leak into materialize
		base := cloneState(prior)
		m := &stateMirror{
			base:   base,
			vaults: make(map[string]bindings.VaultState, len(base.Vaults)),
			infos:  make(map[string]bindings.VaultsInfoState, len(base.VaultsInfo)),
		}
		for _, v := range base.Vaults {
			m.vaults[vaultKey(v.ContractID, v.Account, v.Denomination)] = v
		}
		for _, v := range base.VaultsInfo {
			m.infos[v.ContractID+"|"+v.Denomination] = v
		}
		a.mirror = m
	}
	mutated := a.foldChanges(changes)
	sortDirty(a.dirty)
	a.dirty = dedupeDirty(a.dirty)
	if carried && !mutated {
		return a.lastOut, nil
	}
	next := a.materialize()
	a.lastOut = next
	return next, nil
}

// foldChanges applies one ledger's changes to the carried mirror and reports
// whether any of them mutated state (a VaultIndex write is a dirty signal,
// not a state change).
func (a *Adapter) foldChanges(changes []bindings.ContractDataChange) bool {
	vaults, infos := a.mirror.vaults, a.mirror.infos
	mutated := false

	for _, c := range changes {
		if !a.OwnsContract(c.ContractID) {
			continue
		}
		key, ok := decodeVal(c.KeyXDR)
		if !ok {
			continue
		}
		if c.ValueXDR == nil || c.ChangeType == "Removed" {
			// Only a genuine LedgerEntryRemoved closes a vault. A TTL lapse /
			// eviction (nil value without Removed) archives — the entry restores
			// later with its bytes intact, so the last folded state is kept.
			if c.ChangeType != "Removed" {
				continue
			}
			if account, denom, ok := vaultEntryKey(key); ok {
				k := vaultKey(c.ContractID, account, denom)
				v := vaults[k]
				v.Protocol = a.cfg.Protocol
				v.ContractID = c.ContractID
				v.Account = account
				v.Denomination = denom
				// The removal itself proves the vault existed on-chain, even when
				// its live write predates the folded window.
				v.HadVault = true
				v.Closed = true
				v.Restored = false
				// Deleted on-chain: the amounts are gone — absent, not zero.
				v.IndexRaw, v.CollateralRaw, v.DebtRaw = "", "", ""
				vaults[k] = v
				mutated = true
				a.dirty = append(a.dirty, DirtyVault{ContractID: c.ContractID, Account: account, Denomination: denom, Kind: bindings.DirtyRemoval})
			}
			continue
		}
		val, ok := decodeVal(*c.ValueXDR)
		if !ok {
			continue
		}
		if instance, isInstance := val.GetInstance(); isInstance {
			if instance.Storage == nil {
				continue
			}
			for _, entry := range *instance.Storage {
				denom, ok := vaultsInfoEntryKey(entry.Key)
				if !ok {
					// CoreState, Currency(Symbol) and any other instance keys are
					// recognized-not-carried.
					continue
				}
				f := fields(entry.Val)
				mutated = true
				infos[c.ContractID+"|"+denom] = bindings.VaultsInfoState{
					Protocol:           a.cfg.Protocol,
					ContractID:         c.ContractID,
					Denomination:       denom,
					TotalVaultsRaw:     uintString(f["total_vaults"]),
					TotalDebtRaw:       uintString(f["total_debt"]),
					TotalColRaw:        uintString(f["total_col"]),
					MinColRateRaw:      uintString(f["min_col_rate"]),
					MinDebtCreationRaw: uintString(f["min_debt_creation"]),
					OpeningColRateRaw:  uintString(f["opening_col_rate"]),
				}
			}
			continue
		}
		if account, denom, ok := vaultEntryKey(key); ok {
			f := fields(val)
			k := vaultKey(c.ContractID, account, denom)
			v := vaults[k]
			v.Protocol = a.cfg.Protocol
			v.ContractID = c.ContractID
			v.Account = account
			v.Denomination = denom
			v.IndexRaw = uintString(f["index"])
			v.CollateralRaw = uintString(f["total_collateral"])
			v.DebtRaw = uintString(f["total_debt"])
			v.HadVault = true
			v.Closed = false
			// Restored = live, with the raw change variant preserved.
			v.Restored = c.ChangeType == "Restored"
			vaults[k] = v
			mutated = true
			a.dirty = append(a.dirty, DirtyVault{ContractID: c.ContractID, Account: account, Denomination: denom, Kind: bindings.DirtyUpsert})
			continue
		}
		if account, denom, ok := vaultIndexEntryKey(key); ok {
			// The VaultIndex value duplicates the vault's own index field; its
			// write (including a restore-from-archival) is a dirty signal for the
			// (account, denomination) vault, not carried state.
			a.dirty = append(a.dirty, DirtyVault{ContractID: c.ContractID, Account: account, Denomination: denom, Kind: bindings.DirtyUpsert})
			continue
		}
		// Other persistent keys on the vaults contract: recognized-not-carried.
	}
	return mutated
}

// materialize assembles a fresh LedgerState from the carried mirror — the
// same rebuild-and-sort tail the paranoid path always ran, including the
// nil-vs-empty distinction its [:0] reslicing carries through the JSON
// clone. Fields this fold never touches are carried from the mirror's base.
func (a *Adapter) materialize() *bindings.LedgerState {
	next := &bindings.LedgerState{}
	prev := a.mirror.base
	if a.lastOut != nil {
		prev = a.lastOut
	}
	if a.mirror.base != nil {
		*next = *a.mirror.base
	}
	next.Vaults = nil
	if len(a.mirror.vaults) > 0 || (prev != nil && prev.Vaults != nil) {
		next.Vaults = make([]bindings.VaultState, 0, len(a.mirror.vaults))
		for _, v := range a.mirror.vaults {
			next.Vaults = append(next.Vaults, v)
		}
		sort.Slice(next.Vaults, func(i, j int) bool {
			return vaultKey(next.Vaults[i].ContractID, next.Vaults[i].Account, next.Vaults[i].Denomination) <
				vaultKey(next.Vaults[j].ContractID, next.Vaults[j].Account, next.Vaults[j].Denomination)
		})
	}
	next.VaultsInfo = nil
	if len(a.mirror.infos) > 0 || (prev != nil && prev.VaultsInfo != nil) {
		next.VaultsInfo = make([]bindings.VaultsInfoState, 0, len(a.mirror.infos))
		for _, v := range a.mirror.infos {
			next.VaultsInfo = append(next.VaultsInfo, v)
		}
		sort.Slice(next.VaultsInfo, func(i, j int) bool {
			return next.VaultsInfo[i].ContractID+"|"+next.VaultsInfo[i].Denomination <
				next.VaultsInfo[j].ContractID+"|"+next.VaultsInfo[j].Denomination
		})
	}
	return next
}

// dedupeDirty collapses duplicate (contract, account, denomination) entries
// (a vault write plus its VaultIndex write in the same ledger), keeping a
// Removal over an Upsert. Input must be sorted.
func dedupeDirty(in []DirtyVault) []DirtyVault {
	out := in[:0]
	for _, d := range in {
		if n := len(out); n > 0 &&
			out[n-1].ContractID == d.ContractID &&
			out[n-1].Account == d.Account &&
			out[n-1].Denomination == d.Denomination {
			if d.Kind == bindings.DirtyRemoval {
				out[n-1].Kind = bindings.DirtyRemoval
			}
			continue
		}
		out = append(out, d)
	}
	return out
}

func vaultKey(contractID, account, denom string) string {
	return contractID + "|" + account + "|" + denom
}

// vaultEntryKey matches the persistent Vault((Address, Symbol)) key — the
// nested-Vec shape Vec[Symbol("Vault"), Vec[Address(owner), Symbol(denom)]].
// The tuple payload is itself an ScVec INSIDE the variant Vec; a flat
// three-element Vec is NOT a vault key and matches nothing.
func vaultEntryKey(key xdr.ScVal) (account, denom string, ok bool) {
	vec, has := key.GetVec()
	if !has || vec == nil || len(*vec) != 2 {
		return "", "", false
	}
	if s, has := (*vec)[0].GetSym(); !has || string(s) != "Vault" {
		return "", "", false
	}
	tuple, has := (*vec)[1].GetVec()
	if !has || tuple == nil || len(*tuple) != 2 {
		return "", "", false
	}
	account = addr((*tuple)[0])
	s, has := (*tuple)[1].GetSym()
	if account == "" || !has {
		return "", "", false
	}
	return account, string(s), true
}

// vaultIndexEntryKey matches VaultIndex(VaultIndexKey{user, denomination}) —
// Vec[Symbol("VaultIndex"), Map{denomination, user}].
func vaultIndexEntryKey(key xdr.ScVal) (account, denom string, ok bool) {
	vec, has := key.GetVec()
	if !has || vec == nil || len(*vec) != 2 {
		return "", "", false
	}
	if s, has := (*vec)[0].GetSym(); !has || string(s) != "VaultIndex" {
		return "", "", false
	}
	f := fields((*vec)[1])
	account = addr(f["user"])
	s, has := f["denomination"].GetSym()
	if account == "" || !has {
		return "", "", false
	}
	return account, string(s), true
}

// vaultsInfoEntryKey matches the instance VaultsInfo(Symbol) key —
// Vec[Symbol("VaultsInfo"), Symbol(denomination)].
func vaultsInfoEntryKey(key xdr.ScVal) (denom string, ok bool) {
	vec, has := key.GetVec()
	if !has || vec == nil || len(*vec) != 2 {
		return "", false
	}
	if s, has := (*vec)[0].GetSym(); !has || string(s) != "VaultsInfo" {
		return "", false
	}
	s, has := (*vec)[1].GetSym()
	if !has {
		return "", false
	}
	return string(s), true
}

func cloneState(s *bindings.LedgerState) *bindings.LedgerState {
	if s == nil {
		return &bindings.LedgerState{}
	}
	b, _ := json.Marshal(s)
	var out bindings.LedgerState
	_ = json.Unmarshal(b, &out)
	return &out
}

func decodeVal(s string) (xdr.ScVal, bool) {
	b, e := base64.StdEncoding.DecodeString(s)
	if e != nil {
		return xdr.ScVal{}, false
	}
	var v xdr.ScVal
	if xdr.SafeUnmarshal(b, &v) != nil {
		return xdr.ScVal{}, false
	}
	return v, true
}

func addr(v xdr.ScVal) string {
	a, ok := v.GetAddress()
	if !ok {
		return ""
	}
	switch a.Type {
	case xdr.ScAddressTypeScAddressTypeContract:
		return strkey.MustEncode(strkey.VersionByteContract, a.ContractId[:])
	case xdr.ScAddressTypeScAddressTypeAccount:
		return strkey.MustEncode(strkey.VersionByteAccountID, a.AccountId.Ed25519[:])
	}
	return ""
}

// uintString renders a u128/u64/u32 ScVal as a decimal string; "" for
// anything else (absent-not-zero: a missing field never becomes "0").
func uintString(v xdr.ScVal) string {
	if u, ok := v.GetU128(); ok {
		n := new(big.Int).SetUint64(uint64(u.Hi))
		n.Lsh(n, 64)
		n.Or(n, new(big.Int).SetUint64(uint64(u.Lo)))
		return n.String()
	}
	if u, ok := v.GetU64(); ok {
		return fmt.Sprint(uint64(u))
	}
	if u, ok := v.GetU32(); ok {
		return fmt.Sprint(uint32(u))
	}
	return ""
}

func fields(v xdr.ScVal) map[string]xdr.ScVal {
	out := map[string]xdr.ScVal{}
	if m, ok := v.GetMap(); ok && m != nil {
		for _, e := range *m {
			if s, ok := e.Key.GetSym(); ok {
				out[string(s)] = e.Val
			}
		}
	}
	return out
}

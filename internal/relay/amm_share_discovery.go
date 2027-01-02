package relay

import (
	"log/slog"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// contractOwner is the adapter-side ownership question the share-token pass
// asks. Every AMM adapter answers it; the narrow local interface keeps the
// relay from importing a protocol package to ask.
type contractOwner interface {
	OwnsContract(id string) bool
}

// learnAMMShareTokens reads this ledger's raw contract-data writes for pool
// instance entries and records the share token each pool names, so LP balances
// on a pool the relay discovered at runtime are attributed to that pool.
//
// An AMM pool's LP positions are Balance entries on a SEPARATE contract — the
// pool's share token — and the relay attributes them through AMMShareTokens.
// That map used to be curated in config only, so a pool discovered from a
// router `add_pool` event had no share token and its LP positions never
// folded, even once the pool itself was tracked. The pool's own instance
// storage names the token under `TokenShare`, so the mapping is derivable
// from the same ledger that deploys the pool.
//
// It runs BEFORE the fold of the same ledger, against the unfiltered change
// set, so a pool that is deployed and first funded in one ledger has its share
// token owned before that ledger's Balance write is filtered on ownership.
//
// Conflicts are refused, not guessed: a share token already mapped to a
// different pool keeps its first mapping and the collision is logged. Returns
// the tokens newly learned.
func learnAMMShareTokens(reg *AdapterRegistration, changes []bindings.ContractDataChange, logger *slog.Logger, ledgerSeq int64) []string {
	if reg == nil || reg.AMMShareTokens == nil || len(changes) == 0 {
		return nil
	}
	owner, ok := reg.Adapter.(contractOwner)
	if !ok {
		return nil
	}

	var learned []string
	for _, change := range changes {
		if change.ValueXDR == nil || !owner.OwnsContract(change.ContractID) {
			continue
		}
		var key xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(change.KeyXDR, &key); err != nil {
			continue
		}
		if key.Type != xdr.ScValTypeScvLedgerKeyContractInstance {
			continue
		}
		var value xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(*change.ValueXDR, &value); err != nil {
			continue
		}
		storage, ok := contractInstanceStorage(value)
		if !ok {
			continue
		}
		share, ok := shareTokenFromInstance(storage)
		if !ok {
			continue
		}
		if existing, mapped := reg.AMMShareTokens[share]; mapped {
			if existing != change.ContractID && logger != nil {
				logger.Warn("share token claimed by a second pool; keeping the first mapping",
					"protocol", reg.ProtocolID, "ledger", ledgerSeq,
					"share_token", share, "mapped_pool", existing, "claiming_pool", change.ContractID)
			}
			continue
		}
		reg.AMMShareTokens[share] = change.ContractID
		if reg.RegisterOwned != nil {
			reg.RegisterOwned(share)
		}
		learned = append(learned, share)
		if logger != nil {
			logger.Info("learned AMM share token from pool instance",
				"protocol", reg.ProtocolID, "ledger", ledgerSeq,
				"pool", change.ContractID, "share_token", share)
		}
	}
	return learned
}

// shareTokenFromInstance pulls the share-token address out of a pool's
// instance storage. The key is the symbol `TokenShare`; the match is
// case-insensitive because the fold's own instance decode is.
func shareTokenFromInstance(storage xdr.ScMap) (string, bool) {
	for _, entry := range storage {
		sym, ok := entry.Key.GetSym()
		if !ok || !strings.EqualFold(string(sym), "TokenShare") {
			continue
		}
		if addr, ok := scValAddress(entry.Val); ok && strings.HasPrefix(addr, "C") {
			return addr, true
		}
	}
	return "", false
}

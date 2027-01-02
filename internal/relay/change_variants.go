package relay

import (
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/fxdao"
	"github.com/orion/lightgate-relay/internal/lidapters/soroswap"
)

// The extract threads each contract_data change's variant as the xdr enum's
// .String() form ("LedgerEntryChangeTypeLedgerEntryRemoved" and friends). The
// blend and aquarius decoders match variants by suffix, so both forms work;
// the soroswap and fxdao decoders compare the SHORT names ("Removed",
// "Restored") exactly. Without normalization a genuine on-chain removal is
// indistinguishable from a TTL archival on their fold path — a deleted vault
// or emptied LP balance never emits its terminal row — and a
// LedgerEntryRestored write loses its variant, collapsing to a plain update.
// The raw change variant is chain truth and must flow through end to end
// (restores are the COMMON case for FxDAO's 28-day-TTL vault entries), so the
// composition root wraps those two adapters with a DecodeState that hands
// them the short forms.

// shortChangeVariants returns the change set with the xdr-enum long variant
// forms mapped to their short names. Changes already short (fixtures) and
// synthetic variants ("evicted") pass through untouched; the input slice is
// never mutated — the fold shares it with other consumers.
func shortChangeVariants(changes []bindings.ContractDataChange) []bindings.ContractDataChange {
	const prefix = "LedgerEntryChangeTypeLedgerEntry"
	out := make([]bindings.ContractDataChange, len(changes))
	copy(out, changes)
	for i := range out {
		if strings.HasPrefix(out[i].ChangeType, prefix) {
			out[i].ChangeType = strings.TrimPrefix(out[i].ChangeType, prefix)
		}
	}
	return out
}

// soroswapShortVariants wraps the soroswap adapter: DecodeState sees short
// change variants, everything else (Transform, ownership, dirty positions,
// asset registration) promotes from the embedded adapter unchanged.
type soroswapShortVariants struct {
	*soroswap.Adapter
}

// DecodeState narrows each change to its short variant before delegating.
func (a soroswapShortVariants) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	return a.Adapter.DecodeState(prior, shortChangeVariants(changes), ledgerSeq)
}

// fxdaoShortVariants wraps the fxdao adapter the same way.
type fxdaoShortVariants struct {
	*fxdao.Adapter
}

// DecodeState narrows each change to its short variant before delegating.
func (a fxdaoShortVariants) DecodeState(prior *bindings.LedgerState, changes []bindings.ContractDataChange, ledgerSeq int64) (*bindings.LedgerState, error) {
	return a.Adapter.DecodeState(prior, shortChangeVariants(changes), ledgerSeq)
}

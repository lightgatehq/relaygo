package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/outbox"
)

// RoutedLedger is one ledger's contract events fanned out by owning
// adapter, with the events no registered adapter owns quarantined rather
// than dropped — the quarantine is the audit trail for routing gaps.
type RoutedLedger struct {
	LedgerSeq  int64
	CloseTime  time.Time
	ByAdapter  map[string][]bindings.RawEventEnvelope
	Quarantine []bindings.QuarantineEvent
}

// Router assigns raw contract events to the adapter whose contract set
// claims them. It holds no state beyond the registry reference.
type Router struct {
	registry *Registry
}

// NewRouter builds a router over the given registry.
func NewRouter(registry *Registry) *Router {
	return &Router{registry: registry}
}

// RouteRawContractEvents fans a bronze ledger's contract events out by
// adapter ownership (MatchesContract), quarantining the unowned remainder.
func (r *Router) RouteRawContractEvents(bundle *db.RawLedgerBundle) *RoutedLedger {
	out := &RoutedLedger{
		LedgerSeq:  bundle.LedgerSeq,
		CloseTime:  bundle.CloseTime,
		ByAdapter:  map[string][]bindings.RawEventEnvelope{},
		Quarantine: make([]bindings.QuarantineEvent, 0, 8),
	}
	for _, evt := range bundle.ContractEvents {
		env := bindings.RawEventEnvelope{
			SchemaVersion: outbox.SchemaVersion,
			MessageType:   "contract_event",
			Subject:       outbox.SubjectContractEvent,
			LedgerSeq:     bundle.LedgerSeq,
			TxHash:        evt.TransactionHash,
			EventIndex:    evt.EventIndex,
			ContractID:    evt.ContractID,
			Topic:         evt.Topic,
			RawEvent:      evt.Raw,
			SourceName:    bundle.SourceName,
			CloseTime:     bundle.CloseTime,
			Metadata: map[string]string{
				"source_name": bundle.SourceName,
			},
		}

		reg, routeReason := r.resolveAdapter(env)
		if reg == nil {
			if plausibleBlendCandidate(env) {
				out.Quarantine = append(out.Quarantine, bindings.QuarantineEvent{
					ID:         stableQuarantineID("router", bundle.LedgerSeq, evt.TransactionHash, evt.EventIndex, evt.ContractID, "unregistered_blend_candidate"),
					AdapterID:  "relay-router",
					LedgerSeq:  bundle.LedgerSeq,
					TxHash:     evt.TransactionHash,
					EventIndex: evt.EventIndex,
					ContractID: evt.ContractID,
					Reason:     "unregistered_blend_candidate",
					RawEvent:   evt.Raw,
					Metadata: map[string]string{
						"topic": evt.Topic,
					},
				})
			}
			continue
		}
		env.Metadata["adapter_id"] = reg.AdapterID
		env.Metadata["protocol_id"] = reg.ProtocolID
		env.Metadata["route_reason"] = routeReason
		out.ByAdapter[reg.AdapterID] = append(out.ByAdapter[reg.AdapterID], env)
	}
	return out
}

// blendEventSymbols is the vocabulary of event symbols a Blend pool or
// backstop actually emits on chain. It mirrors the exact-name table the Blend
// adapter decodes with (lidapters blend.exactEventActivities) and must be kept
// in step with it. Names that only exist in fixture or legacy decoding paths —
// "liquidation" above all, which no deployed Blend contract emits — are
// deliberately absent: an on-chain liquidation surfaces as new_auction /
// fill_auction under the user-liquidation auction type.
var blendEventSymbols = map[string]struct{}{
	"supply":                  {},
	"withdraw":                {},
	"supply_collateral":       {},
	"withdraw_collateral":     {},
	"borrow":                  {},
	"repay":                   {},
	"flash_loan":              {},
	"claim":                   {},
	"new_auction":             {},
	"fill_auction":            {},
	"delete_auction":          {},
	"set_status":              {},
	"set_reserve":             {},
	"queue_set_reserve":       {},
	"cancel_set_reserve":      {},
	"update_pool":             {},
	"set_admin":               {},
	"gulp":                    {},
	"gulp_emissions":          {},
	"reserve_emission_update": {},
	"defaulted_debt":          {},
}

// topicEnvelope is the shape eventTopic serializes into RawEventEnvelope.Topic.
// Only the decoded symbols are of interest here; the base64 siblings
// (topics_xdr, data_xdr) are explicitly not, because matching text against
// base64 matches noise.
type topicEnvelope struct {
	Topics []string `json:"topics"`
}

// topicSymbols returns the decoded topic symbols of an event. Topic carries the
// JSON envelope eventTopic produces; older and synthetic paths pass a bare
// symbol string, which is treated as a single symbol.
func topicSymbols(topic string) []string {
	trimmed := strings.TrimSpace(topic)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var env topicEnvelope
		if err := json.Unmarshal([]byte(trimmed), &env); err == nil {
			return env.Topics
		}
		return nil
	}
	return strings.Fields(trimmed)
}

// plausibleBlendCandidate reports whether an event from a contract the registry
// does not know looks like Blend activity worth quarantining for review. It
// matches the event's first decoded topic symbol — the event name — against
// Blend's on-chain vocabulary exactly. It never inspects contract ids, raw
// bytes, or the base64 XDR carried alongside the symbols: a substring search
// over base64 finds keywords by chance, not by meaning.
//
// This gates quarantine only. Nothing here can produce a serving row.
func plausibleBlendCandidate(evt bindings.RawEventEnvelope) bool {
	symbols := topicSymbols(evt.Topic)
	if len(symbols) == 0 {
		return false
	}
	_, ok := blendEventSymbols[strings.ToLower(strings.TrimSpace(symbols[0]))]
	return ok
}

// resolveAdapter returns the adapter that owns an event, or nil. Ownership is
// registry identity — static seed ids plus ratified discovered contracts — and
// nothing else.
//
// There used to be a keyword fallback here that routed an unregistered contract
// to Blend when "blend", "backstop", or "pool" appeared anywhere in the
// lowercased topic envelope. Because that envelope embeds base64 XDR, the
// keyword could match inside an encoded contract address; two events from a
// contract with no relation to Blend were written as blend_activities rows that
// way. A heuristic must never be able to attribute a row to a protocol. An
// event from a contract we do not recognise is quarantined instead, which is
// the honest record of a routing gap and the input to ratifying the contract.
func (r *Router) resolveAdapter(evt bindings.RawEventEnvelope) (*AdapterRegistration, string) {
	if evt.SchemaVersion != outbox.SchemaVersion {
		return nil, ""
	}

	for _, reg := range r.registry.All() {
		if reg.MatchesContract(evt.ContractID) {
			return reg, "contract_match"
		}
	}
	return nil, ""
}

func stableQuarantineID(parts ...any) string {
	b := strings.Builder{}
	for _, part := range parts {
		if b.Len() > 0 {
			b.WriteRune('|')
		}
		b.WriteString(fmt.Sprint(part))
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

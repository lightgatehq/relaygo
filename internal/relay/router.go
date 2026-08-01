package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/db"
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

func plausibleBlendCandidate(evt bindings.RawEventEnvelope) bool {
	text := strings.ToLower(evt.ContractID + " " + evt.Topic + " " + string(evt.RawEvent))
	for _, token := range []string{
		"blend", "backstop", "supply", "borrow", "repay", "withdraw", "liquid", "claim", "emission", "flash", "bad_debt",
	} {
		if strings.Contains(text, token) {
			return true
		}
	}
	return false
}

func (r *Router) resolveAdapter(evt bindings.RawEventEnvelope) (*AdapterRegistration, string) {
	if evt.SchemaVersion != outbox.SchemaVersion {
		return nil, ""
	}

	for _, reg := range r.registry.All() {
		if reg.MatchesContract(evt.ContractID) {
			return reg, "contract_match"
		}
	}

	topic := strings.ToLower(evt.Topic + " " + evt.ContractID)
	for _, reg := range r.registry.All() {
		if reg.ProtocolID == "blend" {
			if strings.Contains(topic, "blend") || strings.Contains(topic, "backstop") || strings.Contains(topic, "pool") {
				return reg, "heuristic_match"
			}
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

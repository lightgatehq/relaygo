package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/outbox"
)

type RoutedLedger struct {
	LedgerSeq  int64
	CloseTime  time.Time
	ByAdapter  map[string][]contractsv1.RawEventEnvelope
	Quarantine []contractsv1.QuarantineEvent
}

type Router struct {
	registry *Registry
}

func NewRouter(registry *Registry) *Router {
	return &Router{registry: registry}
}

func (r *Router) RouteRawContractEvents(bundle *db.RawLedgerBundle) *RoutedLedger {
	out := &RoutedLedger{
		LedgerSeq:  bundle.LedgerSeq,
		CloseTime:  bundle.CloseTime,
		ByAdapter:  map[string][]contractsv1.RawEventEnvelope{},
		Quarantine: make([]contractsv1.QuarantineEvent, 0, 8),
	}
	for _, evt := range bundle.ContractEvents {
		env := contractsv1.RawEventEnvelope{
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
				out.Quarantine = append(out.Quarantine, contractsv1.QuarantineEvent{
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

func plausibleBlendCandidate(evt contractsv1.RawEventEnvelope) bool {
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

func (r *Router) resolveAdapter(evt contractsv1.RawEventEnvelope) (*AdapterRegistration, string) {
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

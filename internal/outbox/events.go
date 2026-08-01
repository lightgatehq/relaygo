// Package outbox turns a bronze ledger into the versioned NATS envelopes the
// downstream queue consumers receive: one message per ledger close,
// transaction, operation, and contract event, each with a deterministic
// content-derived MessageID so redelivery is idempotent. The subject and
// schema-version constants here are the wire contract the relay's queue
// router validates against.
package outbox

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/models"
)

const (
	SchemaVersion = "v1"

	SubjectLedgerClosed  = "lightgate.raw.ledger.closed.v1"
	SubjectTransaction   = "lightgate.raw.transaction.v1"
	SubjectOperation     = "lightgate.raw.operation.v1"
	SubjectContractEvent = "lightgate.raw.contract.event.v1"
)

// NATSSubject prepends the configured subject prefix, normalizing stray
// dots so a blank or dotted prefix cannot produce a malformed subject.
func NATSSubject(prefix, subject string) string {
	prefix = strings.Trim(strings.TrimSpace(prefix), ".")
	if prefix == "" {
		return subject
	}
	return prefix + "." + strings.TrimLeft(subject, ".")
}

// Envelope is the versioned message wrapper every raw event ships in:
// schema version, subject, ledger provenance, a deterministic MessageID,
// and the payload verbatim.
type Envelope struct {
	SchemaVersion string          `json:"schema_version"`
	MessageType   string          `json:"message_type"`
	Subject       string          `json:"subject"`
	LedgerSeq     int64           `json:"ledger_seq"`
	TxHash        string          `json:"tx_hash,omitempty"`
	EventIndex    *int            `json:"event_index,omitempty"`
	ContractID    string          `json:"contract_id,omitempty"`
	SourceName    string          `json:"source_name"`
	CloseTime     time.Time       `json:"close_time"`
	MessageID     string          `json:"message_id"`
	Payload       json.RawMessage `json:"payload"`
	Metadata      json.RawMessage `json:"metadata"`
}

// PendingMessage is one claimed outbox row ready to publish: the serialized
// envelope plus the row identity needed to mark the publish outcome.
type PendingMessage struct {
	ID        int64
	Subject   string
	MessageID string
	Envelope  []byte
}

// BuildRawEnvelopes decomposes one bronze ledger into its full message fan:
// a ledger-closed envelope, then one per transaction, operation, and
// contract event, in that order.
func BuildRawEnvelopes(e *models.LedgerEnvelope) ([]Envelope, error) {
	envelopes := make([]Envelope, 0, 1+len(e.Transactions)+len(e.Operations)+len(e.ContractEvents))

	ledgerPayload, err := marshalPayload(map[string]any{
		"ledger_hash":            e.Hash,
		"raw_meta_b64":           base64.StdEncoding.EncodeToString(e.Raw),
		"transaction_count":      len(e.Transactions),
		"operation_count":        len(e.Operations),
		"contract_event_count":   len(e.ContractEvents),
		"source_ingested_at_utc": e.CloseTime.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, err
	}
	envelopes = append(envelopes, newEnvelope(
		SubjectLedgerClosed,
		"ledger_closed",
		e.Sequence,
		"",
		nil,
		"",
		e.Source,
		e.CloseTime,
		ledgerPayload,
		makeMessageID(SubjectLedgerClosed, fmt.Sprintf("%d", e.Sequence)),
	))

	for _, tx := range e.Transactions {
		payload, err := marshalPayload(map[string]any{
			"tx_hash":      tx.Hash,
			"tx_index":     tx.Index,
			"succeeded":    tx.Succeeded,
			"raw_tx_b64":   base64.StdEncoding.EncodeToString(tx.Raw),
			"ledger_seq":   e.Sequence,
			"close_time":   e.CloseTime.UTC().Format(time.RFC3339Nano),
			"source_name":  e.Source,
			"schema_group": "raw_transaction_v1",
		})
		if err != nil {
			return nil, err
		}
		envelopes = append(envelopes, newEnvelope(
			SubjectTransaction,
			"transaction",
			e.Sequence,
			tx.Hash,
			nil,
			"",
			e.Source,
			e.CloseTime,
			payload,
			makeMessageID(SubjectTransaction, fmt.Sprintf("%d", e.Sequence), tx.Hash, fmt.Sprintf("%d", tx.Index)),
		))
	}

	for _, op := range e.Operations {
		opIndex := op.OperationIndex
		payload, err := marshalPayload(map[string]any{
			"tx_hash":        op.TransactionHash,
			"op_index":       op.OperationIndex,
			"op_type":        op.Type,
			"source_account": op.SourceAccount,
			"raw_op_b64":     base64.StdEncoding.EncodeToString(op.Raw),
			"ledger_seq":     e.Sequence,
			"close_time":     e.CloseTime.UTC().Format(time.RFC3339Nano),
		})
		if err != nil {
			return nil, err
		}
		envelopes = append(envelopes, newEnvelope(
			SubjectOperation,
			"operation",
			e.Sequence,
			op.TransactionHash,
			&opIndex,
			"",
			e.Source,
			e.CloseTime,
			payload,
			makeMessageID(SubjectOperation, fmt.Sprintf("%d", e.Sequence), op.TransactionHash, fmt.Sprintf("%d", op.OperationIndex)),
		))
	}

	for _, evt := range e.ContractEvents {
		if strings.TrimSpace(evt.TransactionHash) == "" {
			return nil, fmt.Errorf("contract event missing tx hash at ledger %d index %d", e.Sequence, evt.EventIndex)
		}
		if strings.TrimSpace(evt.ContractID) == "" {
			return nil, fmt.Errorf("contract event missing contract id at ledger %d index %d", e.Sequence, evt.EventIndex)
		}
		if strings.TrimSpace(evt.Topic) == "" {
			return nil, fmt.Errorf("contract event missing topic at ledger %d index %d", e.Sequence, evt.EventIndex)
		}
		eventIndex := evt.EventIndex
		payload, err := marshalPayload(map[string]any{
			"tx_hash":       evt.TransactionHash,
			"event_index":   evt.EventIndex,
			"contract_id":   evt.ContractID,
			"topic":         evt.Topic,
			"raw_event_b64": base64.StdEncoding.EncodeToString(evt.Raw),
			"ledger_seq":    e.Sequence,
			"close_time":    e.CloseTime.UTC().Format(time.RFC3339Nano),
		})
		if err != nil {
			return nil, err
		}
		envelopes = append(envelopes, newEnvelope(
			SubjectContractEvent,
			"contract_event",
			e.Sequence,
			evt.TransactionHash,
			&eventIndex,
			evt.ContractID,
			e.Source,
			e.CloseTime,
			payload,
			makeMessageID(
				SubjectContractEvent,
				fmt.Sprintf("%d", e.Sequence),
				evt.TransactionHash,
				fmt.Sprintf("%d", evt.EventIndex),
				evt.ContractID,
			),
		))
	}

	return envelopes, nil
}

func newEnvelope(
	subject string,
	messageType string,
	ledgerSeq int64,
	txHash string,
	eventIndex *int,
	contractID string,
	sourceName string,
	closeTime time.Time,
	payload json.RawMessage,
	messageID string,
) Envelope {
	return Envelope{
		SchemaVersion: SchemaVersion,
		MessageType:   messageType,
		Subject:       subject,
		LedgerSeq:     ledgerSeq,
		TxHash:        txHash,
		EventIndex:    eventIndex,
		ContractID:    contractID,
		SourceName:    sourceName,
		CloseTime:     closeTime.UTC(),
		MessageID:     messageID,
		Payload:       payload,
		Metadata:      []byte(`{}`),
	}
}

func marshalPayload(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func makeMessageID(parts ...string) string {
	joined := strings.Join(parts, "|")
	sum := sha256.Sum256([]byte(joined))
	return hex.EncodeToString(sum[:])
}

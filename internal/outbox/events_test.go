package outbox

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/models"
)

func TestBuildRawEnvelopesContractEventCompleteness(t *testing.T) {
	t.Parallel()

	closeTime := time.Unix(1710000000, 1234).UTC()
	ledger := &models.LedgerEnvelope{
		Sequence:  12345,
		CloseTime: closeTime,
		Hash:      "ledger-hash",
		Raw:       []byte("ledger-raw"),
		Source:    "fixture",
		ContractEvents: []models.RawContractEvent{
			{
				TransactionHash: "tx-hash",
				EventIndex:      7,
				ContractID:      "CPOOL",
				Topic:           `{"topics":["borrow"]}`,
				Raw:             []byte{1, 2, 3, 4},
			},
		},
	}

	got, err := BuildRawEnvelopes(ledger)
	if err != nil {
		t.Fatalf("BuildRawEnvelopes returned error: %v", err)
	}
	var contractEvt *Envelope
	for i := range got {
		if got[i].MessageType == "contract_event" {
			contractEvt = &got[i]
			break
		}
	}
	if contractEvt == nil {
		t.Fatalf("expected contract_event envelope")
	}

	if contractEvt.Subject != SubjectContractEvent {
		t.Fatalf("subject mismatch: %s", contractEvt.Subject)
	}
	if contractEvt.LedgerSeq != ledger.Sequence {
		t.Fatalf("ledger seq mismatch: got %d want %d", contractEvt.LedgerSeq, ledger.Sequence)
	}
	if contractEvt.TxHash != "tx-hash" {
		t.Fatalf("tx hash mismatch: %s", contractEvt.TxHash)
	}
	if contractEvt.EventIndex == nil || *contractEvt.EventIndex != 7 {
		t.Fatalf("event index mismatch: %+v", contractEvt.EventIndex)
	}
	if contractEvt.ContractID != "CPOOL" {
		t.Fatalf("contract id mismatch: %s", contractEvt.ContractID)
	}
	if !contractEvt.CloseTime.Equal(closeTime) {
		t.Fatalf("close time mismatch: got %s want %s", contractEvt.CloseTime, closeTime)
	}

	var payload map[string]any
	if err := json.Unmarshal(contractEvt.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	requiredKeys := []string{"contract_id", "topic", "raw_event_b64", "ledger_seq", "tx_hash", "event_index", "close_time"}
	for _, key := range requiredKeys {
		if _, ok := payload[key]; !ok {
			t.Fatalf("missing payload key %q", key)
		}
	}

	gotSecond, err := BuildRawEnvelopes(ledger)
	if err != nil {
		t.Fatalf("BuildRawEnvelopes second call returned error: %v", err)
	}
	var secondID string
	for i := range gotSecond {
		if gotSecond[i].MessageType == "contract_event" {
			secondID = gotSecond[i].MessageID
			break
		}
	}
	if secondID == "" {
		t.Fatalf("expected second contract_event envelope")
	}
	if contractEvt.MessageID != secondID {
		t.Fatalf("message_id should be deterministic: first=%s second=%s", contractEvt.MessageID, secondID)
	}
}

func TestNATSSubject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prefix  string
		subject string
		want    string
	}{
		{
			name:    "empty_prefix",
			subject: SubjectLedgerClosed,
			want:    SubjectLedgerClosed,
		},
		{
			name:    "run_prefix",
			prefix:  "lightgate.run.20260605T233141Z",
			subject: SubjectLedgerClosed,
			want:    "lightgate.run.20260605T233141Z.lightgate.raw.ledger.closed.v1",
		},
		{
			name:    "trim_extra_dots",
			prefix:  ".lightgate.run.test.",
			subject: ".lightgate.raw.ledger.closed.v1",
			want:    "lightgate.run.test.lightgate.raw.ledger.closed.v1",
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := NATSSubject(tt.prefix, tt.subject); got != tt.want {
				t.Fatalf("NATSSubject() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBuildRawEnvelopesContractEventValidation(t *testing.T) {
	t.Parallel()

	base := &models.LedgerEnvelope{
		Sequence:  9,
		CloseTime: time.Unix(0, 0).UTC(),
		Hash:      "h",
		Raw:       []byte("raw"),
		Source:    "fixture",
		ContractEvents: []models.RawContractEvent{
			{
				TransactionHash: "tx",
				EventIndex:      0,
				ContractID:      "CPOOL",
				Topic:           "blend borrow",
				Raw:             []byte("raw"),
			},
		},
	}

	tests := []struct {
		name   string
		mutate func(*models.LedgerEnvelope)
	}{
		{
			name: "missing_tx_hash",
			mutate: func(e *models.LedgerEnvelope) {
				e.ContractEvents[0].TransactionHash = ""
			},
		},
		{
			name: "missing_contract_id",
			mutate: func(e *models.LedgerEnvelope) {
				e.ContractEvents[0].ContractID = ""
			},
		},
		{
			name: "missing_topic",
			mutate: func(e *models.LedgerEnvelope) {
				e.ContractEvents[0].Topic = ""
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			cp := *base
			cp.ContractEvents = append([]models.RawContractEvent(nil), base.ContractEvents...)
			tc.mutate(&cp)
			if _, err := BuildRawEnvelopes(&cp); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

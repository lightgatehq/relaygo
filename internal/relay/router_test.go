package relay

import (
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/models"
)

func TestRouterSuppressesUnrelatedUnregisteredContracts(t *testing.T) {
	t.Parallel()

	router := NewRouter(&Registry{})
	routed := router.RouteRawContractEvents(&db.RawLedgerBundle{
		LedgerSeq:  1,
		CloseTime:  time.Unix(1, 0).UTC(),
		SourceName: "test",
		ContractEvents: []models.RawContractEvent{{
			TransactionHash: "tx-unrelated",
			EventIndex:      0,
			ContractID:      "CUNRELATED",
			Topic:           "transfer",
			Raw:             []byte(`{"type":"transfer"}`),
		}},
	})

	if len(routed.Quarantine) != 0 {
		t.Fatalf("expected unrelated unregistered contract to be suppressed, got %+v", routed.Quarantine)
	}
}

func TestRouterQuarantinesUnregisteredBlendCandidate(t *testing.T) {
	t.Parallel()

	router := NewRouter(&Registry{})
	routed := router.RouteRawContractEvents(&db.RawLedgerBundle{
		LedgerSeq:  1,
		CloseTime:  time.Unix(1, 0).UTC(),
		SourceName: "test",
		ContractEvents: []models.RawContractEvent{{
			TransactionHash: "tx-blendish",
			EventIndex:      0,
			ContractID:      "CUNKNOWN",
			Topic:           "blend supply",
			Raw:             []byte(`{"type":"supply"}`),
		}},
	})

	if len(routed.Quarantine) != 1 {
		t.Fatalf("expected one quarantine event, got %d", len(routed.Quarantine))
	}
	if routed.Quarantine[0].Reason != "unregistered_blend_candidate" {
		t.Fatalf("unexpected reason: %s", routed.Quarantine[0].Reason)
	}
}

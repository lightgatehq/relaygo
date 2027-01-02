package relay

import (
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/models"
	"github.com/orion/lightgate-relay/internal/outbox"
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
			Topic:           `{"topics":["supply","GWALLET"],"topics_xdr":["AAAADwAAAAZzdXBwbHkA"],"type":"ContractEventTypeContract"}`,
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

// collidingLiquidationTopic is the verbatim topic envelope of the event behind
// relay.lightgate.xyz#140. Its second topic — a contract address unrelated to
// Blend — encodes as base64 containing "qpoOL", which lowercases to "qpool" and
// so contains "pool". The old keyword fallback read that as a Blend match and
// wrote the event into blend_activities as a `liquidation` row, an event name
// Blend does not emit, from a contract Blend does not own.
const collidingLiquidationTopic = `{"data":"[GA3PWX3H5AIHDIWJYYS3G56HBPGDYEABCYH4WOFCXHOXMPU624J6HK5B [CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75] [65600000] [656] [7] 656 [0]]","data_xdr":"AAAAEAAAAAEAAAAHAAAAEgAAAAAAAAAANvtfZ+gQcaLJxiWzd8cLzDwQARYPyziiud12Pp7XE+MAAAAQAAAAAQAAAAEAAAASAAAAAa3vzlmu5Slo92Bh1JTCUlt1ZZ+kKWpl9JnvKeVkd+SWAAAAEAAAAAEAAAABAAAACgAAAAAAAAAAAAAAAAPo+gAAAAAQAAAAAQAAAAEAAAAKAAAAAAAAAAAAAAAAAAACkAAAABAAAAABAAAAAQAAAAMAAAAHAAAACgAAAAAAAAAAAAAAAAAAApAAAAAQAAAAAQAAAAEAAAAKAAAAAAAAAAAAAAAAAAAAAA==","topics":["Liquidation","CDFRMGHAVKNA4L72HPA25ILPUPTWUCZGEH2DPAZ4BPVH4FTEWFYMBOLV","810023ff-8acc-4647-bf09-988b2c3ffac1","a5824590-a5f7-47d3-9351-f14b55932d1b"],"topics_xdr":["AAAADwAAAAtMaXF1aWRhdGlvbgA=","AAAAEgAAAAHLFhjgqpoOL/o7wa6hb6PnagsmIfQ3gzwL6n4WZLFwwA==","AAAADgAAACQ4MTAwMjNmZi04YWNjLTQ2NDctYmYwOS05ODhiMmMzZmZhYzE=","AAAADgAAACRhNTgyNDU5MC1hNWY3LTQ3ZDMtOTM1MS1mMTRiNTU5MzJkMWI="],"type":"ContractEventTypeContract"}`

func TestRouterDoesNotRouteKeywordInBase64ToBlend(t *testing.T) {
	t.Parallel()

	if !strings.Contains(strings.ToLower(collidingLiquidationTopic), "pool") {
		t.Fatal("fixture no longer reproduces the base64 keyword collision")
	}

	router := NewRouter(&Registry{
		all: []*AdapterRegistration{{
			AdapterID:  "blend",
			ProtocolID: "blend",
		}},
	})
	routed := router.RouteRawContractEvents(&db.RawLedgerBundle{
		LedgerSeq:  64103442,
		CloseTime:  time.Unix(1, 0).UTC(),
		SourceName: "test",
		ContractEvents: []models.RawContractEvent{{
			TransactionHash: "tx-colliding",
			EventIndex:      0,
			ContractID:      "CCG5EWFY2KCWWYYEIUMIRG6WSAQFLDR5QE5FMCWY25N36XA5GYTCPQWR",
			Topic:           collidingLiquidationTopic,
			Raw:             []byte(collidingLiquidationTopic),
		}},
	})

	if len(routed.ByAdapter) != 0 {
		t.Fatalf("event routed to an adapter: %+v", routed.ByAdapter)
	}
	if len(routed.Quarantine) != 0 {
		t.Fatalf("Liquidation is not a Blend event symbol, expected no quarantine, got %+v", routed.Quarantine)
	}
}

func TestPlausibleBlendCandidateIgnoresBase64AndRawBytes(t *testing.T) {
	t.Parallel()

	if plausibleBlendCandidate(bindings.RawEventEnvelope{
		ContractID: "CCG5EWFY2KCWWYYEIUMIRG6WSAQFLDR5QE5FMCWY25N36XA5GYTCPQWR",
		Topic:      collidingLiquidationTopic,
		RawEvent:   []byte(collidingLiquidationTopic),
	}) {
		t.Fatal("base64 payload spelling a keyword must not read as a Blend candidate")
	}

	if plausibleBlendCandidate(bindings.RawEventEnvelope{
		ContractID: "CBACKSTOPISH",
		Topic:      `{"topics":["transfer","GWALLET"]}`,
		RawEvent:   []byte(`{"note":"supply borrow repay emission liquid claim"}`),
	}) {
		t.Fatal("keywords in the contract id or raw bytes must not read as a Blend candidate")
	}

	if !plausibleBlendCandidate(bindings.RawEventEnvelope{
		ContractID: "CUNKNOWN",
		Topic:      `{"topics":["fill_auction","CPOOL","2"]}`,
	}) {
		t.Fatal("a real Blend event symbol must still read as a candidate")
	}
}

func TestResolveAdapterHasNoKeywordFallback(t *testing.T) {
	t.Parallel()

	router := NewRouter(&Registry{
		all: []*AdapterRegistration{{
			AdapterID:  "blend",
			ProtocolID: "blend",
		}},
	})

	// A real Blend event symbol from a contract the registry does not know is
	// quarantined for ratification, never attributed to the Blend adapter.
	reg, reason := router.resolveAdapter(bindings.RawEventEnvelope{
		SchemaVersion: outbox.SchemaVersion,
		ContractID:    "CUNREGISTEREDPOOL",
		Topic:         `{"topics":["fill_auction","CBORROWER","2"],"data":"blend backstop pool"}`,
	})
	if reg != nil {
		t.Fatalf("unregistered contract routed to %s with reason %q", reg.AdapterID, reason)
	}
}

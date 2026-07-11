package relay

import (
	"reflect"
	"testing"

	"github.com/daccred/lidapters/bindings"
	"github.com/daccred/lidapters/blend/contracts"
	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

func TestFoldCheckpointRoundTripsCompleteLedgerState(t *testing.T) {
	state := &bindings.LedgerState{
		Pools:                []contracts.PoolState{{ContractID: "CPOOL"}},
		Users:                []contracts.UserReservePosition{{}},
		Backstops:            []contracts.BackstopPosition{{}},
		PendingUserPositions: []contracts.PendingUserPosition{{}},
		Oracles:              []contracts.OracleState{{ContractID: "CORACLE"}},
		PriceFeeds:           []contracts.PriceFeedState{{ContractID: "CFEED"}},
		OracleAggregators:    []contracts.OracleAggregatorState{{ContractID: "CAGG"}},
		Assets:               []contracts.AssetMetadata{{ContractID: "CASSET"}},
	}
	checkpoint, err := encodeLedgerState("blend", 123, "fingerprint", state)
	if err != nil {
		t.Fatalf("encode checkpoint: %v", err)
	}
	decoded, err := decodeLedgerState(orion.LoadedFoldCheckpoint{
		AdapterID:         checkpoint.AdapterID,
		LedgerSeq:         checkpoint.LedgerSeq,
		StateVersion:      checkpoint.StateVersion,
		ConfigFingerprint: checkpoint.ConfigFingerprint,
		StateJSON:         checkpoint.StateJSON,
		StateChecksum:     checkpoint.StateChecksum,
	}, "fingerprint")
	if err != nil {
		t.Fatalf("decode checkpoint: %v", err)
	}
	if !reflect.DeepEqual(decoded, state) {
		t.Fatalf("checkpoint round trip differs:\n got: %#v\nwant: %#v", decoded, state)
	}
}

func TestFoldCheckpointRejectsIncompatibleVersionAndChecksum(t *testing.T) {
	checkpoint, err := encodeLedgerState("blend", 123, "fingerprint", &bindings.LedgerState{})
	if err != nil {
		t.Fatalf("encode checkpoint: %v", err)
	}
	loaded := orion.LoadedFoldCheckpoint{
		AdapterID:         checkpoint.AdapterID,
		LedgerSeq:         checkpoint.LedgerSeq,
		StateVersion:      checkpoint.StateVersion + 1,
		ConfigFingerprint: checkpoint.ConfigFingerprint,
		StateJSON:         checkpoint.StateJSON,
		StateChecksum:     checkpoint.StateChecksum,
	}
	if _, err := decodeLedgerState(loaded, "fingerprint"); err == nil {
		t.Fatal("incompatible state version should fail")
	}
	loaded.StateVersion = checkpoint.StateVersion
	loaded.StateChecksum = "bad"
	if _, err := decodeLedgerState(loaded, "fingerprint"); err == nil {
		t.Fatal("checksum mismatch should fail")
	}
}

func TestRelayStateFingerprintIgnoresModeButIncludesRegistry(t *testing.T) {
	base := &config.RelayConfig{Mode: "replay", NetworkPassphrase: "network", Registry: config.RelayRegistryConfig{Blend: config.RelayBlendConfig{AdapterID: "blend"}}}
	a, err := RelayStateConfigFingerprint(base)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	live := *base
	live.Mode = "live"
	b, _ := RelayStateConfigFingerprint(&live)
	if a != b {
		t.Fatal("replay/live mode should not invalidate fold state")
	}
	live.Registry.Blend.PriceFeeds = config.ContractRefs("CFEED")
	c, _ := RelayStateConfigFingerprint(&live)
	if c == a {
		t.Fatal("price-feed registration must change fold fingerprint")
	}
}

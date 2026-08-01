package relay

import (
	"crypto/sha256"
	"fmt"
	"reflect"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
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

// TestFoldCheckpointDecodesPreArchiveStateJSON pins mechanical restore
// compatibility with checkpoints written by relay c7e8bba under lidapters
// v0.8.0 (fingerprint cf53793d..., cursor relay_blend @63,415,287): that
// generation's LedgerState JSON predates the additive Archived/
// ArchivedLedgerSeq fields, so it must still decode — the new fields default
// to their zero values (not archived). Note the SEMANTIC caveat documented in
// the PR: such a checkpoint's Users set already lacks every holder the
// v0.8.0 fold wrongly purged on TTL lapse before the checkpoint ledger;
// recovering them requires a from-floor re-derive, not a restore.
func TestFoldCheckpointDecodesPreArchiveStateJSON(t *testing.T) {
	// A v0.8.0-shaped state payload: no Archived/ArchivedLedgerSeq keys anywhere.
	preArchiveJSON := []byte(`{"Pools":null,"Users":[{"Address":"GCA5FO3F","PoolContractID":"CPOOL","AssetID":"CASSET2","PositionType":"collateral","BTokensRaw":"10766","DTokensRaw":""}],"Backstops":null,"PendingUserPositions":null,"Oracles":null,"PriceFeeds":null,"OracleAggregators":null,"Assets":null}`)
	checkpoint, err := encodeLedgerState("blend", 63_415_287, "cf53793d", &bindings.LedgerState{})
	if err != nil {
		t.Fatalf("encode checkpoint: %v", err)
	}
	decoded, err := decodeLedgerState(orion.LoadedFoldCheckpoint{
		AdapterID:         checkpoint.AdapterID,
		LedgerSeq:         63_415_287,
		StateVersion:      checkpoint.StateVersion,
		ConfigFingerprint: "cf53793d",
		StateJSON:         preArchiveJSON,
		StateChecksum:     sha256Hex(preArchiveJSON),
	}, "cf53793d")
	if err != nil {
		t.Fatalf("pre-archive state JSON must decode under the new bindings: %v", err)
	}
	if len(decoded.Users) != 1 || decoded.Users[0].Archived || decoded.Users[0].ArchivedLedgerSeq != 0 {
		t.Fatalf("pre-archive user must decode as not-archived, got %+v", decoded.Users)
	}
}

func sha256Hex(b []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(b))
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

// TestRelayStateFingerprintIgnoresEmissionMode pins checkpoint compatibility
// across the dirty-emission rollout: emission_mode changes how gold is
// EMITTED from folded state, not the fold itself, so flipping it must never
// invalidate a stored fold checkpoint (e.g. the c7e8bba/v0.8.0 lattice at
// relay_blend @63,415,287).
func TestRelayStateFingerprintIgnoresEmissionMode(t *testing.T) {
	base := &config.RelayConfig{Mode: "replay", NetworkPassphrase: "network", Registry: config.RelayRegistryConfig{Blend: config.RelayBlendConfig{AdapterID: "blend"}}}
	a, err := RelayStateConfigFingerprint(base)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	dirty := *base
	dirty.EmissionMode = "dirty"
	b, _ := RelayStateConfigFingerprint(&dirty)
	full := *base
	full.EmissionMode = "full"
	c, _ := RelayStateConfigFingerprint(&full)
	if a != b || a != c {
		t.Fatal("emission_mode must not perturb the fold-checkpoint fingerprint")
	}
}

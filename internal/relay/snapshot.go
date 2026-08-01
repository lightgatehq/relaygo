package relay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"runtime/debug"
	"sort"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// silverSnapshotSchema names what the dump's states payload is, so a consumer
// can refuse a snapshot whose shape it does not understand. The shape of
// bindings.LedgerState follows the pinned lidapters module version in the
// header — a version bump that changes the struct invalidates old snapshots.
const silverSnapshotSchema = "bindings.LedgerState per adapter ID; shape follows the lidapters module version in this header"

type silverSnapshotHeader struct {
	Ledger           int64  `json:"ledger"`
	LidaptersVersion string `json:"lidapters_version"`
	StateSHA256      string `json:"state_sha256"`
	Schema           string `json:"schema"`
}

// maybeDumpSilverSnapshot fires the configured silver dump when the fold has
// just advanced past the pinned ledger: every registered adapter's accumulator
// (priorState — the silver layer) is serialized to Snapshot.Path. A dump
// failure is a hard error: the operator pinned this ledger to get the file,
// so failing loudly beats completing the run without it.
func (s *Service) maybeDumpSilverSnapshot(ledgerSeq int64) error {
	cfg := s.Config.Snapshot
	if cfg.Path == "" || cfg.DumpAtLedger == 0 || ledgerSeq != cfg.DumpAtLedger {
		return nil
	}
	states := map[string]*bindings.LedgerState{}
	for _, reg := range s.Registry.All() {
		if reg.priorState != nil {
			states[reg.AdapterID] = reg.priorState
		}
	}
	if err := dumpSilverSnapshot(cfg.Path, ledgerSeq, states); err != nil {
		return fmt.Errorf("dump silver snapshot at ledger %d: %w", ledgerSeq, err)
	}
	s.Logger.Info("dumped silver snapshot", "ledger", ledgerSeq, "path", cfg.Path, "adapters", len(states))
	return nil
}

// dumpSilverSnapshot writes the snapshot file: a header {ledger, lidapters
// module version, sha256 of the states payload, schema note} plus the states
// themselves. The hash is computed over the exact JSON bytes embedded in the
// file, so `sha256(marshal(states)) == header.state_sha256` is independently
// checkable. Written via temp file + rename so a crash mid-write never leaves
// a truncated file at the configured path.
func dumpSilverSnapshot(path string, ledgerSeq int64, states map[string]*bindings.LedgerState) error {
	statesJSON, err := marshalSnapshotStates(states)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(statesJSON)
	doc := struct {
		Header silverSnapshotHeader `json:"header"`
		States json.RawMessage      `json:"states"`
	}{
		Header: silverSnapshotHeader{
			Ledger:           ledgerSeq,
			LidaptersVersion: lidaptersVersion(),
			StateSHA256:      hex.EncodeToString(sum[:]),
			Schema:           silverSnapshotSchema,
		},
		States: statesJSON,
	}
	// Compact on purpose: encoding/json re-indents an embedded RawMessage under
	// MarshalIndent, which would make the file's states bytes differ from the
	// hashed ones. Compact marshaling preserves the already-compact payload
	// byte-for-byte, keeping `sha256(states bytes in file) == header.state_sha256`
	// literally true. Read the header with jq.
	out, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, out, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// marshalSnapshotStates serializes the per-adapter states with a stable key
// order (json.Marshal of a map sorts keys, but building through an ordered
// intermediate keeps that property explicit) so the same states always hash
// identically.
func marshalSnapshotStates(states map[string]*bindings.LedgerState) ([]byte, error) {
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	buf := []byte("{")
	for i, id := range ids {
		key, err := json.Marshal(id)
		if err != nil {
			return nil, err
		}
		val, err := json.Marshal(states[id])
		if err != nil {
			return nil, err
		}
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, key...)
		buf = append(buf, ':')
		buf = append(buf, val...)
	}
	return append(buf, '}'), nil
}

// lidaptersVersion reports the provenance of the adapter code that defines
// the LedgerState shape. The lidapters library now lives in this repository
// (internal/lidapters), so the schema authority is the host binary itself,
// identified by its VCS revision.
func lidaptersVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "internal"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			return "internal@" + s.Value
		}
	}
	return "internal"
}

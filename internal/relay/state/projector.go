package state

import (
	"time"

	"github.com/daccred/lidapters/bindings"
)

// Projector is the relay-owned, protocol-agnostic state core. It is the harness
// that drives a single injected ProtocolAdapter: it extracts the raw
// contract_data deltas (protocol-agnostic, with the eviction/TTL fold), filters
// them to the adapter via OwnsContract, and hands the owned changes to the
// adapter's DecodeState. Orchestration lives in relay; protocol decode lives in the
// adapter — adding a protocol is just injecting a different adapter here.
//
// The adapter is a stateless PURE reducer. The cross-ledger accumulator is the
// *bindings.LedgerState, which is relay/projector-owned (the state core) and
// threaded explicitly prior->next through Project; the projector keeps NO mutable
// per-ledger field. Pure-reducer was chosen over an opaque accumulator handle
// precisely so the conformance harness's reference leg is trivially run-twice
// byte-identical: with no hidden scratch on either the projector or the adapter,
// Project(prior, meta, seq) is a deterministic function of its inputs, so two runs
// over the same range yield identical output.
type Projector struct {
	adapter           bindings.ProtocolAdapter
	networkPassphrase string
}

// NewProjector builds a projector around an injected adapter. The network
// passphrase is config (a constant), not per-ledger state, so it does not break the
// pure-reducer property — there is no DB, NATS, or clock here by construction.
func NewProjector(adapter bindings.ProtocolAdapter, networkPassphrase string) *Projector {
	return &Projector{adapter: adapter, networkPassphrase: networkPassphrase}
}

// Project folds one ledger's raw close-meta into typed state, threading the prior
// accumulator into the next. rawMeta is supplied by the caller (the edge reads it
// from bronze) so the projector touches no IO and stays unit-testable and
// deterministic. prior may be nil for the first ledger.
func (p *Projector) Project(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64) (*bindings.LedgerState, error) {
	next, _, err := p.ProjectWithConfig(prior, rawMeta, ledgerSeq)
	return next, err
}

// ProjectWithConfig folds one ledger like Project and, additionally, returns the
// adapter's opaque config records for this ledger. The projector stays a pure
// reducer: it hands the freshly folded state and the owned changes to the adapter's
// ConfigRecords (pure), which DECLARES the config changes as opaque records. The
// relay host then PERSISTS them — no I/O happens here, so the fold stays run-twice
// byte-identical. Adapters that do not implement ConfigStateful yield no records.
//
// This is ProjectWithConfigMode with fullBuild=true: every caller here gets the
// COMPLETE folded state (Users/PendingUserPositions materialized), matching
// lidapters' behavior before issue #67's fix. The relay's own hot per-ledger
// fold loop (service.go) calls ProjectWithConfigMode/ProjectExtractedWithConfigMode
// directly so it can request the cheap path most ledgers and the full build
// only at checkpoint boundaries and cold-start hydration.
func (p *Projector) ProjectWithConfig(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	return p.ProjectWithConfigMode(prior, rawMeta, ledgerSeq, true)
}

// ProjectWithConfigMode is ProjectWithConfig with fullBuild explicit. See
// ProjectExtractedWithConfigMode for what the flag controls.
func (p *Projector) ProjectWithConfigMode(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64, fullBuild bool) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	changes, closeTime, err := ExtractContractDataChanges(p.networkPassphrase, rawMeta)
	if err != nil {
		return nil, nil, err
	}
	return p.ProjectExtractedWithConfigMode(prior, changes, closeTime, ledgerSeq, fullBuild)
}

// ProjectExtractedWithConfig is ProjectWithConfig with the extraction already
// done — the seam decode-ahead replay feeds. It is ProjectExtractedWithConfigMode
// with fullBuild=true; see that method's doc for what the flag controls.
func (p *Projector) ProjectExtractedWithConfig(prior *bindings.LedgerState, changes []bindings.ContractDataChange, closeTime time.Time, ledgerSeq int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	return p.ProjectExtractedWithConfigMode(prior, changes, closeTime, ledgerSeq, true)
}

// ProjectExtractedWithConfigMode is ProjectExtractedWithConfig with fullBuild
// explicit. The split line between extraction and here is deliberate: the
// extraction (LCM unmarshal + change/TTL/eviction fold) is stateless and safe
// to run concurrently ahead of the fold cursor, but the OwnsContract filter
// below is NOT — discovery registers ownership mid-fold, so filtering at
// decode time could drop a pool's changes in the window between its factory
// deploy and its ledger being folded. Everything from the filter down stays on
// the single fold thread.
//
// fullBuild=true requests the adapter's full-build decode
// (bindings.FullStateDecoder.DecodeStateFullAt) when the adapter offers it: the
// returned state's Users/PendingUserPositions are always fully materialized —
// the behavior every lidapters version before issue #67's fix had
// unconditionally, on every ledger. fullBuild=false uses the adapter's
// ordinary DecodeStateAt/DecodeState, which for lidapters' incremental state
// mode now (post-#67) skips that materialization and leaves those two slices
// nil, relying on the caller to read the per-ledger dirty set
// (bindings.DirtyPositionsProvider) and a per-pair accessor (e.g.
// blend.Adapter.UserPositions) instead of the flat slices. An adapter without
// FullStateDecoder gets identical behavior regardless of fullBuild (paranoid
// mode: no cheaper path exists either way).
//
// The relay's hot per-ledger fold loop (service.go) calls this directly with
// fullBuild true only at checkpoint boundaries and cold-start hydration —
// everywhere else (Project/ProjectWithConfig/ProjectExtractedWithConfig, and
// every other caller in this repo: the i4 conformance harness, seed-gold,
// tests) keeps requesting the full build, unchanged from before this flag
// existed.
func (p *Projector) ProjectExtractedWithConfigMode(prior *bindings.LedgerState, changes []bindings.ContractDataChange, closeTime time.Time, ledgerSeq int64, fullBuild bool) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	var err error
	owned := make([]bindings.ContractDataChange, 0, len(changes))
	for _, change := range changes {
		if p.adapter.OwnsContract(change.ContractID) {
			owned = append(owned, change)
		}
	}

	// Prefer the close-time-aware decode when the adapter offers it. The close
	// time is decoded from the same raw meta as the changes (fold input, not a
	// clock), so the pure-reducer / run-twice property is intact; it is what
	// lets a time-dependent decode — the mainnet oracle-aggregators' MaxAge
	// staleness window — age a silent price feed out instead of serving its
	// last price forever.
	var next *bindings.LedgerState
	if fullBuild {
		if full, ok := p.adapter.(bindings.FullStateDecoder); ok {
			next, err = full.DecodeStateFullAt(prior, owned, ledgerSeq, closeTime)
		} else if decoder, ok := p.adapter.(bindings.CloseTimeStateDecoder); ok {
			next, err = decoder.DecodeStateAt(prior, owned, ledgerSeq, closeTime)
		} else {
			next, err = p.adapter.DecodeState(prior, owned, ledgerSeq)
		}
	} else if decoder, ok := p.adapter.(bindings.CloseTimeStateDecoder); ok {
		next, err = decoder.DecodeStateAt(prior, owned, ledgerSeq, closeTime)
	} else {
		next, err = p.adapter.DecodeState(prior, owned, ledgerSeq)
	}
	if err != nil {
		return nil, nil, err
	}

	var records []bindings.ConfigRecord
	if cs, ok := p.adapter.(bindings.ConfigStateful); ok {
		records = cs.ConfigRecords(next, owned, ledgerSeq)
	}
	return next, records, nil
}

// ConfigStateful reports the adapter's config-persistence capability, or (nil,
// false) when the adapter manages no cross-restart config. The relay uses it to
// discover the config kinds/schema to persist and to hydrate priorState on cold
// start, without importing any protocol package.
func (p *Projector) ConfigStateful() (bindings.ConfigStateful, bool) {
	cs, ok := p.adapter.(bindings.ConfigStateful)
	return cs, ok
}

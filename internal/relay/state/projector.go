package state

import (
	contractsv1 "github.com/daccred/lidapters/contracts/v1"
)

// Projector is the relay-owned, protocol-agnostic state core. It is the harness
// that drives a single injected ProtocolAdapter: it extracts the raw
// contract_data deltas (protocol-agnostic, with the eviction/TTL fold), filters
// them to the adapter via OwnsContract, and hands the owned changes to the
// adapter's DecodeState. Orchestration lives in relay; protocol decode lives in the
// adapter — adding a protocol is just injecting a different adapter here.
//
// The adapter is a stateless PURE reducer. The cross-ledger accumulator is the
// *contractsv1.LedgerState, which is relay/projector-owned (the state core) and
// threaded explicitly prior->next through Project; the projector keeps NO mutable
// per-ledger field. Pure-reducer was chosen over an opaque accumulator handle
// precisely so the conformance harness's reference leg is trivially run-twice
// byte-identical: with no hidden scratch on either the projector or the adapter,
// Project(prior, meta, seq) is a deterministic function of its inputs, so two runs
// over the same range yield identical output.
type Projector struct {
	adapter           contractsv1.ProtocolAdapter
	networkPassphrase string
}

// NewProjector builds a projector around an injected adapter. The network
// passphrase is config (a constant), not per-ledger state, so it does not break the
// pure-reducer property — there is no DB, NATS, or clock here by construction.
func NewProjector(adapter contractsv1.ProtocolAdapter, networkPassphrase string) *Projector {
	return &Projector{adapter: adapter, networkPassphrase: networkPassphrase}
}

// Project folds one ledger's raw close-meta into typed state, threading the prior
// accumulator into the next. rawMeta is supplied by the caller (the edge reads it
// from bronze) so the projector touches no IO and stays unit-testable and
// deterministic. prior may be nil for the first ledger.
func (p *Projector) Project(prior *contractsv1.LedgerState, rawMeta []byte, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	next, _, err := p.ProjectWithConfig(prior, rawMeta, ledgerSeq)
	return next, err
}

// ProjectWithConfig folds one ledger like Project and, additionally, returns the
// adapter's opaque config records for this ledger. The projector stays a pure
// reducer: it hands the freshly folded state and the owned changes to the adapter's
// ConfigRecords (pure), which DECLARES the config changes as opaque records. The
// relay host then PERSISTS them — no I/O happens here, so the fold stays run-twice
// byte-identical. Adapters that do not implement ConfigStateful yield no records.
func (p *Projector) ProjectWithConfig(prior *contractsv1.LedgerState, rawMeta []byte, ledgerSeq int64) (*contractsv1.LedgerState, []contractsv1.ConfigRecord, error) {
	changes, err := ExtractContractDataChanges(p.networkPassphrase, rawMeta)
	if err != nil {
		return nil, nil, err
	}

	owned := make([]contractsv1.ContractDataChange, 0, len(changes))
	for _, change := range changes {
		if p.adapter.OwnsContract(change.ContractID) {
			owned = append(owned, change)
		}
	}

	next, err := p.adapter.DecodeState(prior, owned, ledgerSeq)
	if err != nil {
		return nil, nil, err
	}

	var records []contractsv1.ConfigRecord
	if cs, ok := p.adapter.(contractsv1.ConfigStateful); ok {
		records = cs.ConfigRecords(next, owned, ledgerSeq)
	}
	return next, records, nil
}

// ConfigStateful reports the adapter's config-persistence capability, or (nil,
// false) when the adapter manages no cross-restart config. The relay uses it to
// discover the config kinds/schema to persist and to hydrate priorState on cold
// start, without importing any protocol package.
func (p *Projector) ConfigStateful() (contractsv1.ConfigStateful, bool) {
	cs, ok := p.adapter.(contractsv1.ConfigStateful)
	return cs, ok
}

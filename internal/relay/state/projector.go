package state

import (
	contractsv1 "github.com/daccred/lidapters/contracts/v1"
)

// Projector is the relay-owned, protocol-agnostic state core (D-04). It is the
// harness that drives a single injected ProtocolAdapter: it extracts the raw
// contract_data deltas (protocol-agnostic, with the D-09 eviction/TTL fold),
// filters them to the adapter via OwnsContract, and hands the owned changes to the
// adapter's DecodeState. Orchestration lives in relay; protocol decode lives in the
// adapter — adding a protocol is just injecting a different adapter here.
//
// D-20: the adapter is a stateless PURE reducer. The cross-ledger accumulator is
// the *contractsv1.LedgerState, which is relay/projector-owned (the state core) and
// threaded explicitly prior->next through Project; the projector keeps NO mutable
// per-ledger field. Pure-reducer was chosen over an opaque accumulator handle
// precisely so the I4 reference leg is trivially run-twice byte-identical: with no
// hidden scratch on either the projector or the adapter, Project(prior, meta, seq)
// is a deterministic function of its inputs, so two runs over the same range yield
// identical output (the determinism gate, D-03).
type Projector struct {
	adapter           contractsv1.ProtocolAdapter
	networkPassphrase string
}

// NewProjector builds a projector around an injected adapter (D-04). The network
// passphrase is config (a constant), not per-ledger state, so it does not break the
// pure-reducer property — there is no DB, NATS, or clock here by construction.
func NewProjector(adapter contractsv1.ProtocolAdapter, networkPassphrase string) *Projector {
	return &Projector{adapter: adapter, networkPassphrase: networkPassphrase}
}

// Project folds one ledger's raw close-meta into typed state, threading the prior
// accumulator into the next (D-04/D-20). rawMeta is supplied by the caller (the
// future edge reads it from bronze) so the projector touches no IO and stays
// unit-testable and I4-deterministic. prior may be nil for the first ledger.
func (p *Projector) Project(prior *contractsv1.LedgerState, rawMeta []byte, ledgerSeq int64) (*contractsv1.LedgerState, error) {
	changes, err := ExtractContractDataChanges(p.networkPassphrase, rawMeta)
	if err != nil {
		return nil, err
	}

	owned := make([]contractsv1.ContractDataChange, 0, len(changes))
	for _, change := range changes {
		if p.adapter.OwnsContract(change.ContractID) {
			owned = append(owned, change)
		}
	}

	return p.adapter.DecodeState(prior, owned, ledgerSeq)
}

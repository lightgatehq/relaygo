// Package models defines the bronze row shapes shared between the relay and
// lightgate ingest: a closed ledger and its decomposed transactions,
// operations, and contract events, each carrying its raw XDR alongside the
// indexed columns. These mirror the bronze tables; they carry no behavior.
package models

import "time"

// LedgerEnvelope is one closed ledger as bronze stores it: the raw
// LedgerCloseMeta plus the decomposed transaction, operation, and contract
// event rows and their counts.
type LedgerEnvelope struct {
	Sequence  int64
	CloseTime time.Time
	Hash      string
	Raw       []byte
	Source    string

	TransactionCount   int
	OperationCount     int
	ContractEventCount int

	Transactions   []RawTransaction
	Operations     []RawOperation
	ContractEvents []RawContractEvent
}

// RawTransaction is one transaction row: hash, position in the ledger,
// success flag, and the raw envelope XDR.
type RawTransaction struct {
	Hash      string
	Index     int
	Succeeded bool
	Raw       []byte
}

// RawOperation is one operation row, keyed by its parent transaction hash
// and its index within it.
type RawOperation struct {
	TransactionHash string
	OperationIndex  int
	Type            string
	SourceAccount   string
	Raw             []byte
}

// RawContractEvent is one Soroban contract event row with its raw XDR;
// ContractID scopes the routing the relay does.
type RawContractEvent struct {
	TransactionHash string
	EventIndex      int
	ContractID      string
	Topic           string
	Raw             []byte
}

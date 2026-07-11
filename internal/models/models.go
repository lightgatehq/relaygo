package models

import "time"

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

type RawTransaction struct {
	Hash      string
	Index     int
	Succeeded bool
	Raw       []byte
}

type RawOperation struct {
	TransactionHash string
	OperationIndex  int
	Type            string
	SourceAccount   string
	Raw             []byte
}

type RawContractEvent struct {
	TransactionHash string
	EventIndex      int
	ContractID      string
	Topic           string
	Raw             []byte
}

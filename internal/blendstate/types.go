package blendstate

import (
	"encoding/json"
	"time"
)

type RawLedgerMeta struct {
	LedgerSeq          int64
	CloseTime          time.Time
	RawMeta            []byte
	ContractEventCount int
}

type ContractDataChange struct {
	ContractID         string
	KeyHash            string
	KeyXDR             string
	KeyJSON            json.RawMessage
	Durability         string
	ValueXDR           *string
	ValueJSON          json.RawMessage
	ChangeType         string
	Live               bool
	LastModifiedLedger uint32
}

type SyncCheckpoint struct {
	LastLedger         int64
	LastSnapshotLedger int64
}

type DiscoveredContract struct {
	ContractID      string
	Kind            string
	FirstSeenLedger int64
	LastSeenLedger  int64
	Metadata        json.RawMessage
}

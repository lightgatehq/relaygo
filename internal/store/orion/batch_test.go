package orion

import (
	"context"
	"testing"
)

func TestPersistLedgersRejectsOutOfOrderBatchBeforeDatabaseUse(t *testing.T) {
	store := &Store{}
	err := store.PersistLedgers(context.Background(), "cursor", "event_backfill", 12, []LedgerPersist{{LedgerSeq: 12}, {LedgerSeq: 10}})
	if err == nil {
		t.Fatal("out-of-order gold batch should fail")
	}
}

func TestPersistLedgersRejectsBatchAheadOfCursorBeforeDatabaseUse(t *testing.T) {
	store := &Store{}
	err := store.PersistLedgers(context.Background(), "cursor", "event_backfill", 11, []LedgerPersist{{LedgerSeq: 12}})
	if err == nil {
		t.Fatal("gold batch ahead of cursor should fail")
	}
}

func TestPersistLedgersCapsTransactionAtOneThousand(t *testing.T) {
	store := &Store{}
	ledgers := make([]LedgerPersist, 1001)
	for i := range ledgers {
		ledgers[i].LedgerSeq = int64(i + 1)
	}
	if err := store.PersistLedgers(context.Background(), "cursor", "event_backfill", 1001, ledgers); err == nil {
		t.Fatal("gold batch above 1000 ledgers should fail")
	}
}

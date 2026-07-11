package orion

import (
	"context"
	"testing"
	"time"
)

func TestFoldCheckpointAndCursorCommitAtomically(t *testing.T) {
	pool := newTestPool(t)
	store := New(pool)
	ctx := context.Background()
	valid := FoldCheckpoint{
		AdapterID:         "blend",
		LedgerSeq:         10,
		StateVersion:      1,
		ConfigFingerprint: "fingerprint",
		StateJSON:         []byte(`{"Pools":[]}`),
		StateChecksum:     "checksum",
	}
	err := store.PersistLedgers(ctx, "relay_blend", "event_backfill", 11, []LedgerPersist{
		{LedgerSeq: 10, CloseTime: time.Unix(10, 0), FoldCheckpoints: []FoldCheckpoint{valid}},
		{LedgerSeq: 11, CloseTime: time.Unix(11, 0), FoldCheckpoints: []FoldCheckpoint{{AdapterID: "blend", LedgerSeq: 11}}},
	})
	if err == nil {
		t.Fatal("invalid second checkpoint should abort transaction")
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM relay_fold_checkpoints`).Scan(&count); err != nil {
		t.Fatalf("count checkpoints: %v", err)
	}
	if count != 0 {
		t.Fatalf("checkpoint survived rolled-back transaction: %d", count)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM cursors WHERE name='relay_blend'`).Scan(&count); err != nil {
		t.Fatalf("count cursors: %v", err)
	}
	if count != 0 {
		t.Fatalf("cursor survived rolled-back transaction: %d", count)
	}

	if err := store.PersistLedgers(ctx, "relay_blend", "event_backfill", 10, []LedgerPersist{{
		LedgerSeq: 10, CloseTime: time.Unix(10, 0), FoldCheckpoints: []FoldCheckpoint{valid},
	}}); err != nil {
		t.Fatalf("commit checkpoint: %v", err)
	}
	var cursor int64
	if err := pool.QueryRow(ctx, `SELECT ledger FROM cursors WHERE name='relay_blend'`).Scan(&cursor); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursor != 10 {
		t.Fatalf("cursor = %d, want 10", cursor)
	}
	checkpoints, err := store.LoadLatestFoldCheckpoints(ctx, "relay_blend", 10)
	if err != nil || len(checkpoints) != 1 || checkpoints[0].LedgerSeq != 10 {
		t.Fatalf("load checkpoint: checkpoints=%+v err=%v", checkpoints, err)
	}
}

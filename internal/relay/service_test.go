package relay

import (
	"testing"
	"time"
)

func TestCapReplayEndLedgerForCoverageWaitsWhenCheckpointBeforeStart(t *testing.T) {
	end, ready := capReplayEndLedgerForCoverage(100, 200, 99)
	if ready {
		t.Fatal("expected replay to wait for state coverage")
	}
	if end != 200 {
		t.Fatalf("expected requested end ledger to be retained while waiting, got %d", end)
	}
}

func TestCapReplayEndLedgerForCoverageCapsEndLedger(t *testing.T) {
	end, ready := capReplayEndLedgerForCoverage(100, 200, 150)
	if !ready {
		t.Fatal("expected replay to be ready with capped coverage")
	}
	if end != 150 {
		t.Fatalf("expected replay end ledger to cap at checkpoint 150, got %d", end)
	}
}

func TestCapReplayEndLedgerForCoverageKeepsCoveredEndLedger(t *testing.T) {
	end, ready := capReplayEndLedgerForCoverage(100, 200, 250)
	if !ready {
		t.Fatal("expected replay to be ready")
	}
	if end != 200 {
		t.Fatalf("expected replay end ledger to remain 200, got %d", end)
	}
}

func TestLiveCoverageRetryDelayStaysBelowAckWait(t *testing.T) {
	if got := liveCoverageRetryDelay(30 * time.Second); got != 2*time.Second {
		t.Fatalf("expected default retry delay, got %s", got)
	}
	if got := liveCoverageRetryDelay(time.Second); got != 500*time.Millisecond {
		t.Fatalf("expected retry delay to shrink under short ack wait, got %s", got)
	}
	if got := liveCoverageRetryDelay(0); got != 2*time.Second {
		t.Fatalf("expected default retry delay for missing ack wait, got %s", got)
	}
}

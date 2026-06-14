package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRangeGapCount(t *testing.T) {
	tests := []struct {
		name        string
		start       int64
		end         int64
		present     int64
		wantSpanGap int64
		wantRawGap  int64
	}{
		{name: "contiguous", start: 10, end: 20, present: 11, wantSpanGap: 0, wantRawGap: 9},
		{name: "with holes", start: 10, end: 20, present: 9, wantSpanGap: 2, wantRawGap: 11},
		{name: "empty", start: 10, end: 20, present: 0, wantSpanGap: 11, wantRawGap: 20},
		{name: "dual lane backlog split", start: 100, end: 120, present: 18, wantSpanGap: 3, wantRawGap: 102},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := rangeGapCount(tt.start, tt.end, tt.present); got != tt.wantSpanGap {
				t.Fatalf("rangeGapCount() = %d, want %d", got, tt.wantSpanGap)
			}
			if got := prefixGapCount(tt.end, tt.present); got != tt.wantRawGap {
				t.Fatalf("prefixGapCount() = %d, want %d", got, tt.wantRawGap)
			}
		})
	}
}

func TestLatestLedgerFromRPC(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"sequence": 62917476,
			},
		})
	}))
	defer srv.Close()

	latest, err := LatestLedgerFromRPC(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("LatestLedgerFromRPC returned error: %v", err)
	}
	if latest != 62917476 {
		t.Fatalf("LatestLedgerFromRPC() = %d, want %d", latest, 62917476)
	}
}

func TestComputeLedgerCoverageUsesRPCMainnetTip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"sequence": 1000,
			},
		})
	}))
	defer srv.Close()

	coverage, err := ComputeLedgerCoverage(context.Background(), nil, srv.URL, 900, 975)
	if err != nil {
		t.Fatalf("ComputeLedgerCoverage returned error: %v", err)
	}
	if coverage.MainnetLatestLedger != 1000 {
		t.Fatalf("expected mainnet latest 1000, got %d", coverage.MainnetLatestLedger)
	}
	if coverage.MainnetLagLedgers != 25 {
		t.Fatalf("expected mainnet lag 25, got %d", coverage.MainnetLagLedgers)
	}
}

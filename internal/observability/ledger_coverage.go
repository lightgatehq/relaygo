package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// LedgerCoverage summarizes how complete bronze is relative to the chain:
// the network tip and our lag behind it, plus the gap counts inside the
// ingest span and inside raw_ledgers.
type LedgerCoverage struct {
	MainnetLatestLedger int64
	MainnetLagLedgers   int64
	SpanStartLedger     int64
	CurrentLedger       int64
	SpanGapLedgers      int64
	RawGapLedgers       int64
}

// ComputeLedgerCoverage measures coverage against bronze and — when rpcURL
// is set — the network tip. Partial results are still returned alongside
// the first error, so a dead RPC does not blank the local gap gauges.
func ComputeLedgerCoverage(ctx context.Context, pool *pgxpool.Pool, rpcURL string, spanStartLedger, currentLedger int64) (LedgerCoverage, error) {
	coverage := LedgerCoverage{
		SpanStartLedger: max64(spanStartLedger, 1),
		CurrentLedger:   currentLedger,
	}
	var firstErr error
	if currentLedger <= 0 {
		return coverage, nil
	}

	if strings.TrimSpace(rpcURL) != "" {
		if latest, err := LatestLedgerFromRPC(ctx, rpcURL); err == nil {
			coverage.MainnetLatestLedger = latest
			if latest > currentLedger {
				coverage.MainnetLagLedgers = latest - currentLedger
			}
		} else if firstErr == nil {
			firstErr = err
		}
	}

	if pool == nil {
		return coverage, firstErr
	}

	presentInSpan, err := ledgerCountBetween(ctx, pool, coverage.SpanStartLedger, currentLedger)
	if err != nil && firstErr == nil {
		firstErr = err
	}
	coverage.SpanGapLedgers = rangeGapCount(coverage.SpanStartLedger, currentLedger, presentInSpan)

	presentPrefix, err := ledgerCountAtOrBelow(ctx, pool, currentLedger)
	if err != nil && firstErr == nil {
		firstErr = err
	}
	coverage.RawGapLedgers = prefixGapCount(currentLedger, presentPrefix)

	return coverage, firstErr
}

// ApplyLedgerCoverage folds a coverage measurement into the health state.
func ApplyLedgerCoverage(state *HealthState, coverage LedgerCoverage) {
	if state == nil {
		return
	}
	state.Update(func(h *HealthState) {
		h.MainnetLatestLedger = coverage.MainnetLatestLedger
		h.MainnetLagLedgers = coverage.MainnetLagLedgers
		h.SpanStartLedger = coverage.SpanStartLedger
		h.SpanGapLedgers = coverage.SpanGapLedgers
		h.RawGapLedgers = coverage.RawGapLedgers
		h.LastUpdatedAt = time.Now().UTC()
	})
}

// LatestLedgerFromRPC asks a Stellar RPC endpoint for its latest ledger,
// bounded by a five-second timeout.
func LatestLedgerFromRPC(ctx context.Context, rpcURL string) (int64, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	payload := `{"jsonrpc":"2.0","id":1,"method":"getLatestLedger"}`
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, rpcURL, strings.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("content-type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, err
	}
	result, _ := out["result"].(map[string]any)
	for _, key := range []string{"sequence", "latestLedger", "latestLedgerSeq", "ledger"} {
		if raw, ok := result[key]; ok {
			switch v := raw.(type) {
			case float64:
				return int64(v), nil
			case int64:
				return v, nil
			case json.Number:
				n, err := v.Int64()
				if err == nil {
					return n, nil
				}
			}
		}
	}
	return 0, fmt.Errorf("could not parse latest ledger from RPC")
}

func ledgerCountBetween(ctx context.Context, pool *pgxpool.Pool, startLedger, endLedger int64) (int64, error) {
	if pool == nil || startLedger <= 0 || endLedger < startLedger {
		return 0, nil
	}
	var count int64
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM raw_ledgers
		WHERE ledger_seq >= $1 AND ledger_seq <= $2
	`, startLedger, endLedger).Scan(&count)
	return count, err
}

func ledgerCountAtOrBelow(ctx context.Context, pool *pgxpool.Pool, endLedger int64) (int64, error) {
	if pool == nil || endLedger <= 0 {
		return 0, nil
	}
	var count int64
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM raw_ledgers
		WHERE ledger_seq <= $1
	`, endLedger).Scan(&count)
	return count, err
}

func rangeGapCount(startLedger, endLedger, presentCount int64) int64 {
	if startLedger <= 0 || endLedger < startLedger {
		return 0
	}
	expected := endLedger - startLedger + 1
	missing := expected - presentCount
	if missing < 0 {
		return 0
	}
	return missing
}

func prefixGapCount(endLedger, presentCount int64) int64 {
	if endLedger <= 0 {
		return 0
	}
	missing := endLedger - presentCount
	if missing < 0 {
		return 0
	}
	return missing
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

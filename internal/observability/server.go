package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type HealthState struct {
	mu sync.RWMutex `json:"-"`

	Pipeline            string    `json:"pipeline"`
	Source              string    `json:"source"`
	ResolvedSourceType  string    `json:"resolved_source_type"`
	LatestLedger        int64     `json:"latest_ledger"`
	SourcePhase         string    `json:"source_phase"`
	LastCommitted       int64     `json:"last_committed_ledger"`
	MainnetLatestLedger int64     `json:"mainnet_latest_ledger"`
	MainnetLagLedgers   int64     `json:"mainnet_lag_ledgers"`
	SpanStartLedger     int64     `json:"span_start_ledger"`
	SpanGapLedgers      int64     `json:"span_gap_ledgers"`
	RawGapLedgers       int64     `json:"raw_gap_ledgers"`
	LastUpdatedAt       time.Time `json:"last_updated_at"`
}

type HealthSnapshot struct {
	Pipeline            string    `json:"pipeline"`
	Source              string    `json:"source"`
	ResolvedSourceType  string    `json:"resolved_source_type"`
	LatestLedger        int64     `json:"latest_ledger"`
	SourcePhase         string    `json:"source_phase"`
	LastCommitted       int64     `json:"last_committed_ledger"`
	MainnetLatestLedger int64     `json:"mainnet_latest_ledger"`
	MainnetLagLedgers   int64     `json:"mainnet_lag_ledgers"`
	SpanStartLedger     int64     `json:"span_start_ledger"`
	SpanGapLedgers      int64     `json:"span_gap_ledgers"`
	RawGapLedgers       int64     `json:"raw_gap_ledgers"`
	LastUpdatedAt       time.Time `json:"last_updated_at"`
}

func (h *HealthState) Update(fn func(*HealthState)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fn(h)
}

func (h *HealthState) Snapshot() HealthSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return HealthSnapshot{
		Pipeline:            h.Pipeline,
		Source:              h.Source,
		ResolvedSourceType:  h.ResolvedSourceType,
		LatestLedger:        h.LatestLedger,
		SourcePhase:         h.SourcePhase,
		LastCommitted:       h.LastCommitted,
		MainnetLatestLedger: h.MainnetLatestLedger,
		MainnetLagLedgers:   h.MainnetLagLedgers,
		SpanStartLedger:     h.SpanStartLedger,
		SpanGapLedgers:      h.SpanGapLedgers,
		RawGapLedgers:       h.RawGapLedgers,
		LastUpdatedAt:       h.LastUpdatedAt,
	}
}

func StartMetricsServer(port int, reg *prometheus.Registry) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: addr(port), Handler: mux}
	go func() { _ = srv.ListenAndServe() }()
	return srv
}

func StartHealthServer(port int, db *pgxpool.Pool, state *HealthState) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(state.Snapshot())
	})
	srv := &http.Server{Addr: addr(port), Handler: mux}
	go func() { _ = srv.ListenAndServe() }()
	return srv
}

func addr(port int) string { return ":" + fmtInt(port) }

func fmtInt(n int) string {
	if n == 0 {
		return "0"
	}
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

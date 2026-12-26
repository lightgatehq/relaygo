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

// HealthState is the mutex-guarded mutable pipeline status the fold loop
// updates and the health endpoint reads. Update and Snapshot are the only
// two doors; nothing reads the fields directly across goroutines.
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
	// VersionRefusals maps a held protocol to the contract-version refusal
	// that holds it (protocol, contract, role, hash, ledger). Absent when no
	// protocol is held, so a healthy snapshot is unchanged.
	VersionRefusals map[string]string `json:"version_refusals,omitempty"`
	// HeldFrontiers maps a held protocol to its hold frontier: the last
	// ledger it folded. Its data is as of that ledger, however far
	// latest_ledger and last_committed_ledger have moved for the others.
	HeldFrontiers map[string]int64 `json:"held_frontiers,omitempty"`
	// ExcludedContracts maps a protocol to the contracts excluded from its
	// fold (a pool whose own build, or whose reserve asset's build, the
	// version gate refused), each with the refusal. The protocol keeps
	// folding its other contracts; an excluded pool's data is as of the
	// ledger before its exclusion.
	ExcludedContracts map[string]map[string]string `json:"excluded_contracts,omitempty"`
}

// HealthSnapshot is an immutable copy of HealthState, safe to serialize
// after the lock is released.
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
	// VersionRefusals maps a held protocol to the contract-version refusal
	// that holds it (protocol, contract, role, hash, ledger). Absent when no
	// protocol is held, so a healthy snapshot is unchanged.
	VersionRefusals map[string]string `json:"version_refusals,omitempty"`
	// HeldFrontiers maps a held protocol to its hold frontier: the last
	// ledger it folded.
	HeldFrontiers map[string]int64 `json:"held_frontiers,omitempty"`
	// ExcludedContracts maps a protocol to its excluded contracts and the
	// refusal of each.
	ExcludedContracts map[string]map[string]string `json:"excluded_contracts,omitempty"`
	// Status is "degraded" while any protocol is held, and absent otherwise
	// (a healthy snapshot is unchanged).
	Status string `json:"status,omitempty"`
}

// Update runs fn under the write lock; fn must not retain the pointer.
func (h *HealthState) Update(fn func(*HealthState)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fn(h)
}

// Snapshot copies the current state under the read lock.
func (h *HealthState) Snapshot() HealthSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	status := ""
	if len(h.VersionRefusals) > 0 {
		status = "degraded"
	}
	return HealthSnapshot{
		Status:              status,
		HeldFrontiers:       copyFrontiers(h.HeldFrontiers),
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
		VersionRefusals:     copyRefusals(h.VersionRefusals),
		ExcludedContracts:   copyExcluded(h.ExcludedContracts),
	}
}

func copyFrontiers(in map[string]int64) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyRefusals(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// StartMetricsServer serves the Prometheus registry on /metrics in a
// background goroutine and returns the server for shutdown.
func StartMetricsServer(port int, reg *prometheus.Registry) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: addr(port), Handler: mux}
	go func() { _ = srv.ListenAndServe() }()
	return srv
}

// StartHealthServer serves /healthz: 503 when the database ping fails,
// otherwise the JSON health snapshot. A held protocol reads as status
// "degraded" with its refusal and frontier, at 200 so a liveness probe does
// not restart a relay that is correctly holding one protocol; /healthz?held=fail
// answers 503 while any protocol is held, for a check that must page on it.
// Runs in a background goroutine; returns the server for shutdown.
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
		snap := state.Snapshot()
		if snap.Status == "degraded" && r.URL.Query().Get("held") == "fail" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(snap)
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

func copyExcluded(in map[string]map[string]string) map[string]map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for p, m := range in {
		c := make(map[string]string, len(m))
		for k, v := range m {
			c[k] = v
		}
		out[p] = c
	}
	return out
}

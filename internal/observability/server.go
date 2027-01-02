package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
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
	// ConfiguredExcluded are the excluded contracts the configuration names
	// (protocol -> contract -> reason, which names the asset and ledger):
	// the health reads "unhealthy" while there is one.
	ConfiguredExcluded map[string]map[string]string `json:"configured_excluded,omitempty"`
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
	// ConfiguredExcluded are the excluded contracts the configuration names
	// (protocol -> contract -> reason, which names the asset and ledger):
	// the health reads "unhealthy" while there is one.
	ConfiguredExcluded map[string]map[string]string `json:"configured_excluded,omitempty"`
	// Status is "degraded" while any protocol is held or any contract is
	// excluded, "unhealthy" while a configured contract is excluded, and
	// absent otherwise (a healthy snapshot is unchanged).
	Status string `json:"status,omitempty"`
	// Held and Excluded say which of the two makes it degraded.
	Held     bool `json:"held,omitempty"`
	Excluded int  `json:"excluded_count,omitempty"`
}

// HealthCode is the /healthz status code for a snapshot: 200, or 503 when
// the query asks a check to fail on a held protocol (held=fail) or on an
// excluded contract (excluded=fail) and there is one.
func HealthCode(snap HealthSnapshot, query url.Values) int {
	if snap.Held && query.Get("held") == "fail" {
		return http.StatusServiceUnavailable
	}
	if snap.Excluded > 0 && query.Get("excluded") == "fail" {
		return http.StatusServiceUnavailable
	}
	if snap.Status == "unhealthy" && (query.Get("excluded") == "fail" || query.Get("configured") == "fail") {
		return http.StatusServiceUnavailable
	}
	return http.StatusOK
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
	held := len(h.VersionRefusals) > 0
	excluded := 0
	for _, m := range h.ExcludedContracts {
		excluded += len(m)
	}
	status := ""
	if held || excluded > 0 {
		status = "degraded"
	}
	if len(h.ConfiguredExcluded) > 0 {
		status = "unhealthy"
	}
	return HealthSnapshot{
		Status:              status,
		Held:                held,
		Excluded:            excluded,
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
		ConfiguredExcluded:  copyExcluded(h.ConfiguredExcluded),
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
// An excluded contract (a pool the relay stopped folding) also reads as
// "degraded", with excluded_contracts and excluded_count; /healthz?excluded=fail
// answers 503 while any contract is excluded.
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
		if code := HealthCode(snap, r.URL.Query()); code != http.StatusOK {
			w.WriteHeader(code)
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

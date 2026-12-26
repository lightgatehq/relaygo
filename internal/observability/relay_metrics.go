package observability

import "github.com/prometheus/client_golang/prometheus"

// RelayMetrics is the fold pipeline's Prometheus instrument set: cursor and
// lag gauges, per-stage duration gauges and histograms (predecode, fold,
// gold write), and the failure/quarantine counters.
type RelayMetrics struct {
	LatestLedger        prometheus.Gauge
	CursorLedger        prometheus.Gauge
	ReplayLag           prometheus.Gauge
	MainnetLatestLedger prometheus.Gauge
	MainnetLagLedgers   prometheus.Gauge
	SpanGapLedgers      prometheus.Gauge
	RawGapLedgers       prometheus.Gauge
	PredecodeDuration   prometheus.Gauge
	FoldDuration        prometheus.Gauge
	GoldWriteDuration   prometheus.Gauge
	PredecodeHistogram  prometheus.Histogram
	FoldHistogram       prometheus.Histogram
	GoldWriteHistogram  prometheus.Histogram
	ProcessedLedgers    prometheus.Counter
	BatchesProcessed    prometheus.Counter
	AdapterFailures     *prometheus.CounterVec
	// VersionRefused is 1 for an adapter whose contract-version gate refused
	// a build: that protocol is held (folds and writes nothing) until the
	// build is approved and the relay restarts.
	VersionRefused *prometheus.GaugeVec
	// ContractExcluded is 1 for a contract excluded from its adapter's fold
	// (see HealthState.ExcludedContracts).
	ContractExcluded  *prometheus.GaugeVec
	QuarantineEvents  *prometheus.CounterVec
	QueueConsumeError prometheus.Counter
	// CDP replay source counters (replay.source=cdp only; see NewRelayMetrics).
	CDPEndLedger      prometheus.Gauge
	CDPLedgersFetched prometheus.Counter
	CDPPrepareRanges  prometheus.Counter
	CDPFetchHistogram prometheus.Histogram
	CDPStalledFetches prometheus.Counter
	// PositionLegsUnmappedReserve counts the non-zero position legs the fold
	// skipped because their reserve index was unmapped or ambiguous
	// (lidapters DecodeDiagnostic). Labels are bounded — adapter_id and the
	// reason code only; pool/address/index ride the structured WARN, never
	// this metric.
	PositionLegsUnmappedReserve *prometheus.CounterVec
}

// NewRelayMetrics constructs and registers every relay metric on reg.
func NewRelayMetrics(reg prometheus.Registerer) *RelayMetrics {
	m := &RelayMetrics{
		LatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_latest_processed_ledger",
			Help: "Latest ledger processed by relay",
		}),
		CursorLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_cursor_ledger",
			Help: "Current persisted relay cursor ledger",
		}),
		ReplayLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_replay_lag_ledgers",
			Help: "Replay lag in ledgers when running bounded replay",
		}),
		MainnetLatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_mainnet_latest_ledger",
			Help: "Latest mainnet ledger observed by relay",
		}),
		MainnetLagLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_mainnet_lag_ledgers",
			Help: "How many ledgers relay is behind mainnet",
		}),
		SpanGapLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_span_gap_ledgers",
			Help: "Missing ledgers in the relay span from start to latest processed",
		}),
		RawGapLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_raw_gap_ledgers",
			Help: "Missing ledgers in raw_ledgers up to the latest processed relay ledger",
		}),
		PredecodeDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_predecode_duration_seconds",
			Help: "Duration of the latest protocol-agnostic parallel predecode batch",
		}),
		FoldDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_fold_duration_seconds",
			Help: "Duration of the latest ordered state-fold batch",
		}),
		GoldWriteDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_gold_write_duration_seconds",
			Help: "Duration of the latest atomic gold write batch",
		}),
		PredecodeHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lightgate_relay_predecode_duration_seconds_bucketed",
			Help:    "Histogram of parallel predecode batch durations",
			Buckets: prometheus.DefBuckets,
		}),
		FoldHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lightgate_relay_fold_duration_seconds_bucketed",
			Help:    "Histogram of ordered fold batch durations",
			Buckets: prometheus.DefBuckets,
		}),
		GoldWriteHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lightgate_relay_gold_write_duration_seconds_bucketed",
			Help:    "Histogram of atomic gold write batch durations",
			Buckets: prometheus.DefBuckets,
		}),
		ProcessedLedgers: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_processed_ledgers_total",
			Help: "Total processed ledgers by relay",
		}),
		BatchesProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_processed_batches_total",
			Help: "Total processed relay batches",
		}),
		AdapterFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lightgate_relay_adapter_failures_total",
			Help: "Total adapter transform failures in relay",
		}, []string{"adapter_id"}),
		VersionRefused: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lightgate_relay_contract_version_refused",
			Help: "1 when an adapter is held because a contract build is not on the allow-list",
		}, []string{"adapter_id"}),
		ContractExcluded: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lightgate_relay_contract_excluded",
			Help: "1 for a contract excluded from its adapter's fold because the version gate refused its build or its reserve asset's",
		}, []string{"adapter_id", "contract"}),
		QuarantineEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lightgate_relay_quarantine_events_total",
			Help: "Total quarantined events written by relay",
		}, []string{"adapter_id"}),
		QueueConsumeError: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_queue_consume_errors_total",
			Help: "Total queue consume errors in relay live mode",
		}),
		// CDP replay source counters (replay.source=cdp). Bronze-source runs
		// leave these at zero; CDP runs never touch the bronze coverage gauges
		// above, so a CDP run is identifiable by exactly this group moving.
		CDPEndLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_relay_cdp_end_ledger",
			Help: "Pinned end ledger of the bounded CDP replay range",
		}),
		CDPLedgersFetched: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_cdp_ledgers_fetched_total",
			Help: "Ledgers the CDP buffered backend returned (sequence-verified)",
		}),
		CDPPrepareRanges: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_cdp_prepare_ranges_total",
			Help: "PrepareRange calls issued to the CDP backend",
		}),
		CDPFetchHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "lightgate_relay_cdp_fetch_duration_seconds",
			Help:    "Per-ledger CDP GetLedger wall time (backend fetch + decompress wait)",
			Buckets: prometheus.DefBuckets,
		}),
		CDPStalledFetches: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_relay_cdp_stalled_fetches_total",
			Help: "CDP GetLedger calls slower than the stall threshold (fold starved on the source)",
		}),
		PositionLegsUnmappedReserve: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lightgate_relay_position_legs_unmapped_reserve_total",
			Help: "Total position legs skipped by the fold because their reserve index was unmapped or ambiguous",
		}, []string{"adapter_id", "reason"}),
	}
	reg.MustRegister(
		m.LatestLedger,
		m.CursorLedger,
		m.ReplayLag,
		m.MainnetLatestLedger,
		m.MainnetLagLedgers,
		m.SpanGapLedgers,
		m.RawGapLedgers,
		m.PredecodeDuration,
		m.FoldDuration,
		m.GoldWriteDuration,
		m.PredecodeHistogram,
		m.FoldHistogram,
		m.GoldWriteHistogram,
		m.ProcessedLedgers,
		m.BatchesProcessed,
		m.AdapterFailures,
		m.VersionRefused,
		m.ContractExcluded,
		m.QuarantineEvents,
		m.QueueConsumeError,
		m.CDPEndLedger,
		m.CDPLedgersFetched,
		m.CDPPrepareRanges,
		m.CDPFetchHistogram,
		m.CDPStalledFetches,
		m.PositionLegsUnmappedReserve,
	)
	return m
}

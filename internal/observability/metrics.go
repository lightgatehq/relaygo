package observability

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	LatestLedger          prometheus.Gauge
	IngestLag             prometheus.Gauge
	MainnetLatestLedger   prometheus.Gauge
	MainnetLagLedgers     prometheus.Gauge
	SpanGapLedgers        prometheus.Gauge
	RawGapLedgers         prometheus.Gauge
	SourceNextDuration    prometheus.Gauge
	PersistDuration       prometheus.Gauge
	CheckpointSave        prometheus.Counter
	Failures              *prometheus.CounterVec
	OutboxPending         prometheus.Gauge
	OutboxPublishedTotal  prometheus.Counter
	OutboxPublishFailures prometheus.Counter
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		LatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_latest_ingested_ledger",
			Help: "Latest ingested ledger sequence",
		}),
		IngestLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_lag_ledgers",
			Help: "Difference between source tip and checkpoint",
		}),
		MainnetLatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_mainnet_latest_ledger",
			Help: "Latest mainnet ledger observed by ingest",
		}),
		MainnetLagLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_mainnet_lag_ledgers",
			Help: "How many ledgers ingest is behind mainnet",
		}),
		SpanGapLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_span_gap_ledgers",
			Help: "Missing ledgers in the ingest span from start to latest committed",
		}),
		RawGapLedgers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_raw_gap_ledgers",
			Help: "Missing ledgers in raw_ledgers up to the latest committed ingest ledger",
		}),
		SourceNextDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_source_next_duration_seconds",
			Help: "Duration of the last source Next call",
		}),
		PersistDuration: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_ingest_persist_duration_seconds",
			Help: "Duration of the last raw ledger persist and checkpoint write",
		}),
		CheckpointSave: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_checkpoint_save_total",
			Help: "Total checkpoint writes",
		}),
		Failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lightgate_ingest_failures_total",
			Help: "Total ingest failures",
		}, []string{"source"}),
		OutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_outbox_pending_messages",
			Help: "Current count of unpublished outbox messages",
		}),
		OutboxPublishedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_outbox_published_total",
			Help: "Total outbox messages published to the queue",
		}),
		OutboxPublishFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_outbox_publish_failures_total",
			Help: "Total outbox publish failures",
		}),
	}
	reg.MustRegister(
		m.LatestLedger,
		m.IngestLag,
		m.MainnetLatestLedger,
		m.MainnetLagLedgers,
		m.SpanGapLedgers,
		m.RawGapLedgers,
		m.SourceNextDuration,
		m.PersistDuration,
		m.CheckpointSave,
		m.Failures,
		m.OutboxPending,
		m.OutboxPublishedTotal,
		m.OutboxPublishFailures,
	)
	return m
}

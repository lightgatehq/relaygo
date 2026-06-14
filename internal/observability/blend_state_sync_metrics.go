package observability

import "github.com/prometheus/client_golang/prometheus"

type BlendStateSyncMetrics struct {
	LatestLedger        prometheus.Gauge
	SnapshotsWritten    prometheus.Counter
	ContractDataLive    prometheus.Gauge
	Failures            prometheus.Counter
	RawLedgersPending   prometheus.Gauge
	ProcessedLedgers    prometheus.Counter
	ContractDataChanges prometheus.Counter
}

func NewBlendStateSyncMetrics(reg prometheus.Registerer) *BlendStateSyncMetrics {
	m := &BlendStateSyncMetrics{
		LatestLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_blend_state_sync_latest_ledger",
			Help: "Latest raw ledger processed by the Blend state-sync service",
		}),
		SnapshotsWritten: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_blend_state_sync_snapshots_written_total",
			Help: "Total Blend relay state snapshots written",
		}),
		ContractDataLive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_blend_state_sync_contract_data_live_entries",
			Help: "Current live Soroban contract-data entries mirrored by Blend state sync",
		}),
		Failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_blend_state_sync_failures_total",
			Help: "Total Blend state-sync processing failures",
		}),
		RawLedgersPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lightgate_blend_state_sync_raw_ledgers_pending",
			Help: "Raw ledger gap between ingest and Blend state-sync checkpoint",
		}),
		ProcessedLedgers: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_blend_state_sync_processed_ledgers_total",
			Help: "Total raw ledgers processed by Blend state sync",
		}),
		ContractDataChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lightgate_blend_state_sync_contract_data_changes_total",
			Help: "Total Soroban contract-data create, update, restore, and remove changes applied",
		}),
	}
	reg.MustRegister(
		m.LatestLedger,
		m.SnapshotsWritten,
		m.ContractDataLive,
		m.Failures,
		m.RawLedgersPending,
		m.ProcessedLedgers,
		m.ContractDataChanges,
	)
	return m
}

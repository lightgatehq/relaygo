// Package config loads and validates the relay's YAML configuration.
//
// Two entry points exist, one per run mode: LoadRelay (relay.go) for the
// fold pipeline — bronze in, gold out — and LoadBlendStateSync
// (blend_state_sync.go) for the standalone Blend typed-state sync mode.
// This file holds the config blocks the two modes share: database, queue
// transport, and observability endpoints.
package config

// StorageConfig groups the database connections a run mode needs. Today that
// is Postgres only; the nesting exists so the YAML reads
// storage.postgres.connection_string.
type StorageConfig struct {
	Postgres PostgresConfig `yaml:"postgres"`
}

// PostgresConfig carries the bronze and gold DSNs plus pool sizing. Bronze and
// gold are distinct databases in production; single-DB test setups leave
// GoldDSN empty.
type PostgresConfig struct {
	// ConnectionString is the bronze DSN: the ledger log the relay reads
	// (raw_ledgers and friends, written by lightgate ingest).
	ConnectionString string `yaml:"connection_string"`
	// GoldDSN is the served read-model database the relay writes — gold snapshot
	// rows plus the cursor, committed atomically per ledger. Empty means single-DB
	// mode: gold falls back to the bronze DSN, preserving the pre-split behavior.
	GoldDSN  string `yaml:"gold_dsn"`
	MaxConns int32  `yaml:"max_conns"`
	MinConns int32  `yaml:"min_conns"`
}

// ObservabilityConfig sets the ports for the Prometheus metrics endpoint and
// the health probe server. Zero values fall back to the loader's defaults.
type ObservabilityConfig struct {
	MetricsPort int `yaml:"metrics_port"`
	HealthPort  int `yaml:"health_port"`
}

// QueueNATSConfig identifies the NATS JetStream the relay consumes raw-ledger
// notifications from: server URL, stream name, and the subject prefix the
// ingest publishes under.
type QueueNATSConfig struct {
	URL           string `yaml:"url"`
	Stream        string `yaml:"stream"`
	SubjectPrefix string `yaml:"subject_prefix"`
}

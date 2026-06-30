package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type RelayConfig struct {
	Mode     string `yaml:"mode"`
	Pipeline string `yaml:"pipeline"`
	// NetworkPassphrase is the Stellar network passphrase the in-process projector
	// needs to decode bronze raw_meta into contract_data changes. Defaults to
	// mainnet; set it for testnet runs and the conformance harness.
	NetworkPassphrase string              `yaml:"network_passphrase"`
	Replay            RelayReplayConfig   `yaml:"replay"`
	Storage           StorageConfig       `yaml:"storage"`
	Queue             RelayQueueConfig    `yaml:"queue"`
	Registry          RelayRegistryConfig `yaml:"registry"`
	Cursor            RelayCursorConfig   `yaml:"cursor"`
	Observability     ObservabilityConfig `yaml:"observability"`
}

type RelayReplayConfig struct {
	StartLedger         int64 `yaml:"start_ledger"`
	EndLedger           int64 `yaml:"end_ledger"`
	BatchSize           int   `yaml:"batch_size"`
	IncludeTransactions bool  `yaml:"include_transactions"`
	IncludeOperations   bool  `yaml:"include_operations"`
}

type RelayQueueConfig struct {
	Enabled          bool            `yaml:"enabled"`
	NATS             QueueNATSConfig `yaml:"nats"`
	DurablePrefix    string          `yaml:"durable_prefix"`
	QueueGroupPrefix string          `yaml:"queue_group_prefix"`
	AckWait          time.Duration   `yaml:"ack_wait"`
	CloseTimeout     time.Duration   `yaml:"close_timeout"`
	Subscribers      int             `yaml:"subscribers"`
}

type RelayRegistryConfig struct {
	Blend RelayBlendConfig `yaml:"blend"`
}

type RelayBlendConfig struct {
	Enabled                  bool          `yaml:"enabled"`
	AdapterID                string        `yaml:"adapter_id"`
	ProtocolID               string        `yaml:"protocol_id"`
	StateSource              string        `yaml:"state_source"`
	StateSyncPipeline        string        `yaml:"state_sync_pipeline"`
	StateCacheTTL            time.Duration `yaml:"state_cache_ttl"`
	DiscoveryRefreshInterval time.Duration `yaml:"discovery_refresh_interval"`
	AllowUnknownV2           bool          `yaml:"allow_unknown_v2"`
	V2WasmHashes             []string      `yaml:"v2_wasm_hashes"`
	ContractIDs              []string      `yaml:"contract_ids"`
	// OracleContracts lists the Blend price-oracle contracts the relay must fold.
	// The in-process projector only decodes contract_data for contracts the adapter
	// owns, and a reserve's USD price now comes from the oracle's stored entries, so
	// each pool's oracle has to be an owned contract for the price to reach decode.
	OracleContracts []string `yaml:"oracle_contracts"`
}

type RelayCursorConfig struct {
	Name string `yaml:"name"`
	Kind string `yaml:"kind"`
}

func LoadRelay(path string) (*RelayConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read relay config: %w", err)
	}

	var cfg RelayConfig
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(b))), &cfg); err != nil {
		return nil, fmt.Errorf("parse relay config: %w", err)
	}

	applyRelayDefaults(&cfg)
	if strings.TrimSpace(cfg.Storage.Postgres.ConnectionString) == "" {
		return nil, fmt.Errorf("storage.postgres.connection_string is required")
	}
	if cfg.Mode != "replay" && cfg.Mode != "live" {
		return nil, fmt.Errorf("mode must be replay or live")
	}
	return &cfg, nil
}

// GoldPostgres returns the pool config for the gold database — the served
// read-model the relay writes. When gold_dsn is set it points at that database;
// when empty it falls back to the bronze connection_string (single-DB mode), so an
// unsplit config keeps writing bronze and gold into one database exactly as before.
// Pool sizing is shared with bronze.
func (cfg *RelayConfig) GoldPostgres() PostgresConfig {
	gold := cfg.Storage.Postgres
	if dsn := strings.TrimSpace(gold.GoldDSN); dsn != "" {
		gold.ConnectionString = dsn
	}
	return gold
}

func applyRelayDefaults(cfg *RelayConfig) {
	if cfg.Mode == "" {
		cfg.Mode = "replay"
	}
	if cfg.Pipeline == "" {
		cfg.Pipeline = "lightgate-relay"
	}
	if strings.TrimSpace(cfg.NetworkPassphrase) == "" {
		// Default to Stellar mainnet; the relay backfills mainnet bronze. Testnet
		// runs / the I4 harness override via network_passphrase.
		cfg.NetworkPassphrase = "Public Global Stellar Network ; September 2015"
	}
	if cfg.Replay.BatchSize <= 0 {
		cfg.Replay.BatchSize = 250
	}
	if strings.TrimSpace(cfg.Queue.NATS.URL) == "" {
		cfg.Queue.NATS.URL = "nats://127.0.0.1:4222"
	}
	if strings.TrimSpace(cfg.Queue.NATS.Stream) == "" {
		cfg.Queue.NATS.Stream = "LIGHTGATE_RAW"
	}
	if cfg.Queue.DurablePrefix == "" {
		cfg.Queue.DurablePrefix = cfg.Pipeline
	}
	if cfg.Queue.QueueGroupPrefix == "" {
		cfg.Queue.QueueGroupPrefix = cfg.Pipeline
	}
	if cfg.Queue.AckWait == 0 {
		cfg.Queue.AckWait = 30 * time.Second
	}
	if cfg.Queue.CloseTimeout == 0 {
		cfg.Queue.CloseTimeout = 30 * time.Second
	}
	if cfg.Queue.Subscribers <= 0 {
		cfg.Queue.Subscribers = 1
	}
	if cfg.Cursor.Name == "" {
		cfg.Cursor.Name = "relay_blend"
	}
	if cfg.Cursor.Kind == "" {
		if cfg.Mode == "live" {
			cfg.Cursor.Kind = "event_tail"
		} else {
			cfg.Cursor.Kind = "event_backfill"
		}
	}
	if !cfg.Registry.Blend.Enabled {
		cfg.Registry.Blend.Enabled = true
	}
	if cfg.Registry.Blend.AdapterID == "" {
		cfg.Registry.Blend.AdapterID = "blend"
	}
	if cfg.Registry.Blend.ProtocolID == "" {
		cfg.Registry.Blend.ProtocolID = "blend"
	}
	if cfg.Registry.Blend.StateSource == "" {
		cfg.Registry.Blend.StateSource = "db"
	}
	if cfg.Registry.Blend.StateSource == "db" && cfg.Registry.Blend.StateSyncPipeline == "" {
		cfg.Registry.Blend.StateSyncPipeline = "lightgate-blend-state-sync"
	}
	if cfg.Registry.Blend.StateCacheTTL == 0 {
		cfg.Registry.Blend.StateCacheTTL = 60 * time.Second
	}
	if cfg.Registry.Blend.DiscoveryRefreshInterval == 0 {
		cfg.Registry.Blend.DiscoveryRefreshInterval = 30 * time.Second
	}
	if cfg.Observability.MetricsPort == 0 {
		cfg.Observability.MetricsPort = 9092
	}
	if cfg.Observability.HealthPort == 0 {
		cfg.Observability.HealthPort = 8082
	}
	if cfg.Storage.Postgres.MaxConns == 0 {
		cfg.Storage.Postgres.MaxConns = 20
	}
	if cfg.Storage.Postgres.MinConns == 0 {
		cfg.Storage.Postgres.MinConns = 2
	}
}

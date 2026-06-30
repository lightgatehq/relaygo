package config

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Pipeline      string              `yaml:"pipeline"`
	Source        SourceConfig        `yaml:"source"`
	Storage       StorageConfig       `yaml:"storage"`
	Checkpoint    CheckpointConfig    `yaml:"checkpoint"`
	Queue         QueueConfig         `yaml:"queue"`
	Observability ObservabilityConfig `yaml:"observability"`
}

type SourceConfig struct {
	Type   string            `yaml:"type" toml:"type"`
	Config map[string]string `yaml:"config" toml:"config"`
}

type StorageConfig struct {
	Postgres PostgresConfig `yaml:"postgres"`
}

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

type CheckpointConfig struct {
	StartLedger int64         `yaml:"start_ledger"`
	SaveEvery   time.Duration `yaml:"save_every"`
}

type ObservabilityConfig struct {
	MetricsPort int `yaml:"metrics_port"`
	HealthPort  int `yaml:"health_port"`
}

type QueueConfig struct {
	Enabled bool            `yaml:"enabled"`
	NATS    QueueNATSConfig `yaml:"nats"`
	Outbox  QueueOutbox     `yaml:"outbox"`
}

type QueueNATSConfig struct {
	URL           string `yaml:"url"`
	Stream        string `yaml:"stream"`
	SubjectPrefix string `yaml:"subject_prefix"`
}

type QueueOutbox struct {
	PollInterval time.Duration `yaml:"poll_interval"`
	ClaimTTL     time.Duration `yaml:"claim_ttl"`
	BatchSize    int           `yaml:"batch_size"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var c Config
	expanded := []byte(os.ExpandEnv(string(b)))
	switch strings.ToLower(filepath.Ext(path)) {
	case ".toml":
		if err := loadTOML(expanded, &c); err != nil {
			return nil, err
		}
	default:
		if err := yaml.Unmarshal(expanded, &c); err != nil {
			return nil, fmt.Errorf("parse config: %w", err)
		}
	}

	applyDefaults(&c)
	if c.Storage.Postgres.ConnectionString == "" {
		return nil, fmt.Errorf("storage.postgres.connection_string is required")
	}
	if c.Source.Type == "" {
		return nil, fmt.Errorf("source.type is required")
	}
	return &c, nil
}

type mainnetTOML struct {
	Network struct {
		Name               string   `toml:"name"`
		Passphrase         string   `toml:"passphrase"`
		RPCURL             string   `toml:"rpc_url"`
		HistoryArchiveURLs []string `toml:"history_archive_urls"`
	} `toml:"network"`
	Database struct {
		URL string `toml:"url"`
	} `toml:"database"`
	// The captive_core acquisition surface (stellar_core_binary/config,
	// source_name, storage_path) is gone — the relay never acquires from a source;
	// it reads bronze in both modes (the bootstrap that consumed it is deleted).
	Start struct {
		Mode        string `toml:"mode"`
		StartLedger int64  `toml:"start_ledger"`
		EndLedger   int64  `toml:"end_ledger"`
	} `toml:"start"`
	Observability struct {
		MetricsAddr string `toml:"metrics_addr"`
		HealthAddr  string `toml:"health_addr"`
		LogLevel    string `toml:"log_level"`
	} `toml:"observability"`
}

func loadTOML(data []byte, c *Config) error {
	var tc mainnetTOML
	if err := toml.Unmarshal(data, &tc); err != nil {
		return fmt.Errorf("parse toml config: %w", err)
	}

	c.Pipeline = "lightgate-ingest-" + valueOrDefault(tc.Network.Name, "mainnet")
	// No captive_core source wiring — the relay does not acquire ledgers.
	c.Source.Config = map[string]string{
		"network":              tc.Network.Name,
		"network_passphrase":   tc.Network.Passphrase,
		"rpc_url":              tc.Network.RPCURL,
		"history_archive_urls": strings.Join(tc.Network.HistoryArchiveURLs, ","),
		"start_ledger":         strconv.FormatInt(tc.Start.StartLedger, 10),
		"end_ledger":           strconv.FormatInt(tc.Start.EndLedger, 10),
		"start_mode":           tc.Start.Mode,
	}
	c.Storage.Postgres.ConnectionString = tc.Database.URL
	c.Checkpoint.StartLedger = tc.Start.StartLedger
	c.Checkpoint.SaveEvery = 1
	c.Observability.MetricsPort = parseAddrPort(tc.Observability.MetricsAddr)
	c.Observability.HealthPort = parseAddrPort(tc.Observability.HealthAddr)
	return nil
}

func parseAddrPort(addr string) int {
	if strings.TrimSpace(addr) == "" {
		return 0
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		port = strings.TrimPrefix(addr, ":")
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return 0
	}
	return n
}

func valueOrDefault(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

func applyDefaults(c *Config) {
	if c.Pipeline == "" {
		c.Pipeline = "lightgate-ingest-live"
	}
	if c.Source.Config == nil {
		c.Source.Config = map[string]string{}
	}
	if c.Checkpoint.SaveEvery == 0 {
		c.Checkpoint.SaveEvery = 1
	}
	if c.Observability.MetricsPort == 0 {
		c.Observability.MetricsPort = 9090
	}
	if c.Observability.HealthPort == 0 {
		c.Observability.HealthPort = 8081
	}
	if c.Storage.Postgres.MaxConns == 0 {
		c.Storage.Postgres.MaxConns = 20
	}
	if c.Storage.Postgres.MinConns == 0 {
		c.Storage.Postgres.MinConns = 2
	}
	if c.Queue.Outbox.PollInterval == 0 {
		c.Queue.Outbox.PollInterval = 2 * time.Second
	}
	if c.Queue.Outbox.ClaimTTL == 0 {
		c.Queue.Outbox.ClaimTTL = 30 * time.Second
	}
	if c.Queue.Outbox.BatchSize == 0 {
		c.Queue.Outbox.BatchSize = 250
	}
	if strings.TrimSpace(c.Queue.NATS.URL) == "" {
		c.Queue.NATS.URL = "nats://127.0.0.1:4222"
	}
	if strings.TrimSpace(c.Queue.NATS.Stream) == "" {
		c.Queue.NATS.Stream = "LIGHTGATE_RAW"
	}
}

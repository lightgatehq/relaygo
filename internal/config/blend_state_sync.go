package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// BlendStateSyncConfig configures the standalone Blend state-sync / pool
// discovery mode (the discover-pools subcommand): network endpoint, ledger
// range, runtime pacing, and the contract sets to discover against.
type BlendStateSyncConfig struct {
	Pipeline      string                        `yaml:"pipeline"`
	Network       BlendStateSyncNetworkConfig   `yaml:"network"`
	Range         BlendStateSyncRangeConfig     `yaml:"range"`
	Sync          BlendStateSyncRuntimeConfig   `yaml:"sync"`
	Discovery     BlendStateSyncDiscoveryConfig `yaml:"discovery"`
	Storage       StorageConfig                 `yaml:"storage"`
	Observability ObservabilityConfig           `yaml:"observability"`
}

// BlendStateSyncNetworkConfig identifies the Stellar network: passphrase
// for XDR decode and the RPC endpoint for tip queries.
type BlendStateSyncNetworkConfig struct {
	Passphrase string `yaml:"passphrase"`
	RPCURL     string `yaml:"rpc_url"`
}

// BlendStateSyncRangeConfig bounds the sync window; EndLedger 0 means
// follow the tip.
type BlendStateSyncRangeConfig struct {
	StartLedger int64 `yaml:"start_ledger"`
	EndLedger   int64 `yaml:"end_ledger"`
}

// BlendStateSyncRuntimeConfig tunes the sync loop: batch size, poll
// cadence, and the snapshot-writing switches.
type BlendStateSyncRuntimeConfig struct {
	BatchSize               int           `yaml:"batch_size"`
	PollInterval            time.Duration `yaml:"poll_interval"`
	SnapshotIntervalLedgers int64         `yaml:"snapshot_interval_ledgers"`
	SkipActivitySnapshots   bool          `yaml:"skip_activity_snapshots"`
	SnapshotEndLedger       bool          `yaml:"snapshot_end_ledger"`
	WriteDenseSnapshots     bool          `yaml:"write_dense_snapshots"`
	MutateMirrorInPlace     bool          `yaml:"mutate_mirror_in_place"`
	ForwardOnly             bool          `yaml:"forward_only"`
}

// BlendStateSyncDiscoveryConfig lists the contract sets discovery scans
// for: factories to watch for deploys, plus the known backstop, emitter,
// and pool contracts. V2WasmHashes is RETIRED: pool builds are approved only
// in the relay's checked-in contract-version allow-list, and setting it is a
// load error.
type BlendStateSyncDiscoveryConfig struct {
	FactoryContracts  []string `yaml:"factory_contracts"`
	BackstopContracts []string `yaml:"backstop_contracts"`
	EmitterContracts  []string `yaml:"emitter_contracts"`
	PoolContracts     []string `yaml:"pool_contracts"`
	ContractIDs       []string `yaml:"contract_ids"`
	V2WasmHashes      []string `yaml:"v2_wasm_hashes"`
}

// LoadBlendStateSync reads, env-expands, and validates the state-sync YAML
// config, then applies defaults.
func LoadBlendStateSync(path string) (*BlendStateSyncConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read blend state-sync config: %w", err)
	}

	var cfg BlendStateSyncConfig
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(b))), &cfg); err != nil {
		return nil, fmt.Errorf("parse blend state-sync config: %w", err)
	}

	applyBlendStateSyncDefaults(&cfg)
	if strings.TrimSpace(cfg.Storage.Postgres.ConnectionString) == "" {
		return nil, fmt.Errorf("storage.postgres.connection_string is required")
	}
	if strings.TrimSpace(cfg.Network.Passphrase) == "" {
		return nil, fmt.Errorf("network.passphrase is required")
	}
	if cfg.Range.StartLedger <= 0 && !cfg.Sync.ForwardOnly {
		return nil, fmt.Errorf("range.start_ledger is required for historical Blend state bootstrap")
	}
	if cfg.Range.EndLedger > 0 && cfg.Range.StartLedger > 0 && cfg.Range.EndLedger < cfg.Range.StartLedger {
		return nil, fmt.Errorf("range.end_ledger must be >= range.start_ledger")
	}
	if len(cfg.Discovery.V2WasmHashes) > 0 {
		return nil, fmt.Errorf("discovery.v2_wasm_hashes is retired: contract versions come only from the checked-in allow-list (internal/contractversions/allowlist.yaml); remove the key")
	}
	return &cfg, nil
}

func applyBlendStateSyncDefaults(cfg *BlendStateSyncConfig) {
	if cfg.Pipeline == "" {
		cfg.Pipeline = "lightgate-blend-state-sync"
	}
	if cfg.Sync.BatchSize <= 0 {
		cfg.Sync.BatchSize = 250
	}
	if cfg.Sync.PollInterval == 0 {
		cfg.Sync.PollInterval = 2 * time.Second
	}
	if cfg.Sync.SnapshotIntervalLedgers == 0 {
		cfg.Sync.SnapshotIntervalLedgers = 100
	}
	if cfg.Observability.MetricsPort == 0 {
		cfg.Observability.MetricsPort = 9093
	}
	if cfg.Observability.HealthPort == 0 {
		cfg.Observability.HealthPort = 8083
	}
	if cfg.Storage.Postgres.MaxConns == 0 {
		cfg.Storage.Postgres.MaxConns = 20
	}
	if cfg.Storage.Postgres.MinConns == 0 {
		cfg.Storage.Postgres.MinConns = 2
	}
}

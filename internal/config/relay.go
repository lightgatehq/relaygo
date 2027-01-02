package config

import (
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// RelayConfig is the fold pipeline's whole configuration surface: run mode,
// replay window, storage DSNs, queue transport, the protocol registry, and
// the fold cursor. LoadRelay is the only constructor.
type RelayConfig struct {
	// ConfigGeneration names the release this config is written for. An
	// image runs only a config of its own generation (ImageConfigGeneration):
	// an image and a config from different releases refuse to start rather
	// than fold with a registry the image does not read the same way.
	ConfigGeneration int    `yaml:"config_generation"`
	Mode             string `yaml:"mode"`
	Pipeline         string `yaml:"pipeline"`
	// NetworkPassphrase is the Stellar network passphrase the in-process projector
	// needs to decode bronze raw_meta into contract_data changes. Defaults to
	// mainnet; set it for testnet runs and the conformance harness.
	NetworkPassphrase string              `yaml:"network_passphrase"`
	Replay            RelayReplayConfig   `yaml:"replay"`
	Storage           StorageConfig       `yaml:"storage"`
	Queue             RelayQueueConfig    `yaml:"queue"`
	Registry          RelayRegistryConfig `yaml:"registry"`
	Cursor            RelayCursorConfig   `yaml:"cursor"`
	Snapshot          RelaySnapshotConfig `yaml:"snapshot"`
	Observability     ObservabilityConfig `yaml:"observability"`
	// EmissionMode selects how the fold turns a folded ledger into position/
	// summary gold writes: "dirty" (default) projects only the (address, pool)
	// pairs lidapters' per-ledger dirty set reports touched -- O(dirty) instead
	// of O(all users) -- and additionally tombstones a genuine on-chain removal
	// into blend_positions_current/blend_position_snapshots. "full" keeps the
	// pre-fix behavior (Transform's whole-state computeState pass) and exists
	// only as the parity gate's reference leg; it is not intended for
	// production use at mainnet user counts.
	//
	// Deliberately a TOP-LEVEL field, not under Registry: RelayStateConfigFingerprint
	// (fold_checkpoint.go) hashes NetworkPassphrase + Registry only, so this knob
	// never perturbs the fold-checkpoint fingerprint -- it changes how gold is
	// EMITTED from folded state, not the state fold itself.
	EmissionMode string `yaml:"emission_mode"`
}

// EmissionModeDirty reports whether the dirty-set (O(dirty)) emission path is
// active -- the default. Only the literal "full" opts back into the legacy
// whole-state emission path.
func (cfg *RelayConfig) EmissionModeDirty() bool {
	return cfg == nil || !strings.EqualFold(strings.TrimSpace(cfg.EmissionMode), "full")
}

// RelaySnapshotConfig dumps the in-memory fold accumulator (each adapter's
// LedgerState — the silver layer) to a file when the fold reaches a pinned
// ledger. Dump only: no object-store client and no resume path live in the
// relay; ops syncs the file wherever it needs to go. The file carries a header
// {ledger, adapter revision, sha256 of the state payload} so a snapshot is
// verifiable and version-checkable before anything consumes it.
// Zero DumpAtLedger or an empty Path disables the hook.
type RelaySnapshotConfig struct {
	DumpAtLedger int64  `yaml:"dump_at_ledger"`
	Path         string `yaml:"path"`
}

// Replay sources.
const (
	// ReplaySourceBronze is the default: replay reads the bronze ledger log
	// (raw_ledgers, written by lightgate ingest).
	ReplaySourceBronze = "bronze"
	// ReplaySourceCDP replays a bounded ledger range directly from the public
	// CDP/S3 ledger stream (datastore + buffered storage backend), with no
	// bronze database at all. Replay-only; see examples/relay.cdp.example.yaml.
	ReplaySourceCDP = "cdp"
)

// RelayReplayConfig bounds a replay run: the ledger window, batch sizing,
// which decomposed bronze row sets to load, decode-ahead parallelism, and
// the chunked-checkpoint knobs a long backfill needs to survive restarts.
type RelayReplayConfig struct {
	StartLedger         int64  `yaml:"start_ledger"`
	EndLedger           int64  `yaml:"end_ledger"`
	BatchSize           int    `yaml:"batch_size"`
	EventSource         string `yaml:"event_source"`
	IncludeTransactions bool   `yaml:"include_transactions"`
	IncludeOperations   bool   `yaml:"include_operations"`
	// Source selects where a replay reads ledgers from: "bronze" (default —
	// the raw_ledgers log, behaviorally identical to configs predating this
	// key) or "cdp" (the public Stellar ledger datastore, no bronze database).
	// EventSource stays a separate event-extraction choice; CDP requires
	// raw_meta because there is no bronze event table to query.
	Source string `yaml:"source"`
	// CDP holds the datastore/buffer settings for source: cdp. Ignored under
	// the default bronze source.
	CDP RelayCDPConfig `yaml:"cdp"`
	// DecodeWorkers > 0 turns on decode-ahead replay: a bounded worker pool runs
	// the stateless per-ledger decode (LCM unmarshal + contract-data extraction +
	// factory-event discovery scan) AHEAD of the fold cursor, while the fold
	// thread consumes decoded ledgers strictly in order and applies state
	// sequentially — ordering, cursor, and snapshot semantics are unchanged. The
	// decode is where a replay's CPU time goes (a dense mainnet ledger carries
	// ~272 transactions; the serial loop measured 31.6 l/s with one core busy
	// and the rest idle), so overlapping it is the fold-side analog of the
	// ingest's hot-path fix. 0 (the default) keeps the serial loop unchanged.
	DecodeWorkers int `yaml:"decode_workers"`
	// DecodeLookahead bounds how many ledgers may sit decoded (or decoding)
	// ahead of the fold cursor — the backpressure window and the memory
	// ceiling: ~lookahead x (raw meta + decoded changes), roughly 2-5 MB per
	// dense mainnet ledger, so the default of 256 stays around a gigabyte.
	// <= 0 means 256 when decode-ahead is on; ignored when DecodeWorkers is 0.
	DecodeLookahead int `yaml:"decode_lookahead"`
	// PersistBatchLedgers > 1 commits gold writes and the cursor every N folded
	// ledgers in ONE transaction instead of one transaction per ledger. Each
	// buffered ledger's writes apply in ledger order inside the batch
	// transaction, so gold never holds a partially-applied ledger and a crash
	// resumes at the last committed batch boundary — kill-safety identical to
	// today, just a coarser checkpoint (the gold cursor trails the fold by at
	// most N-1 ledgers between commits). Event-empty ledgers buffer nothing;
	// they only ride the batch's single cursor advance. The silver snapshot pin
	// flushes the open batch first, so the dump still lands on a gold-committed
	// cursor. Applies to replay only; live mode keeps per-ledger commits (its
	// ack/redelivery semantics assume them). <= 1 (the default) is today's
	// behavior.
	PersistBatchLedgers int           `yaml:"persist_batch_ledgers"`
	WaitForBronze       bool          `yaml:"wait_for_bronze"`
	WaitPollInterval    time.Duration `yaml:"wait_poll_interval"`
	// CheckpointIntervalLedgers stores full fold checkpoints every N replay
	// ledgers, plus always at replay end. <= 0 disables periodic checkpoints.
	CheckpointIntervalLedgers int64 `yaml:"checkpoint_interval_ledgers"`
	// GoldWrites false turns the replay into a "checkpoint sprint" — stage
	// isolation for the ordered fold. The fold still applies state, records
	// discoveries, and persists fold checkpoints + the cursor, but produces NO
	// gold entity writes: no Transform, no activities/snapshots/quarantine/
	// config records. What the sprint leaves behind is exactly the checkpoint
	// lattice a phase-2 chunked replay (parallel_chunks below) seeds from.
	// Pointer so an absent key keeps today's behavior: nil or true = full gold
	// writes (see GoldWritesEnabled).
	GoldWrites *bool `yaml:"gold_writes"`
	// ParallelChunks > 1 splits an EXPLICIT replay range (start_ledger and
	// end_ledger both required) into K in-process chunks at stored fold
	// checkpoints: chunk 1 folds from start with a nil prior, chunk i>1 is
	// seeded from the checkpoint at the previous chunk's end ledger — the
	// continuity invariant that makes the chunked fold equal the serial one.
	// Each chunk runs its own child pipeline (own registry, own chunk cursor);
	// the main cursor is reconciled to end_ledger only when every chunk
	// completes. Requires gold_writes enabled — a chunked sprint is pointless
	// and unsupported. Memory is K x the single pipeline's ceiling (decode
	// lookahead x ~2-5 MB per dense ledger, plus one LedgerState per chunk);
	// size K x decode_workers <= cores. 0/1 (the default) is the single
	// pipeline, byte-for-byte today's replay.
	ParallelChunks int `yaml:"parallel_chunks"`
}

// GoldWritesEnabled resolves the gold_writes tri-state: nil (key absent) or
// true means full gold writes — today's behavior; only an explicit false
// selects the checkpoint sprint.
func (r RelayReplayConfig) GoldWritesEnabled() bool {
	return r.GoldWrites == nil || *r.GoldWrites
}

// RelayCDPConfig drives replay.source=cdp: a bounded replay that reads native
// LedgerCloseMeta straight from the public Stellar ledger datastore (S3) via
// the pinned SDK's buffered storage backend — no bronze database, no raw_*
// tables. The datastore root/region default to the public pubnet lake; the
// schema (ledgers per file, files per partition) resolves from the bucket's
// own manifest unless explicitly overridden here.
type RelayCDPConfig struct {
	// DatastoreType is the SDK datastore backend: "S3" (default) or
	// "Filesystem" (offline/test fixtures).
	DatastoreType string `yaml:"datastore_type"`
	// DestinationBucketPath is the S3 datastore root. Defaults to the public
	// pubnet lake (aws-public-blockchain/v1.1/stellar/ledgers/pubnet).
	DestinationBucketPath string `yaml:"destination_bucket_path"`
	// Region is the bucket's AWS region (default us-east-2, the public lake's
	// home). Same-region compute keeps billed egress at $0.
	Region string `yaml:"region"`
	// EndpointURL optionally overrides the S3 endpoint (e.g. a local mirror).
	EndpointURL string `yaml:"endpoint_url"`
	// DestinationPath is the datastore root for DatastoreType "FS".
	DestinationPath string `yaml:"destination_path"`
	// Compression overrides the datastore compression; empty uses the
	// datastore default.
	Compression string `yaml:"compression"`
	// LedgersPerBatch / BatchesPerPartition override the datastore schema.
	// Zero (default) resolves both from the bucket's published manifest — the
	// object layout is never hardcoded.
	LedgersPerBatch     uint32 `yaml:"ledgers_per_batch"`
	BatchesPerPartition uint32 `yaml:"batches_per_partition"`
	// BufferSize / NumWorkers bound the backend's fetch-ahead window and
	// download concurrency (memory ceiling is BufferSize x one ledger batch).
	// Zero keeps the SDK defaults; NumWorkers is clamped to BufferSize when
	// left unset (same convention as the ingest CDP source).
	BufferSize uint32 `yaml:"buffer_size"`
	NumWorkers uint32 `yaml:"num_workers"`
	// RetryLimit / RetryWait tune the backend's per-object retry policy. Zero
	// keeps the SDK defaults.
	RetryLimit uint32        `yaml:"retry_limit"`
	RetryWait  time.Duration `yaml:"retry_wait"`
	// PrepareChunkLedgers bounds each PrepareRange call (default 4096): the
	// range is prepared chunk by chunk so a multi-million-ledger replay never
	// holds one giant prepared window.
	PrepareChunkLedgers uint32 `yaml:"prepare_chunk_ledgers"`
}

// RelayQueueConfig wires the live-tail trigger: the NATS stream carrying
// raw-ledger notifications plus the consumer identity (durable and queue
// group prefixes) and delivery tuning. The queue only ever signals — ledger
// bytes always come from bronze.
type RelayQueueConfig struct {
	Enabled          bool            `yaml:"enabled"`
	NATS             QueueNATSConfig `yaml:"nats"`
	DurablePrefix    string          `yaml:"durable_prefix"`
	QueueGroupPrefix string          `yaml:"queue_group_prefix"`
	AckWait          time.Duration   `yaml:"ack_wait"`
	CloseTimeout     time.Duration   `yaml:"close_timeout"`
	Subscribers      int             `yaml:"subscribers"`
}

// RelayRegistryConfig declares which protocol adapters this relay folds and
// how each is pinned; one block per protocol, each independently enableable.
type RelayRegistryConfig struct {
	Blend    RelayBlendConfig    `yaml:"blend"`
	Aquarius RelayAquariusConfig `yaml:"aquarius"`
	Soroswap RelaySoroswapConfig `yaml:"soroswap"`
	Fxdao    RelayFxdaoConfig    `yaml:"fxdao"`
}

// RelaySoroswapConfig registers the Soroswap adapter. Soroswap is a
// Uniswap-V2 clone: the factory is the pair-discovery authority (its
// `new_pair` events + PairAddressesNIndexed registry writes enumerate every
// pair), each pair IS its own SEP-41 LP token (Balance writes on the pair
// carry LP positions), and there is no reward machinery. The contract set is
// hand-curated deployment data mirroring the frozen soroswap.pubnet.toml pin
// file; a full-history fold discovers the complete pair set from the factory,
// while ContractIDs pins the curated verification pairs up front.
type RelaySoroswapConfig struct {
	Enabled    bool   `yaml:"enabled"`
	AdapterID  string `yaml:"adapter_id"`
	ProtocolID string `yaml:"protocol_id"`
	// Factories are the pair-discovery authorities: their `new_pair` contract
	// events are the per-ledger discovery signal, and their
	// PairAddressesNIndexed(u32) persistent writes are the adapter-side
	// registry the fold also honors.
	Factories []ContractRef `yaml:"factories"`
	// Routers emit convenience-op events only (init/add/remove/swap). They
	// are owned so their events decode as recognized non-activities instead
	// of quarantining — the pair events carry the activity feed.
	Routers []ContractRef `yaml:"routers"`
	// PairWasmHashes is RETIRED: pair builds come from the checked-in
	// contract-version allow-list (internal/contractversions). Setting it is
	// a startup error. The field stays only so an old config fails loudly
	// instead of having the key silently ignored.
	PairWasmHashes []string `yaml:"pair_wasm_hashes"`
	// ContractIDs are curated pairs known ahead of the fold. Pairs deploying
	// mid-window arrive through Discovery.
	ContractIDs              []ContractRef        `yaml:"contract_ids"`
	DiscoveryRefreshInterval time.Duration        `yaml:"discovery_refresh_interval"`
	Discovery                RelayDiscoveryConfig `yaml:"discovery"`
}

// RelayFxdaoConfig registers the FxDAO vault adapter. FXDAO is a
// SNAPSHOT-ONLY surface: the vaults contract emits zero contract events by
// design, so the registration carries has_activity_feed = false and there is
// no activity vocabulary anywhere — vault state folds from contract_data
// deltas only. The protocol's on-chain history is finished; the fold serves
// that closed book.
type RelayFxdaoConfig struct {
	Enabled    bool   `yaml:"enabled"`
	AdapterID  string `yaml:"adapter_id"`
	ProtocolID string `yaml:"protocol_id"`
	// ContractIDs are the owned vaults contracts (the deployment pin).
	ContractIDs              []ContractRef `yaml:"contract_ids"`
	DiscoveryRefreshInterval time.Duration `yaml:"discovery_refresh_interval"`
}

// RelayAquariusConfig registers the Aquarius AMM adapter. The contract set is
// hand-curated deployment data (router, pools, share tokens) mirroring the
// deployments/aquarius.pubnet.toml pin file; pool wasm hashes classify each
// pool's instance layout (constant_product | stable | concentrated) at decode
// time. Unlike Blend there is no oracle machinery: reward accounting reads the
// pools' own instance storage, and the AQUA reward asset is a single pinned
// SAC used when a pool's instance has not yet named its RewardToken.
type RelayAquariusConfig struct {
	Enabled    bool   `yaml:"enabled"`
	AdapterID  string `yaml:"adapter_id"`
	ProtocolID string `yaml:"protocol_id"`
	// Routers are the AMM router contracts. Router events carry the
	// swap/deposit/withdraw/claim activity vocabulary, and the router's
	// add_pool event is the discovery signal (see Discovery below).
	Routers []ContractRef `yaml:"routers"`
	// PoolWasmHashes and AllowUnknownWasm are RETIRED: pool builds and their
	// pool types come from the checked-in contract-version allow-list
	// (internal/contractversions), and there is no allow-unknown bypass.
	// Setting either is a startup error; the fields stay only so an old
	// config fails loudly instead of having the keys silently ignored.
	PoolWasmHashes   map[string]string `yaml:"pool_wasm_hashes"`
	AllowUnknownWasm bool              `yaml:"allow_unknown_wasm"`
	// RewardAsset is the AQUA Stellar Asset Contract — the fallback reward
	// token id for reward snapshots when a pool's folded instance has not yet
	// named its RewardToken inside the folded window.
	RewardAsset string `yaml:"reward_asset"`
	// ContractIDs are the curated pools AND their share tokens. Share tokens
	// must be listed statically: LP position state rides Balance writes on the
	// share token, and a share token discovered mid-fold (from the pool
	// instance's TokenShare) would have its same-ledger Balance writes
	// filtered out before decode.
	ContractIDs []ContractRef `yaml:"contract_ids"`
	// ShareTokens maps each pool's LP share-token contract to its pool
	// (curated pin-file data). The relay needs the mapping independently of
	// the adapter's instance-derived one to attribute a Balance tombstone
	// (removal / write-to-zero of a pre-window holding) to its pool.
	ShareTokens              map[string]string    `yaml:"share_tokens"`
	DiscoveryRefreshInterval time.Duration        `yaml:"discovery_refresh_interval"`
	Discovery                RelayDiscoveryConfig `yaml:"discovery"`
}

// RelayBlendConfig registers the Blend lending adapter: identity, contract
// pins, oracle wiring, discovery, and the state-fold strategy knobs.
type RelayBlendConfig struct {
	Enabled           bool   `yaml:"enabled"`
	AdapterID         string `yaml:"adapter_id"`
	ProtocolID        string `yaml:"protocol_id"`
	StateSource       string `yaml:"state_source"`
	StateSyncPipeline string `yaml:"state_sync_pipeline"`
	// StateFoldStrategy selects the adapter's state-fold strategy: "paranoid"
	// (default when empty — the stateless reference reducer, byte-for-byte the
	// pre-v0.8.0 behavior) or "incremental" (lidapters' persistent-builder
	// fold: byte-identical output at O(changes) per ledger instead of O(total
	// accumulated state)). Selected once at startup; an unknown value fails
	// adapter construction.
	StateFoldStrategy        string        `yaml:"state_fold_strategy"`
	StateCacheTTL            time.Duration `yaml:"state_cache_ttl"`
	DiscoveryRefreshInterval time.Duration `yaml:"discovery_refresh_interval"`
	// AllowUnknownV2 and V2WasmHashes are RETIRED: pool builds come from the
	// checked-in contract-version allow-list (internal/contractversions), and
	// there is no allow-unknown bypass. Setting either is a startup error; the
	// fields stay only so an old config fails loudly instead of having the
	// keys silently ignored.
	AllowUnknownV2 bool          `yaml:"allow_unknown_v2"`
	V2WasmHashes   []string      `yaml:"v2_wasm_hashes"`
	ContractIDs    []ContractRef `yaml:"contract_ids"`
	// OracleContracts lists the Blend price-oracle contracts the relay must fold.
	// The in-process projector only decodes contract_data for contracts the adapter
	// owns, and a reserve's USD price now comes from the oracle's stored entries, so
	// each pool's oracle has to be an owned contract for the price to reach decode.
	OracleContracts []ContractRef `yaml:"oracle_contracts"`
	// BackstopContracts lists the Blend backstop contracts the relay must fold.
	// A pool's backstop pool/user balances (PoolBalance/UserBalance entries) live
	// on the BACKSTOP contract's own contract_data, not the pool's — so, same as
	// OracleContracts, an unowned backstop contract means those entries never
	// reach decode and both the pool-level backstop total and per-user backstop
	// positions stay empty. A pool's backstop address is read off its folded
	// config (backstop_ref); this list is the static, up-front registration
	// (mirrors OracleContracts, for the same ordering reasons).
	BackstopContracts []ContractRef `yaml:"backstop_contracts"`
	// CometContracts lists the Comet (BToken) LP contracts behind the pools'
	// backstops. The fold can only learn a backstop's BToken address from the
	// backstop instance's deploy write, which is far too late: the projector
	// filters contract_data through adapter ownership BEFORE decode, so a Comet
	// learned mid-fold would have every earlier reserve/supply write missing
	// and the backstop's LP valuation would fold from a partial history. Like
	// OracleContracts/BackstopContracts, these must be static up-front; they
	// register into the adapter's distinct Comet set (never the Blend pool
	// decoder) and participate in MinDeployLedgerPin.
	CometContracts []ContractRef `yaml:"comet_contracts"`
	// PriceFeeds lists the Reflector price-feed contracts backing the pools'
	// oracle-aggregators. On mainnet a pool's registered oracle (OracleContracts
	// above) is an aggregator VIEW contract that never writes a price on-ledger;
	// the actual price writes are the feeds' per-round entries. The feeds must be
	// registered statically up front for the same ordering reason as oracles: an
	// unregistered feed has its round writes filtered out before decode, and every
	// reserve of every aggregator-priced pool folds a null price/HF — silently.
	// The testnet mock oracle writes its own prices, so testnet configs leave
	// this empty.
	PriceFeeds []ContractRef `yaml:"price_feeds"`
	// Discovery wires event-based pool discovery into the live fold path.
	Discovery RelayDiscoveryConfig `yaml:"discovery"`
}

// RelayDiscoveryConfig drives event-based contract discovery in the fold path:
// each ledger's bronze raw_meta is scanned for factory `deploy` events, and every
// deployed pool is recorded in gold discovered_contracts with live=false and
// first_seen_ledger = its deploy ledger. A discovered pool serves the fold only
// once RATIFIED (live=true).
//
// Oracles are deliberately NOT discoverable here: a Blend oracle deploys ~20
// ledgers before its pool and not through the factory, so flooring an oracle at
// its pool's deploy ledger would miss the oracle's bootstrap Sets (the null-HF
// bug). Oracle floors stay hand-curated in lidapters deployments.toml.
type RelayDiscoveryConfig struct {
	// FactoryContracts are the protocol factory contracts whose deploy events
	// enumerate new pools (Blend: the PoolFactory). Empty disables discovery.
	FactoryContracts []ContractRef `yaml:"factory_contracts"`
	// AutoRatify ratifies discoveries without a human — but ONLY once a
	// discovery's ADMISSION floor holds, which is protocol-specific and is not
	// a promise that the contract's positions will be priced. For Blend the
	// floor is a pricing precondition (the folded config must name an oracle
	// and that oracle must be adapter-owned, so its prices can fold); for
	// Aquarius it is a decode-comprehension bar (the instance folded and its
	// wasm hash is a curated lineage). See AdapterRegistration's
	// AdmissionFloorSatisfied for what each protocol checks and why the AMM
	// protocols cannot gate on priceability at all.
	//
	// A discovery failing its floor stays discovered (live=false, no
	// ratification stamp) and is re-evaluated after every ledger fold; supplying
	// the missing piece — curating the oracle, curating the wasm lineage —
	// flips it live on the next evaluation. live=true always implies the floor
	// held. Mainnet keeps the default false so a human ratifies (UPDATE
	// discovered_contracts SET live=true, ratified_by=..., ratified_at=now()).
	AutoRatify bool `yaml:"auto_ratify"`
}

// ContractRef is one entry in contract_ids / oracle_contracts: a contract id plus
// an optional deploy_ledger_pin. The pin is config metadata — it does NOT trigger
// an RPC bootstrap read; it records the ledger at which the contract's deploy /
// bootstrap contract_data (reserve config, the oracle's initial price map) was
// written, so the smallest pin derives the bronze ingest floor (see
// MinDeployLedgerPin). Folding from that floor captures those bootstrap Sets
// in-window, and the cross-ledger oracle carry mirrors them forward. A zero or
// absent pin means unpinned.
type ContractRef struct {
	ID              string `yaml:"id"`
	DeployLedgerPin int64  `yaml:"deploy_ledger_pin"`
}

// UnmarshalYAML accepts either a plain scalar string (back-compat: `- CCSX…` ->
// {ID: that, DeployLedgerPin: 0}) or a mapping ({id, deploy_ledger_pin}), so
// configs predating the pin still load unchanged.
func (c *ContractRef) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode {
		c.ID = value.Value
		c.DeployLedgerPin = 0
		return nil
	}
	// Decode into a plain alias to avoid recursing into this method.
	type contractRefObject struct {
		ID              string `yaml:"id"`
		DeployLedgerPin int64  `yaml:"deploy_ledger_pin"`
	}
	var obj contractRefObject
	if err := value.Decode(&obj); err != nil {
		return err
	}
	c.ID = obj.ID
	c.DeployLedgerPin = obj.DeployLedgerPin
	return nil
}

// ContractRefs builds unpinned ContractRefs from plain ids — for call sites
// (tests, the conformance harness) that only need ownership, not a deploy pin.
func ContractRefs(ids ...string) []ContractRef {
	refs := make([]ContractRef, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, ContractRef{ID: id})
	}
	return refs
}

// MinDeployLedgerPin returns the smallest positive deploy_ledger_pin across the
// pool, oracle, and backstop contract refs, or 0 when none is pinned. This is the
// derived bronze ingest floor: ingesting from this ledger captures each pinned
// contract's deploy/bootstrap Sets in-window so the in-process fold (and the
// oracle price-index carry) can mirror them forward instead of surfacing null
// prices.
func (b RelayBlendConfig) MinDeployLedgerPin() int64 {
	var min int64
	consider := func(refs []ContractRef) {
		for _, ref := range refs {
			if ref.DeployLedgerPin > 0 && (min == 0 || ref.DeployLedgerPin < min) {
				min = ref.DeployLedgerPin
			}
		}
	}
	consider(b.ContractIDs)
	consider(b.OracleContracts)
	consider(b.BackstopContracts)
	consider(b.CometContracts)
	// PriceFeeds are deliberately NOT considered: the Reflector feeds re-publish
	// every round and rewrite their instance in the same transaction, so any
	// floor is fully fed within one round — their 2024 create ledgers must not
	// drag the derived floor years down.
	return min
}

// RelayCursorConfig names the fold cursor this relay advances. The name is
// the single-writer lock key and the gold cursor row identity; kind
// distinguishes main from catchup cursors.
type RelayCursorConfig struct {
	Name string `yaml:"name"`
	Kind string `yaml:"kind"`
}

// LoadRelay reads, env-expands, and validates the relay YAML config, then
// applies defaults. It is the composition root's single entry point for the
// fold pipeline's configuration.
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
	if cfg.Replay.Source != ReplaySourceCDP && strings.TrimSpace(cfg.Storage.Postgres.ConnectionString) == "" {
		return nil, fmt.Errorf("storage.postgres.connection_string is required")
	}
	if cfg.Mode != "replay" && cfg.Mode != "live" {
		return nil, fmt.Errorf("mode must be replay or live")
	}
	if cfg.Replay.Source != ReplaySourceBronze && cfg.Replay.Source != ReplaySourceCDP {
		return nil, fmt.Errorf("replay.source must be bronze or cdp")
	}
	if cfg.Replay.EventSource != "table" && cfg.Replay.EventSource != "raw_meta" {
		return nil, fmt.Errorf("replay.event_source must be table or raw_meta")
	}
	if err := validateCDPReplay(&cfg); err != nil {
		return nil, err
	}
	if cfg.Replay.BatchSize > 1000 {
		return nil, fmt.Errorf("replay.batch_size must be <= 1000 for bounded gold transactions")
	}
	if cfg.Mode == "replay" && cfg.Replay.WaitForBronze && cfg.Replay.EndLedger <= 0 {
		return nil, fmt.Errorf("replay.end_ledger must be fixed when wait_for_bronze is enabled")
	}
	if cfg.Replay.ParallelChunks > 1 {
		if !cfg.Replay.GoldWritesEnabled() {
			return nil, fmt.Errorf("replay.parallel_chunks > 1 requires gold_writes: a chunked checkpoint sprint is unsupported")
		}
		if cfg.Replay.StartLedger <= 0 || cfg.Replay.EndLedger <= 0 {
			return nil, fmt.Errorf("replay.parallel_chunks > 1 requires an explicit replay.start_ledger and replay.end_ledger")
		}
	}
	if cfg.EmissionMode != "" && !strings.EqualFold(cfg.EmissionMode, "full") && !strings.EqualFold(cfg.EmissionMode, "dirty") {
		return nil, fmt.Errorf("emission_mode must be \"full\" or \"dirty\"")
	}
	if err := cfg.Registry.ValidateNoVersionOverrides(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ValidateNoVersionOverrides rejects the retired per-config contract-version
// keys. Contract builds are approved only in the checked-in allow-list, and
// nothing turns the check off: an allow-unknown switch or a config-side hash
// list is a startup error, so a deployment cannot keep running on a bypass by
// accident.
func (r RelayRegistryConfig) ValidateNoVersionOverrides() error {
	const why = "contract versions come only from the checked-in allow-list (internal/contractversions/allowlist.yaml); remove the key"
	switch {
	case r.Blend.AllowUnknownV2:
		return fmt.Errorf("registry.blend.allow_unknown_v2 is retired and not allowed: %s", why)
	case len(r.Blend.V2WasmHashes) > 0:
		return fmt.Errorf("registry.blend.v2_wasm_hashes is retired: %s", why)
	case r.Aquarius.AllowUnknownWasm:
		return fmt.Errorf("registry.aquarius.allow_unknown_wasm is retired and not allowed: %s", why)
	case len(r.Aquarius.PoolWasmHashes) > 0:
		return fmt.Errorf("registry.aquarius.pool_wasm_hashes is retired: %s", why)
	case len(r.Soroswap.PairWasmHashes) > 0:
		return fmt.Errorf("registry.soroswap.pair_wasm_hashes is retired: %s", why)
	}
	return nil
}

// validateCDPReplay enforces the CDP replay contract (relay #74 / V1-08): the
// no-bronze source is replay-only, event extraction must come from the native
// meta, gold is an explicit separate database, the range is pinned end-to-end,
// and nothing bronze-facing (wait_for_bronze, table events, child-table reads,
// chunk/decode modes that assume the bronze fetch loop) may be selected. A
// zero start_ledger is legal here and means "resume"; the runtime fails it
// when the named gold cursor/checkpoint does not exist.
func validateCDPReplay(cfg *RelayConfig) error {
	if cfg.Replay.Source != ReplaySourceCDP {
		return nil
	}
	if cfg.Mode != "replay" {
		return fmt.Errorf("replay.source cdp is replay-only; mode must be replay")
	}
	if cfg.Replay.EventSource != "raw_meta" {
		return fmt.Errorf("replay.source cdp requires replay.event_source raw_meta: there is no bronze event table")
	}
	if strings.TrimSpace(cfg.Storage.Postgres.GoldDSN) == "" {
		return fmt.Errorf("replay.source cdp requires an explicit storage.postgres.gold_dsn: gold never aliases a bronze DSN")
	}
	if cfg.Replay.EndLedger <= 0 {
		return fmt.Errorf("replay.source cdp requires an explicit replay.end_ledger: the end never resolves from bronze or a moving tip")
	}
	if cfg.Replay.StartLedger < 0 || cfg.Replay.StartLedger > math.MaxUint32 ||
		cfg.Replay.EndLedger > math.MaxUint32 {
		return fmt.Errorf("replay.source cdp ledger range must fit the datastore's uint32 ledger sequences")
	}
	if cfg.Replay.StartLedger > 0 && cfg.Replay.EndLedger < cfg.Replay.StartLedger {
		return fmt.Errorf("replay.end_ledger must be >= replay.start_ledger")
	}
	if cfg.Replay.WaitForBronze {
		return fmt.Errorf("replay.source cdp rejects wait_for_bronze: no bronze database is opened")
	}
	if cfg.Replay.IncludeTransactions || cfg.Replay.IncludeOperations {
		return fmt.Errorf("replay.source cdp rejects include_transactions/include_operations: those are bronze child-table reads")
	}
	if cfg.Replay.ParallelChunks > 1 {
		return fmt.Errorf("replay.source cdp rejects parallel_chunks: certify the serial ordered source first")
	}
	if cfg.Replay.DecodeWorkers > 0 {
		return fmt.Errorf("replay.source cdp rejects decode_workers: the CDP path decodes on the ordered fold thread")
	}
	return nil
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
	if strings.TrimSpace(cfg.EmissionMode) == "" {
		cfg.EmissionMode = "dirty"
	}
	if strings.TrimSpace(cfg.NetworkPassphrase) == "" {
		// Default to Stellar mainnet; the relay backfills mainnet bronze. Testnet
		// runs / the I4 harness override via network_passphrase.
		cfg.NetworkPassphrase = "Public Global Stellar Network ; September 2015"
	}
	if cfg.Replay.BatchSize <= 0 {
		cfg.Replay.BatchSize = 250
	}
	if strings.TrimSpace(cfg.Replay.EventSource) == "" {
		cfg.Replay.EventSource = "table"
	}
	if strings.TrimSpace(cfg.Replay.Source) == "" {
		cfg.Replay.Source = ReplaySourceBronze
	}
	if strings.TrimSpace(cfg.Replay.CDP.DatastoreType) == "" {
		cfg.Replay.CDP.DatastoreType = "S3"
	}
	if strings.TrimSpace(cfg.Replay.CDP.DestinationBucketPath) == "" {
		cfg.Replay.CDP.DestinationBucketPath = "aws-public-blockchain/v1.1/stellar/ledgers/pubnet"
	}
	if strings.TrimSpace(cfg.Replay.CDP.Region) == "" {
		cfg.Replay.CDP.Region = "us-east-2"
	}
	if cfg.Replay.CDP.PrepareChunkLedgers == 0 {
		cfg.Replay.CDP.PrepareChunkLedgers = 4096
	}
	if cfg.Replay.WaitPollInterval <= 0 {
		cfg.Replay.WaitPollInterval = 2 * time.Second
	}
	if cfg.Replay.CheckpointIntervalLedgers <= 0 {
		cfg.Replay.CheckpointIntervalLedgers = 200_000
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
	if cfg.Registry.Blend.StateCacheTTL == 0 {
		cfg.Registry.Blend.StateCacheTTL = 60 * time.Second
	}
	if cfg.Registry.Blend.DiscoveryRefreshInterval == 0 {
		cfg.Registry.Blend.DiscoveryRefreshInterval = 30 * time.Second
	}
	if cfg.Registry.Aquarius.Enabled {
		if cfg.Registry.Aquarius.AdapterID == "" {
			cfg.Registry.Aquarius.AdapterID = "aquarius"
		}
		if cfg.Registry.Aquarius.ProtocolID == "" {
			cfg.Registry.Aquarius.ProtocolID = "aquarius"
		}
		if cfg.Registry.Aquarius.DiscoveryRefreshInterval == 0 {
			cfg.Registry.Aquarius.DiscoveryRefreshInterval = 30 * time.Second
		}
	}
	if cfg.Registry.Soroswap.Enabled {
		if cfg.Registry.Soroswap.AdapterID == "" {
			cfg.Registry.Soroswap.AdapterID = "soroswap"
		}
		if cfg.Registry.Soroswap.ProtocolID == "" {
			cfg.Registry.Soroswap.ProtocolID = "soroswap"
		}
		if cfg.Registry.Soroswap.DiscoveryRefreshInterval == 0 {
			cfg.Registry.Soroswap.DiscoveryRefreshInterval = 30 * time.Second
		}
	}
	if cfg.Registry.Fxdao.Enabled {
		if cfg.Registry.Fxdao.AdapterID == "" {
			cfg.Registry.Fxdao.AdapterID = "fxdao"
		}
		if cfg.Registry.Fxdao.ProtocolID == "" {
			cfg.Registry.Fxdao.ProtocolID = "fxdao"
		}
		if cfg.Registry.Fxdao.DiscoveryRefreshInterval == 0 {
			cfg.Registry.Fxdao.DiscoveryRefreshInterval = 30 * time.Second
		}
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

// ImageConfigGeneration is the config generation this image runs. It is 1
// from contract-version enforcement on (the release that retired
// registry.blend.allow_unknown_v2 and v2_wasm_hashes); a config without the
// key is generation 0, written for the images before it. The image carries
// the same number as the label org.lightgate.relay.config-generation
// (Dockerfile), which the release script compares with the config before it
// changes either. Bump both, and every config, when a release changes what a
// config means to the image.
const ImageConfigGeneration = 1

// CheckConfigGeneration refuses a config written for another release.
func (c *RelayConfig) CheckConfigGeneration() error {
	if c.ConfigGeneration != ImageConfigGeneration {
		return fmt.Errorf("config_generation is %d but this image runs generation %d: change the image and the config together "+
			"(scripts/relay-release.sh), never one without the other", c.ConfigGeneration, ImageConfigGeneration)
	}
	return nil
}

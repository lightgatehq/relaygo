// Command seed-gold is the one-shot direct-write seeder for the Railway delivery
// kit. It folds the committed synthetic bronze (real testnet Blend state captured
// at ledger 3356416) through the EXACT relay pipeline — project the contract_data
// changes to typed Blend state, Transform that state to gold, and persist it with
// orion.Store.PersistLedger — straight into whatever Postgres DSN it is pointed at.
//
// This is the real "relay is the sole gold writer" path: the same projector +
// Transform + writer the live relay uses, run once against a target DB. It exists
// because the synthetic bronze is STATE-ONLY (contract_data, no contract events),
// so a plain `lightgate-relay run` in replay mode advances state but never calls
// Transform for it — no gold is emitted. Real testnet/mainnet ledgers carry events
// and DO emit gold through `run`; this tool is only needed for the static fixture
// seed (Phase 0).
//
//	LIGHTGATE_POSTGRES_DSN=postgres://... go run ./cmd/seed-gold
//	go run ./cmd/seed-gold -dsn postgres://... -bronze <path> -ground-truth <path>
//
// Idempotent: it writes in reproject-with-sweep mode, so re-running folds the same
// ledger byte-identically.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/contractversions"
	relaystate "github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// testnetPassphrase matches the relay's networkPassphrase for the testnet fixture.
// The synthetic bronze carries no transactions, so this only satisfies the change
// reader's signature; it is never used to hash anything.
const testnetPassphrase = "Test SDF Network ; September 2015"

// cursorName is the relay cursor the seed advances. It matches the live relay's
// blend cursor (relay.yaml: cursor.name) so a later Phase-1 live relay pointed at
// the same DSN continues from here rather than starting a second cursor. Orion's
// last_indexed_ledger reads MAX(ledger) across cursors, so this also drives the
// API's freshness field.
const cursorName = "relay_blend"

type bronzeEntry struct {
	LedgerSeq     int64  `json:"ledger_seq"`
	LedgerHash    string `json:"ledger_hash"`
	CloseTimeUnix int64  `json:"close_time_unix"`
	RawMetaB64    string `json:"raw_meta_b64"`
}

type groundTruth struct {
	Meta struct {
		PoolContract   string `json:"pool_contract"`
		OracleContract string `json:"oracle_contract"`
		LedgerSeq      int64  `json:"ledger_seq"`
	} `json:"meta"`
}

func main() {
	dsn := flag.String("dsn", os.Getenv("LIGHTGATE_POSTGRES_DSN"), "target Postgres DSN (defaults to $LIGHTGATE_POSTGRES_DSN)")
	bronzePath := flag.String("bronze", "internal/relay/i4/testdata/bronze_synthetic_v2.json", "synthetic bronze fixture path")
	gtPath := flag.String("ground-truth", "testdata/testnet_ground_truth.json", "ground truth path (for the pool/oracle contract ids)")
	flag.Parse()

	if *dsn == "" {
		fatal("no DSN: set -dsn or LIGHTGATE_POSTGRES_DSN")
	}

	ctx := context.Background()
	if err := run(ctx, *dsn, *bronzePath, *gtPath); err != nil {
		fatal(err.Error())
	}
}

func run(ctx context.Context, dsn, bronzePath, gtPath string) error {
	gtRaw, err := os.ReadFile(gtPath)
	if err != nil {
		return fmt.Errorf("read ground truth %s: %w", gtPath, err)
	}
	var gt groundTruth
	if err := json.Unmarshal(gtRaw, &gt); err != nil {
		return fmt.Errorf("parse ground truth: %w", err)
	}
	if gt.Meta.PoolContract == "" || gt.Meta.OracleContract == "" {
		return fmt.Errorf("ground truth missing pool/oracle contract ids")
	}

	bRaw, err := os.ReadFile(bronzePath)
	if err != nil {
		return fmt.Errorf("read bronze fixture %s: %w", bronzePath, err)
	}
	var entries []bronzeEntry
	if err := json.Unmarshal(bRaw, &entries); err != nil {
		return fmt.Errorf("parse bronze fixture: %w", err)
	}
	if len(entries) == 0 {
		return fmt.Errorf("bronze fixture has no ledgers")
	}
	entry := entries[0]
	rawMeta, err := base64.StdEncoding.DecodeString(entry.RawMetaB64)
	if err != nil {
		return fmt.Errorf("decode raw_meta_b64: %w", err)
	}
	ledgerSeq := entry.LedgerSeq
	if ledgerSeq == 0 {
		ledgerSeq = gt.Meta.LedgerSeq
	}

	// Fold: project the contract_data changes to typed Blend state, then Transform
	// to gold. The pool and oracle are both registered as owned so the oracle price
	// entries reach the decoder (what the live registry does once it discovers the
	// pool's oracle binding).
	//
	// The fold runs under the relay's checked-in contract-version allow-list,
	// like every other fold: a testnet build that is not approved there is
	// refused, and nothing is seeded.
	allow, err := contractversions.Embedded()
	if err != nil {
		return err
	}
	policy, err := allow.Policy("blend")
	if err != nil {
		return fmt.Errorf("contract versions for blend: %w", err)
	}
	gate, err := versions.NewGate(policy)
	if err != nil {
		return err
	}
	if err := gate.Bind(versions.RolePool, gt.Meta.PoolContract); err != nil {
		return err
	}
	if err := gate.Bind(versions.RoleOracle, gt.Meta.OracleContract); err != nil {
		return err
	}
	v2 := map[string]struct{}{}
	for _, a := range policy.ForRole(versions.RolePool) {
		v2[a.Hash] = struct{}{}
	}
	adapter, err := blend.New(blend.Config{V2WasmHashes: v2})
	if err != nil {
		return fmt.Errorf("new blend adapter: %w", err)
	}
	adapter.RegisterContracts(gt.Meta.PoolContract, gt.Meta.OracleContract)

	projector, err := relaystate.NewProjector(adapter, gate, testnetPassphrase)
	if err != nil {
		return err
	}
	ledgerState, err := projector.Project(nil, rawMeta, ledgerSeq)
	if err != nil {
		return fmt.Errorf("project bronze: %w", err)
	}
	output, err := adapter.Transform(bindings.TransformInput{LedgerSeq: ledgerSeq, State: ledgerState})
	if err != nil {
		return fmt.Errorf("transform: %w", err)
	}

	pool, err := db.OpenPool(ctx, dsn, db.AppSeedGold)
	if err != nil {
		return fmt.Errorf("connect target DSN: %w", err)
	}
	defer pool.Close()

	store, err := orion.NewWriter(orion.WriterConfig{Pool: pool, Mode: orion.WriteReprojectWithSweep})
	if err != nil {
		return fmt.Errorf("build gold writer: %w", err)
	}
	closeTime := time.Unix(entry.CloseTimeUnix, 0).UTC()
	write := orion.AdapterLedgerWrite{
		AdapterID: "blend",
		Protocol:  "blend",
		Version:   "v1",
		Output:    output,
	}
	if err := store.PersistLedger(ctx, cursorName, "event_backfill", ledgerSeq, closeTime, []orion.AdapterLedgerWrite{write}, nil, nil); err != nil {
		return fmt.Errorf("persist gold: %w", err)
	}

	fmt.Printf("seeded gold @ ledger %d (close %s) via cursor %q\n", ledgerSeq, closeTime.Format(time.RFC3339), cursorName)

	// Self-validate: read back the per-account health factor the API will serve.
	rows, err := pool.Query(ctx, `
		SELECT address, COALESCE(health_factor::text, '<null>'), deposited_usd::text, borrowed_usd::text
		FROM position_summary_snapshots_current
		WHERE protocol = 'blend'
		ORDER BY health_factor`)
	if err != nil {
		return fmt.Errorf("read back summaries: %w", err)
	}
	defer rows.Close()
	fmt.Printf("%-56s %-18s %-16s %-16s\n", "address", "health_factor", "deposited_usd", "borrowed_usd")
	n := 0
	for rows.Next() {
		var addr, hf, dep, bor string
		if err := rows.Scan(&addr, &hf, &dep, &bor); err != nil {
			return fmt.Errorf("scan summary: %w", err)
		}
		fmt.Printf("%-56s %-18s %-16s %-16s\n", addr, hf, dep, bor)
		n++
	}
	fmt.Printf("%d account summaries written\n", n)
	return rows.Err()
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "seed-gold: "+msg)
	os.Exit(1)
}

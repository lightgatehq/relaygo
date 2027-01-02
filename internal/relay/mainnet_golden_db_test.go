package relay

// End-to-end golden replay of REAL mainnet ledgers through the relay's own
// service fold — testdata/blend_mainnet.json is the same untouched-XDR
// fixture as lidapters' blend/testdata/blend_mainnet.json (captured
// 2026-07-25 from mainnet.sorobanrpc.com; see its _comment for the ledger
// inventory). It drives the three fold surfaces that had only synthetic
// coverage, in one pass over 14 real ledgers:
//
//   - exact event-name activity storage (#65/#75, migration 017): the real
//     liquidation's new_auction/fill_auction events — and every other pool
//     event active in the window — must land in gold's activities table under
//     their exact on-chain names; the backstop-only vocabulary (donate,
//     distribute, queue_withdrawal, dequeue_withdrawal) must store NOTHING.
//   - reserve_index annotation (#62): positions projected from the real fold
//     carry metadata.reserve_index mapped from the pool's real reserve list.
//   - prior-state hydration + full-exit replay (#63): gold carries a wallet's
//     real pre-exit row, the process "restarts" (seedPriorPositions), then the
//     real all-empty Positions write at 63636721 folds — the row must close.
//
// Expected constants are hand-derived from the fixture XDR (see the lidapters
// golden tests and the fixture's recorded derivations).

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/relay/state"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/models"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

const (
	goldenFixedPool  = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD"
	goldenYBXPool    = "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS"
	goldenBackstop   = "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7"
	goldenXLM        = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA"
	goldenUSDC       = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"
	goldenEURC       = "CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV"
	goldenBorrower   = "GDCKNNJBFHVZTXGVRT5OGZWS2RMQG2RAB3LARGBELNPUAOFWXVLGTWR3" // first-touch borrow @63563168
	goldenExitWallet = "GDMZDE4UCYGMXZS5FBKZ4DHYCCSCFM4DH3ZVCTLVXMUOEIN2CCCMYYPG" // full exit @63636721
)

var goldenYBXReserves = []string{
	goldenXLM, goldenUSDC, goldenEURC,
	"CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK",
	"CB226ZOEYXTBPD3QEGABTJYSKZVBP2PASEISLG3SBMTN5CE4QZUVZ3CE",
	"CBLV4ATSIWU67CFSQU2NVRKINQIKUZ2ODSZBUJTJ43VJVRSBTZYOPNUR",
	"CAL6ER2TI6CTRAY6BFXWNWA7WTYXUXTQCHUBCIBU5O6KM3HJFG6Z6VXV",
	"CCCRWH6Q3FNP3I2I57BDLM5AFAT7O6OF6GKQOC6SSJNDAVRZ57SPHGU2",
}

type goldenLedger struct {
	LedgerSeq     int64 `json:"ledger_seq"`
	CloseTimeUnix int64 `json:"close_time_unix"`
	RawChanges    []struct {
		ContractID         string  `json:"contract_id"`
		KeyXDR             string  `json:"key_xdr"`
		ValueXDR           *string `json:"value_xdr"`
		Durability         string  `json:"durability"`
		ChangeType         string  `json:"change_type"`
		Live               bool    `json:"live"`
		LiveUntilLedgerSeq *uint32 `json:"live_until_ledger_seq"`
		LastModifiedLedger uint32  `json:"last_modified_ledger"`
	} `json:"changes"`
	RawEvents []struct {
		TxHash      string `json:"tx_hash"`
		EventIndex  int    `json:"event_index"`
		ContractID  string `json:"contract_id"`
		Topic       string `json:"topic"`
		RawEventB64 string `json:"raw_event_b64"`
	} `json:"events"`
}

func loadGoldenLedgers(t *testing.T) []goldenLedger {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "blend_mainnet.json"))
	if err != nil {
		t.Fatalf("read golden fixture: %v", err)
	}
	var doc struct {
		Ledgers []goldenLedger `json:"ledgers"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse golden fixture: %v", err)
	}
	if len(doc.Ledgers) != 14 {
		t.Fatalf("fixture carries %d ledgers, want 14 — inventory drifted", len(doc.Ledgers))
	}
	return doc.Ledgers
}

func (l goldenLedger) changes() []bindings.ContractDataChange {
	out := make([]bindings.ContractDataChange, 0, len(l.RawChanges))
	for _, ch := range l.RawChanges {
		out = append(out, bindings.ContractDataChange{
			ContractID:         ch.ContractID,
			KeyXDR:             ch.KeyXDR,
			ValueXDR:           ch.ValueXDR,
			Durability:         ch.Durability,
			ChangeType:         ch.ChangeType,
			Live:               ch.Live,
			LiveUntilLedgerSeq: ch.LiveUntilLedgerSeq,
			LastModifiedLedger: ch.LastModifiedLedger,
		})
	}
	return out
}

func (l goldenLedger) contractEvents(t *testing.T) []models.RawContractEvent {
	t.Helper()
	out := make([]models.RawContractEvent, 0, len(l.RawEvents))
	for _, evt := range l.RawEvents {
		raw, err := base64.StdEncoding.DecodeString(evt.RawEventB64)
		if err != nil {
			t.Fatalf("ledger %d event %d: bad raw event: %v", l.LedgerSeq, evt.EventIndex, err)
		}
		out = append(out, models.RawContractEvent{
			TransactionHash: evt.TxHash,
			EventIndex:      evt.EventIndex,
			ContractID:      evt.ContractID,
			Topic:           evt.Topic,
			Raw:             raw,
		})
	}
	return out
}

// newGoldenTestPool provisions a private database on the
// RELAY_TEST_DATABASE_URL server (same isolation pattern as
// newEmissionTestPool) and applies every migration.
func newGoldenTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping DB-backed golden test")
	}
	const goldenDB = "relay_test_fc_mainnet"
	admin, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	var exists bool
	if err := admin.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)`, goldenDB).Scan(&exists); err != nil {
		admin.Close()
		t.Fatalf("check golden db: %v", err)
	}
	if !exists {
		if _, err := admin.Exec(context.Background(), `CREATE DATABASE `+goldenDB); err != nil {
			admin.Close()
			t.Fatalf("create golden db: %v", err)
		}
	}
	admin.Close()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.Database = goldenDB
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("open golden pool: %v", err)
	}
	t.Cleanup(pool.Close)
	matches, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("glob migrations: %v (%d files)", err, len(matches))
	}
	sort.Strings(matches)
	for _, path := range matches {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read migration %s: %v", path, err)
		}
		if _, err := pool.Exec(context.Background(), string(b)); err != nil {
			t.Fatalf("apply migration %s: %v", path, err)
		}
	}
	if _, err := pool.Exec(context.Background(), `TRUNCATE blend_activities, blend_position_snapshots, blend_positions_current, cursors, adapter_health, protocols CASCADE`); err != nil {
		t.Fatalf("truncate golden tables: %v", err)
	}
	return pool
}

// goldenPrior seeds both pools' reserve LISTS (the shape the fold produced
// long before the fixture window opens; assets and indices per the real
// on-chain ResList entries). Every reserve VALUE asserted below comes from
// folding the fixture XDR. ReserveIndexKnown marks the seed as config-proven
// (the reserves are simulated as folded from their real ResConfig entries) —
// the index-validity rule (lidapters#33) resolves only known, unique indexes.
func goldenPrior() *bindings.LedgerState {
	fixed := make([]contracts.ReserveState, 0, 3)
	for i, asset := range []string{goldenXLM, goldenUSDC, goldenEURC} {
		fixed = append(fixed, contracts.ReserveState{AssetID: asset, ReserveIndex: int32(i), ReserveIndexKnown: true})
	}
	ybx := make([]contracts.ReserveState, 0, len(goldenYBXReserves))
	for i, asset := range goldenYBXReserves {
		ybx = append(ybx, contracts.ReserveState{AssetID: asset, ReserveIndex: int32(i), ReserveIndexKnown: true})
	}
	return &bindings.LedgerState{
		Pools: []contracts.PoolState{
			// The pools' build, as a restart hydrates it (the window holds
			// no instance write).
			{ContractID: goldenFixedPool, BackstopContract: goldenBackstop, PoolStatus: "active", Reserves: fixed, WasmHash: cvtest.MainnetBlendPoolBuild},
			{ContractID: goldenYBXPool, BackstopContract: goldenBackstop, PoolStatus: "admin_active", Reserves: ybx, WasmHash: cvtest.MainnetBlendPoolBuild},
		},
		// The verified pool builds, as a restart hydrates them. Every other
		// contract the window writes is seeded (svc.BuildSeeder).
		Builds: versions.Builds{
			goldenFixedPool: {Executable: cvtest.MainnetBlendPoolBuild},
			goldenYBXPool:   {Executable: cvtest.MainnetBlendPoolBuild},
		},
	}
}

// goldenProjector gates the fold like the registry does: the backstop is
// bound to its own role, everything else resolves to a pool.
func goldenProjector(t *testing.T, adapter *blend.Adapter) *state.Projector {
	t.Helper()
	p := mustProjector(adapter, "golden")
	if err := p.Gate().Bind(versions.RoleBackstop, goldenBackstop); err != nil {
		t.Fatal(err)
	}
	return p
}

func newGoldenService(t *testing.T, store *orion.Store) *Service {
	t.Helper()
	adapter, err := blend.New(blend.Config{V2WasmHashes: cvtest.BlendV2Builds()})
	if err != nil {
		t.Fatalf("new blend adapter: %v", err)
	}
	adapter.RegisterContracts(goldenFixedPool, goldenYBXPool, goldenBackstop)

	registry := &Registry{byAdapterID: map[string]*AdapterRegistration{}}
	registry.add(&AdapterRegistration{
		ProtocolID: "blend",
		AdapterID:  "blend",
		Adapter:    adapter,
		Projector:  goldenProjector(t, adapter),
		priorState: goldenPrior(),
		ContractIDs: map[string]struct{}{
			goldenFixedPool: {}, goldenYBXPool: {}, goldenBackstop: {},
		},
	})
	svc := &Service{
		Config: &config.RelayConfig{
			Mode:   "replay",
			Replay: config.RelayReplayConfig{StartLedger: 63518638, EndLedger: 63637440, BatchSize: 1},
			Cursor: config.RelayCursorConfig{Name: "relay_blend", Kind: "event_backfill"},
		},
		Registry: registry,
		Router:   NewRouter(registry),
		Store:    store,
		Metrics:  observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:   &observability.HealthState{},
		Logger:   slog.New(slog.DiscardHandler),
		// The window starts mid-history, after the backstop's and the
		// tokens' instances were last written.
		BuildSeeder: cvtest.Seeder{},
	}
	svc.persistBatchFn = func(ctx context.Context, cursorLedger int64, batch []orion.LedgerPersist) error {
		return store.PersistLedgers(ctx, svc.Config.Cursor.Name, svc.Config.Cursor.Kind, cursorLedger, batch)
	}
	return svc
}

// TestMainnetGolden_ServiceReplay replays the 14 real ledgers through
// processBundlePre with the REAL blend adapter and the REAL gold writer, then
// audits gold for the three decode-gap surfaces.
func TestMainnetGolden_ServiceReplay(t *testing.T) {
	pool := newGoldenTestPool(t)
	store := orion.New(pool)
	ctx := context.Background()
	ledgers := loadGoldenLedgers(t)

	replayLedger := func(t *testing.T, svc *Service, ledger goldenLedger) {
		t.Helper()
		bundle := &db.RawLedgerBundle{
			LedgerSeq:      ledger.LedgerSeq,
			CloseTime:      time.Unix(ledger.CloseTimeUnix, 0).UTC(),
			RawMeta:        []byte{1}, // fold input arrives predecoded below
			ContractEvents: ledger.contractEvents(t),
		}
		pre := &predecodedLedger{changes: ledger.changes(), closeTime: bundle.CloseTime}
		if err := svc.processBundlePre(ctx, bundle, pre); err != nil {
			t.Fatalf("processBundlePre ledger %d: %v", ledger.LedgerSeq, err)
		}
	}

	// Leg 1: replay the whole real window through one service.
	svc := newGoldenService(t, store)
	for _, ledger := range ledgers {
		replayLedger(t, svc, ledger)
	}

	t.Run("ExactEventNameActivities", func(t *testing.T) {
		rows, err := pool.Query(ctx, `SELECT activity_type::text, count(*) FROM blend_activities GROUP BY 1`)
		if err != nil {
			t.Fatalf("query activities: %v", err)
		}
		defer rows.Close()
		got := map[string]int{}
		for rows.Next() {
			var name string
			var n int
			if err := rows.Scan(&name, &n); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got[name] = n
		}
		// Hand-counted from the fixture's 33 real events. deposit/claim/withdraw
		// on the backstop share the pool vocabulary; the four backstop-only
		// names must not appear at all.
		want := map[string]int{
			"deposit":                 1, // backstop deposit 63518638
			"claim":                   2, // backstop claim 63518638 + pool claim 63578050
			"withdraw":                2, // pool withdraw 63518638 + backstop withdraw 63518641
			"supply":                  2, // 63518638, 63636721
			"supply_collateral":       1, // 63563168
			"borrow":                  1, // 63563168
			"flash_loan":              1, // 63578050
			"repay":                   2, // 63578050, 63627456 (liquidator)
			"withdraw_collateral":     2, // 63627456 (liquidator), 63636721 (full exit)
			"new_auction":             2, // 63627277 (liquidation), 63637204 (interest)
			"fill_auction":            2, // 63627456, 63637440
			"gulp_emissions":          4, // 63622056 x2, 63622058 x2
			"reserve_emission_update": 7, // 63622056 x3, 63622058 x4
		}
		for name, n := range want {
			if got[name] != n {
				t.Errorf("activities[%s] = %d, want %d", name, got[name], n)
			}
		}
		for _, name := range []string{"donate", "distribute", "queue_withdrawal", "dequeue_withdrawal"} {
			if got[name] != 0 {
				t.Errorf("backstop-only event %q stored %d activities; must store none", name, got[name])
			}
		}
	})

	t.Run("ReserveIndexAnnotation", func(t *testing.T) {
		// The first-touch borrower's real fold: collateral on XLM (reserve 0),
		// liability on USDC (reserve 1).
		rows, err := pool.Query(ctx, `
			SELECT asset_id, position_type::text, metadata->>'reserve_index'
			FROM blend_positions_current WHERE address = $1`, goldenBorrower)
		if err != nil {
			t.Fatalf("query positions: %v", err)
		}
		defer rows.Close()
		got := map[[2]string]string{}
		for rows.Next() {
			var asset, ptype string
			var reserveIndex *string
			if err := rows.Scan(&asset, &ptype, &reserveIndex); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if reserveIndex == nil {
				t.Errorf("position %s/%s has no reserve_index annotation", asset, ptype)
				continue
			}
			got[[2]string{asset, ptype}] = *reserveIndex
		}
		if got[[2]string{goldenXLM, "collateral"}] != "0" {
			t.Errorf("XLM collateral reserve_index = %q, want 0", got[[2]string{goldenXLM, "collateral"}])
		}
		if got[[2]string{goldenUSDC, "liability"}] != "1" {
			t.Errorf("USDC liability reserve_index = %q, want 1", got[[2]string{goldenUSDC, "liability"}])
		}
	})

	// Leg 2: the #63 restart shape, with real data. Reset the position
	// tables, seed gold with the exiting wallet's REAL pre-exit row (its
	// Positions entry's pre-change STATE image decodes to collateral
	// {reserve 1: 66684 bTokens} — USDC on the Fixed pool), cold-start a fresh
	// service (seedPriorPositions), then fold the REAL all-empty Positions
	// write at 63636721 as the first ledger of the new process.
	//
	// NOTE this pins the fix's landed shape: an exit on the FIRST folded
	// ledger after restart. Leg 1 above demonstrated (while this test was
	// written) that hydrated key rows do NOT survive later folds — the blend
	// adapter rebuilds Users from PendingUserPositions, so a full exit N>1
	// folds after a restart still ghosts. That residual gap is flagged on the
	// PR rather than encoded here as a wanted behavior.
	t.Run("FullExitRestartReplay", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `TRUNCATE blend_position_snapshots, blend_positions_current, cursors`); err != nil {
			t.Fatalf("reset position tables: %v", err)
		}
		var exitLedger *goldenLedger
		for i := range ledgers {
			if ledgers[i].LedgerSeq == 63636721 {
				exitLedger = &ledgers[i]
			}
		}
		if exitLedger == nil {
			t.Fatal("exit ledger 63636721 not in fixture")
		}

		seedClose := time.Unix(exitLedger.CloseTimeUnix-60, 0).UTC()
		if err := store.PersistLedger(ctx, "relay_blend", "event_backfill", 63636720, seedClose,
			[]orion.AdapterLedgerWrite{{
				AdapterID: "blend",
				Protocol:  "blend",
				Output: &bindings.TransformOutput{LedgerSeq: 63636720, Positions: []bindings.Position{{
					Address:      goldenExitWallet,
					Protocol:     "blend",
					ContractID:   goldenFixedPool,
					AssetID:      goldenUSDC,
					PositionType: contracts.PositionTypeCollateral,
					ShareAmount:  "66684",
					AssetAmount:  "66684",
					LedgerSeq:    63636720,
					Timestamp:    seedClose,
				}}},
			}}, nil, nil); err != nil {
			t.Fatalf("seed pre-exit gold row: %v", err)
		}

		restarted := newGoldenService(t, store)
		if err := restarted.seedPriorPositions(ctx, 63636720); err != nil {
			t.Fatalf("seedPriorPositions: %v", err)
		}
		// Since #66 Tier 2 the seed fills the prior-keys cache, not
		// priorState.Users: assert the exact 4-tuple landed there.
		reg := restarted.Registry.All()[0]
		_, hydrated := reg.priorKeysByPair[[2]string{goldenExitWallet, goldenFixedPool}][[4]string{goldenExitWallet, goldenFixedPool, goldenUSDC, string(contracts.PositionTypeCollateral)}]
		if !hydrated {
			t.Fatal("seedPriorPositions did not hydrate the pre-exit gold key")
		}

		replayLedger(t, restarted, *exitLedger)

		var status string
		var closedAt *int64
		err := pool.QueryRow(ctx, `
			SELECT status, closed_at_ledger FROM blend_positions_current
			WHERE address = $1 AND contract = $2 AND asset_id = $3 AND position_type = 'collateral'`,
			goldenExitWallet, goldenFixedPool, goldenUSDC).Scan(&status, &closedAt)
		if err != nil {
			t.Fatalf("query exited row: %v", err)
		}
		if status != "closed" {
			t.Errorf("pre-exit row status = %q after the real all-empty Positions write, want closed (the #63 ghost)", status)
		}
		if closedAt == nil || *closedAt != 63636721 {
			t.Errorf("closed_at_ledger = %v, want 63636721", closedAt)
		}
	})
}

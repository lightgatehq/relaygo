package relay

// Model test for RULE.md (Go side), v2.
//
// A random chain and a random relay history over it, checked after every
// step against a reference model built from RULE.md alone.
//
// Chain: one configured contract per protocol (blend, aquarius, soroswap,
// fxdao), written every ledger; approved and unapproved upgrades; instance
// rewrites with the same build (a feed rewrites its instance every round, so
// a ledger-entry read at the tip says "modified after" the cursor); aquarius
// pools discovered through the router (auto_ratify), deployed on an approved
// or an unknown build, some listed earlier as a token of an existing pool.
//
// History: first start, restart, resync, gap by a non-enforcing image
// (rollback: also while a hold or an exclusion is active), rewind of the
// cursor plus an old image folding forward to exactly the builds marker,
// pinned re-fold, seed and re-seed, approve, readmit (approval + pinned
// re-fold from the exclusion ledger), pin refresh (a discovered pool added
// to, or removed from, aquarius contract_ids), an endpoint that is good,
// down, lagging or partial; half the sequences run on the production schema
// (no raw_ledgers table: bronze close-meta comes from the lake, a
// raw_ledgers lookup fails).
//
// Reference model (RULE.md):
//   R1  every ledger an enforcing run folded for a protocol has, for every
//       contract it folds there, a build in place the list approves;
//   R1s a pinned start never moves a protocol's progress over ledgers that
//       no enforcing run folded;
//   R2  a stored build row the builds marker validates equals the chain's
//       build at that cursor;
//   R2v a stored build row the marker validates belongs to a contract the
//       model knows was verified since the last gap (rewind included): read
//       at a ledger, or carried by an enforcing fold;
//   R3  the seed step exits 0 only if every watched contract is verified;
//   R4  an enforcing start never fails as a whole, except (A7) a run that
//       binds no trust: it stops at a hold or a refusal and commits nothing;
//   X1  a discovered pool on an unapproved build is excluded, never folded
//       and never holds its protocol (the protocol folds on);
//   X2  no gold row of a discovered pool comes from an unapproved build;
//   X3  an exclusion persists across restarts, gaps and approvals until a
//       readmission;
//   X4  an exclusion lifts only after an approval of the build in place and
//       a pinned re-fold from at or before its ledger, and then the pool's
//       rows are present again (T11);
//   P1  a configured (pinned) pool that is excluded holds its own protocol
//       (T12), and only that one.
//
// MODEL_SEQS (default 40) sequences of MODEL_STEPS (default 10) steps from
// MODEL_SEED (default 1).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
	"gopkg.in/yaml.v3"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/contractversions"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

const modelApproved2 = "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2"

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// modelPool is a discovered aquarius pool.
type modelPool struct {
	c        realCase
	deployed int64 // ledger of its creation write and router add_pool event
	listedAt int64 // >0: an existing pool lists its address as a token from this ledger
}

// modelChain is the chain truth.
type modelChain struct {
	tip    int64
	writes map[string][]bindings.ContractBuild // contract -> instance writes, by ledger
	pools  []*modelPool
	// quiet: ledgers at which a configured contract has no storage write (an
	// instance write, an upgrade, can still land there)
	quiet map[string]map[int64]bool
}

func (c *modelChain) at(contract string, l int64) (bindings.ContractBuild, bool) {
	var out bindings.ContractBuild
	ok := false
	for _, w := range c.writes[contract] {
		if w.Ledger <= l {
			out, ok = w, true
		}
	}
	return out, ok
}

// modelEndpoint answers like GetLedgerEntries at the chain tip.
type modelEndpoint struct {
	chain *modelChain
	mode  string // good | down | lagging | partial
	drop  map[string]bool
}

func (m *modelEndpoint) SeedBuilds(_ context.Context, ids []string, ledger int64) (versions.Builds, error) {
	switch m.mode {
	case "down":
		return nil, fmt.Errorf("model rpc down")
	case "lagging":
		return nil, fmt.Errorf("read contract instances: endpoint latest ledger %d is behind ledger %d", ledger-1, ledger)
	}
	out := versions.Builds{}
	for _, id := range ids {
		if m.verified(id, ledger) {
			b, _ := m.chain.at(id, m.chain.tip)
			out[id] = b
		}
	}
	return out, nil
}

// verified is RULE (a): the entry at the tip was last modified at or before
// the ledger, from an endpoint at or past it.
func (m *modelEndpoint) verified(id string, ledger int64) bool {
	if m.mode == "down" || m.mode == "lagging" || (m.mode == "partial" && m.drop[id]) {
		return false
	}
	b, ok := m.chain.at(id, m.chain.tip)
	return ok && b.Ledger <= ledger
}

// prodRepo is bronze on the production schema: close-meta comes from the
// lake (ListRawLedgerBundles works), and there is no raw_ledgers table.
type prodRepo struct{ *fakeBronzeRepo }

func (prodRepo) GetRawLedgerBundle(context.Context, int64) (*db.RawLedgerBundle, error) {
	return nil, errors.New(`ERROR: relation "raw_ledgers" does not exist (SQLSTATE 42P01)`)
}

type modelFailure struct{ rule, msg string }

type modelRun struct {
	t        *testing.T
	rng      *rand.Rand
	e        *e2e
	chain    *modelChain
	prod     bool
	approved map[string]bool // extra builds approved (blend pool and aquarius pool roles)
	pinned   map[string]bool // discovered pools configured in aquarius contract_ids
	trace    []string
	fails    []modelFailure
	started  bool
	// logs: the relay log of the last run (A3, A6)
	logs *bytes.Buffer
	// gapRows: rows the last non-enforcing image wrote past the last verified ledger (A3)
	gapRows int
	// gapNamed: a seed step since the gap named those rows (A3)
	gapNamed bool

	// what the model knows the relay read (RULE: verified since the last gap)
	verified map[string]bool
	// exclusions the model has seen active, and the readmissions allowed
	excludedAt map[string]int64
	readmitOK  map[string]bool

	// qrng draws the v3 extensions (quiet spans, replay modes, starts inside
	// an exclusion) so the v2 op and endpoint streams stay as they were
	qrng *rand.Rand
	// srng draws the share token's upgrades (nil: none)
	srng *rand.Rand
	// runMode of the next enforcing run: "" (serial), "chunked", "nowrite"
	runMode string
	// ahead: the next pinned start skips ledgers past the cursor
	ahead bool
}

// modelShare: the configured aquarius pool's LP share token (cfg
// share_tokens), on an approved share_token build. It is "reads from" (A1:
// its Balance feeds LP positions), so a refusal holds aquarius alone (E2, A2).
var modelShare = func() realCase {
	var h xdr.Hash
	h[0], h[1] = 0xB5, 0x01
	id, err := strkey.Encode(strkey.VersionByteContract, h[:])
	if err != nil {
		panic(err)
	}
	return realCase{protocol: "aquarius", contract: id, build: "07bab30eb93f9d194b079a3f02ba86821ae82b9d4770a38c6b7b8524df9e284f"}
}()

func (m *modelRun) contracts() []realCase {
	out := append(append([]realCase{}, realCases...), modelShare)
	for _, p := range m.chain.pools {
		if p.deployed <= m.chain.tip {
			out = append(out, p.c)
		}
	}
	return out
}

func (m *modelRun) pool(id string) *modelPool {
	for _, p := range m.chain.pools {
		if p.c.contract == id {
			return p
		}
	}
	return nil
}

func (m *modelRun) allow() *contractversions.Allowlist {
	raw, err := os.ReadFile("../contractversions/allowlist.yaml")
	if err != nil {
		m.t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		m.t.Fatal(err)
	}
	protocols := doc["protocols"].(map[string]any)
	add := func(p, build string) {
		protocols[p] = append(protocols[p].([]any), map[string]any{"role": "pool", "hash": build, "evidence": "model approval"})
	}
	add("blend", modelApproved2)
	var extra []string
	for b := range m.approved {
		extra = append(extra, b)
	}
	sort.Strings(extra)
	for _, b := range extra {
		add("blend", b)
		add("aquarius", b)
		protocols["aquarius"] = append(protocols["aquarius"].([]any), map[string]any{"role": "share_token", "hash": b, "evidence": "model approval"})
	}
	out, _ := yaml.Marshal(doc)
	allow, err := contractversions.Parse(out)
	if err != nil {
		m.t.Fatal(err)
	}
	return allow
}

func (m *modelRun) isApproved(c realCase, build string) bool {
	if build == c.build {
		return true
	}
	if c.protocol == "blend" && build == modelApproved2 {
		return true
	}
	return (c.protocol == "blend" || c.protocol == "aquarius") && m.approved[build]
}

func (m *modelRun) fail(rule, format string, args ...any) {
	m.fails = append(m.fails, modelFailure{rule, fmt.Sprintf(format, args...)})
}

func (m *modelRun) log(format string, args ...any) {
	m.trace = append(m.trace, fmt.Sprintf(format, args...))
}

// --- the relay under test ----------------------------------------------

func (m *modelRun) registryConfig() config.RelayRegistryConfig {
	cfg := realRegistryConfig()
	cfg.Aquarius.Discovery.AutoRatify = true
	ids := []string{realCases[1].contract}
	for _, p := range m.chain.pools {
		if m.pinned[p.c.contract] {
			ids = append(ids, p.c.contract)
		}
	}
	cfg.Aquarius.ContractIDs = config.ContractRefs(ids...)
	cfg.Aquarius.ShareTokens = map[string]string{modelShare.contract: realCases[1].contract}
	return cfg
}

// patch wires the model's router events (discoveries) and the token
// listings of existing pools into a registry, as the real scan and state
// would.
func (m *modelRun) patch(r *Registry, cursor int64) {
	reg, ok := r.Get("aquarius")
	if !ok {
		return
	}
	pools := m.chain.pools
	reg.DiscoverContracts = func(meta xdr.LedgerCloseMeta) ([]DiscoveredContract, error) {
		l := int64(meta.LedgerSequence())
		var out []DiscoveredContract
		for _, p := range pools {
			if p.deployed == l {
				out = append(out, DiscoveredContract{ContractID: p.c.contract, Kind: "pool", FactoryID: aquariusRouter, LedgerSeq: l})
			}
		}
		return out, nil
	}
	if reg.RegisterOwnedAssets != nil {
		for _, p := range pools {
			if p.listedAt > 0 && p.listedAt <= cursor && p.deployed > cursor {
				reg.RegisterOwnedAssets(p.c.contract)
			}
		}
	}
}

func (m *modelRun) service(start, end int64, seeder BuildSeeder) *Service {
	t := m.t
	allow := m.allow()
	cfg := m.registryConfig()
	cur, _ := m.e.cursor("main")
	factory := func() (*Registry, error) {
		r, err := NewRegistryWithVersions(cfg, nil, network.TestNetworkPassphrase, allow)
		if err == nil {
			m.patch(r, cur)
		}
		return r, err
	}
	registry, err := factory()
	if err != nil {
		t.Fatal(err)
	}
	store, err := orion.NewWriter(orion.WriterConfig{Pool: m.e.pool, ConfigSchemas: registry.ConfigSchemas()})
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{
		Config: &config.RelayConfig{
			Mode:              "replay",
			NetworkPassphrase: network.TestNetworkPassphrase,
			Replay:            config.RelayReplayConfig{StartLedger: start, EndLedger: end, BatchSize: 2, CheckpointIntervalLedgers: 1 << 30},
			Cursor:            config.RelayCursorConfig{Name: "main", Kind: "event_backfill"},
		},
		Repo:                 &fakeBronzeRepo{bundles: m.e.bundles},
		Registry:             registry,
		Router:               NewRouter(registry),
		Store:                store,
		Metrics:              observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:               &observability.HealthState{},
		Logger:               m.logger(),
		CoverageRefreshEvery: 1 << 40,
		RegistryFactory:      factory,
		BuildSeeder:          seeder,
	}
	if m.prod {
		svc.Repo = prodRepo{&fakeBronzeRepo{bundles: m.e.bundles}}
	}
	switch m.runMode {
	case "chunked":
		svc.Config.Replay.ParallelChunks = 2
	case "nowrite":
		no := false
		svc.Config.Replay.GoldWrites = &no
	}
	return svc
}

// --- observations ---------------------------------------------------------

func (m *modelRun) progress(p string) (int64, bool) {
	if f, ok := m.e.cursor("main:version_hold:" + p); ok {
		return f, true
	}
	c, _ := m.e.cursor("main")
	return c, false
}

func (m *modelRun) snapshot() map[string]int64 {
	out := map[string]int64{}
	for _, c := range realCases {
		out[c.protocol], _ = m.progress(c.protocol)
	}
	return out
}

// exclusion is the contract's active exclusion ledger (0: none).
func (m *modelRun) exclusion(protocol, id string) int64 {
	var l int64
	var removed bool
	err := m.e.pool.QueryRow(context.Background(), `SELECT ledger, removed FROM relay_contract_exclusions
		WHERE protocol = $1 AND contract_id = $2 ORDER BY ledger DESC, removed DESC LIMIT 1`, protocol, id).Scan(&l, &removed)
	if err != nil || removed {
		return 0
	}
	return l
}

func (m *modelRun) healthError(adapter string) string {
	_, msg := m.e.health(adapter)
	return msg
}

func (m *modelRun) poolRows(id string, from, to int64) []int64 {
	rows, err := m.e.pool.Query(context.Background(), `SELECT DISTINCT ledger FROM aquarius_pool_config
		WHERE entity_key LIKE '%'||$1||'%' AND ledger BETWEEN $2 AND $3 ORDER BY 1`, id, from, to)
	if err != nil {
		m.t.Fatal(err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var l int64
		_ = rows.Scan(&l)
		out = append(out, l)
	}
	return out
}

// --- invariants -------------------------------------------------------------

// checkFolded: R1, R1s over what this run folded, X1, X2 for the
// discovered pools.
func (m *modelRun) checkFolded(before map[string]int64, from int64, pinned bool, what string) {
	for _, c := range realCases {
		after, held := m.progress(c.protocol)
		if held && after == before[c.protocol] {
			continue
		}
		lo := before[c.protocol]
		if lo == 0 || (pinned && from-1 < lo) {
			lo = from - 1
		}
		if pinned && from-1 > lo && after > lo && m.ahead {
			// v3: the operator chose to skip (lo, from-1]; E6 judges the
			// trust such a run may bind (checkNoTrust)
			lo = from - 1
		} else if pinned && from-1 > lo && after > lo {
			top := min(from-1, after)
			m.fail("R1s", "%s: %s progress moved from %d to %d, over (%d, %d] that no enforcing run folded", what, c.protocol, lo, after, lo, top)
			lo = from - 1
		}
		for l := lo + 1; l <= after; l++ {
			// A4: with two instance writes in one ledger, every one must be
			// approved (not only the last)
			for _, w := range m.chain.writes[c.contract] {
				if w.Ledger == l && !m.isApproved(c, w.Executable) {
					if last, _ := m.chain.at(c.contract, l); m.isApproved(c, last.Executable) {
						m.fail("A4", "%s: %s folded ledger %d, where an instance write put unapproved build %s before the approved %s", what, c.protocol, l, short(w.Executable), short(last.Executable))
					}
				}
			}
			if m.chain.quiet[c.contract][l] {
				continue // no dependent write: RULE binds the check to the first one
			}
			b, ok := m.chain.at(c.contract, l)
			if !ok || !m.isApproved(c, b.Executable) {
				m.fail("R1", "%s: %s folded ledger %d under build %s (written at %d), which the list does not approve", what, c.protocol, l, short(b.Executable), b.Ledger)
				break
			}
		}
		if c.protocol == "aquarius" {
			// R1t (E2, A1): the configured share token is "reads from"; aquarius
			// never folds a ledger with it on an unapproved build (it holds)
			for l := lo + 1; l <= after; l++ {
				if b, _ := m.chain.at(modelShare.contract, l); !m.isApproved(modelShare, b.Executable) {
					m.fail("R1t", "%s: aquarius folded ledger %d with its configured share token %s on build %s (written at %d)", what, l, modelShare.contract[:8], short(b.Executable), b.Ledger)
					break
				}
			}
			if excl := m.exclusion("aquarius", modelShare.contract); excl > 0 {
				m.fail("R1t", "%s: the configured share token %s is excluded at %d (E2: it holds)", what, modelShare.contract[:8], excl)
			}
		} else if strings.Contains(m.healthError(c.protocol), modelShare.contract) {
			// A2: the share token's hold stops aquarius only
			m.fail("A2", "%s: %s is held by the aquarius share token: %s", what, c.protocol, firstLine(m.healthError(c.protocol)))
		}
		if c.protocol != "aquarius" || m.runMode == "nowrite" {
			continue // (a no-write run records no exclusion and writes no row: X1, X2 judge gold)
		}
		// discovered pools of aquarius over the same range
		for _, p := range m.chain.pools {
			if p.deployed > after {
				continue
			}
			excl := m.exclusion("aquarius", p.c.contract)
			for l := max(lo+1, p.deployed); l <= after; l++ {
				b, _ := m.chain.at(p.c.contract, l)
				if m.isApproved(p.c, b.Executable) {
					continue
				}
				if m.pinned[p.c.contract] && excl > 0 {
					// excluded and configured: P1 (T12) judges it
				} else if m.pinned[p.c.contract] {
					m.fail("R1", "%s: aquarius folded configured pool %s at %d under build %s", what, p.c.contract[:8], l, short(b.Executable))
				} else if excl == 0 || excl > l {
					m.fail("X1", "%s: discovered pool %s on unapproved build %s at %d is not excluded from %d (exclusion ledger %d)", what, p.c.contract[:8], short(b.Executable), l, l, excl)
				}
				break
			}
			// X2: no gold row from an unapproved build
			for _, l := range m.poolRows(p.c.contract, p.deployed, after) {
				if b, _ := m.chain.at(p.c.contract, l); !m.isApproved(p.c, b.Executable) {
					m.fail("X2", "%s: gold row of discovered pool %s at %d under unapproved build %s", what, p.c.contract[:8], l, short(b.Executable))
					break
				}
			}
		}
		// X1: a discovered pool never holds its protocol
		if held {
			msg := m.healthError("aquarius")
			for _, p := range m.chain.pools {
				if !m.pinned[p.c.contract] && strings.Contains(msg, p.c.contract) {
					m.fail("X1", "%s: aquarius is held by discovered pool %s: %s", what, p.c.contract[:8], firstLine(msg))
				}
			}
		}
	}
}

// checkExclusions: X3, X4, P1.
func (m *modelRun) checkExclusions(what string) {
	for _, p := range m.chain.pools {
		id := p.c.contract
		excl := m.exclusion("aquarius", id)
		seen, had := m.excludedAt[id]
		switch {
		case excl > 0:
			if !had {
				m.log("%s: observed exclusion of %s at %d", what, id[:8], excl)
			}
			// While a pool stays excluded, a re-fold that starts inside the
			// exclusion records it again at its own start; the pool's rows
			// still stop at the FIRST ledger, so that is the ledger a
			// readmitting re-fold has to start from.
			if !had || excl < seen {
				m.excludedAt[id] = excl
			}
		case had && !m.readmitOK[id]:
			m.fail("X3", "%s: exclusion of %s (ledger %d) lifted without an approval and a pinned re-fold from at or before it", what, id[:8], seen)
			delete(m.excludedAt, id)
		case had && m.readmitOK[id]:
			// A5 (E5): only a load ends an exclusion; a live readmission
			// (approval plus a pinned re-fold) does not
			m.fail("A5", "%s: exclusion of %s (ledger %d) lifted by a live readmission (v3: only a load ends it)", what, id[:8], seen)
			// X4 (T11): readmitted, so its rows are back from the exclusion ledger on
			// (v3: observer fix 4 undone, as the review asked: a readmitting
			// re-fold folds the pool from its exclusion ledger, so its rows are
			// in [seen, after]; "any row through after" hid starts inside an
			// exclusion)
			if after, _ := m.progress("aquarius"); after >= seen {
				if rows := m.poolRows(id, seen, after); len(rows) == 0 {
					m.fail("X4", "%s: %s readmitted, but gold has no row of it in [%d, %d] (excluded at %d)", what, id[:8], seen, after, seen)
				}
			}
			m.log("%s: %s readmitted (excluded at %d)", what, id[:8], seen)
			delete(m.excludedAt, id)
			delete(m.readmitOK, id)
		}
		// P1 (T12): a configured pool that is excluded holds aquarius alone
		if m.pinned[id] && excl > 0 {
			if _, held := m.e.cursor("main:version_hold:aquarius"); !held {
				m.fail("P1", "%s: configured pool %s is excluded (ledger %d) and aquarius is not held", what, id[:8], excl)
			}
		}
	}
}

// checkTrust: R2 and R2v, per protocol, as of the cursor it folds on and
// that cursor's builds marker.
func (m *modelRun) checkTrust(what string) {
	for _, c := range m.contracts() {
		cursor := "main"
		if _, held := m.e.cursor("main:version_hold:" + c.protocol); held {
			cursor = "main:version_hold:" + c.protocol
		}
		cur, ok := m.e.cursor(cursor)
		if !ok {
			continue
		}
		marker, mok := m.e.cursor(cursor + ":contract_builds")
		if !mok || !m.markerBound(cursor, marker, cur) {
			continue
		}
		var exec string
		var removed bool
		if err := m.e.pool.QueryRow(context.Background(), `SELECT coalesce(executable,''), removed FROM relay_contract_builds
			WHERE protocol = $1 AND contract_id = $2 AND ledger <= $3 ORDER BY ledger DESC, removed DESC LIMIT 1`, c.protocol, c.contract, cur).Scan(&exec, &removed); err != nil || removed {
			continue
		}
		if excl := m.exclusion(c.protocol, c.contract); excl > 0 && excl <= cur {
			continue // excluded: its build is not used while it stays excluded
		}
		truth, _ := m.chain.at(c.contract, cur)
		if truth.Executable != exec {
			m.fail("R2", "%s: stored build of %s/%s at %s=%d is %s, the chain has %s (written at %d), and the marker (%d) trusts it",
				what, c.protocol, c.contract[:8], cursor, cur, short(exec), short(truth.Executable), truth.Ledger, marker)
		} else if cursor == "main" && !m.verified[c.contract] {
			m.fail("R2v", "%s: stored build of %s/%s is trusted at %d although nothing verified it since the last gap", what, c.protocol, c.contract[:8], cur)
		}
	}
}

// markerBound: does the builds marker validate the stored rows at the
// cursor? With a generation (the cursor row's xmin, bound_generation) both
// must match; without the column (the heads) the ledger alone decides.
func (m *modelRun) markerBound(cursor string, marker, cur int64) bool {
	var hasCol bool
	_ = m.e.pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name='cursors' AND column_name='bound_generation')`).Scan(&hasCol)
	if !hasCol {
		return marker >= cur
	}
	var bound bool
	_ = m.e.pool.QueryRow(context.Background(), `SELECT coalesce(mk.bound_generation = c.xmin::text AND mk.ledger = c.ledger, false)
		FROM cursors mk JOIN cursors c ON c.name = $2 WHERE mk.name = $1`, cursor+":contract_builds", cursor).Scan(&bound)
	return bound
}

func short(h string) string {
	if len(h) > 8 {
		return h[:8]
	}
	return h
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

// --- the model's knowledge of what was read --------------------------------

// noteFolded: an enforcing fold of a contract's instance write reads it.
func (m *modelRun) noteFolded(before map[string]int64, from int64) {
	for _, c := range m.contracts() {
		after, _ := m.progress(c.protocol)
		lo := before[c.protocol]
		if from > 0 {
			lo = from - 1
		}
		for _, w := range m.chain.writes[c.contract] {
			if w.Ledger > lo && w.Ledger <= after {
				m.verified[c.contract] = true
			}
		}
	}
}

// noteRead: a read at ledger through the endpoint (a start after a gap, a
// seed step, a pinned start's seeding).
func (m *modelRun) noteRead(ep *modelEndpoint, ledger int64) {
	for _, c := range m.contracts() {
		if !m.verified[c.contract] && ep.verified(c.contract, ledger) {
			m.verified[c.contract] = true
		}
	}
}

// noteSeededInRun: a contract with no trusted build is read through the
// endpoint at the ledger of its first write in the run (read (a)); a
// protocol that folded on past such a write read it there.
func (m *modelRun) noteSeededInRun(ep *modelEndpoint, before map[string]int64, from int64) {
	for _, c := range m.contracts() {
		after, _ := m.progress(c.protocol)
		lo := before[c.protocol]
		if from > 0 {
			lo = from - 1
		}
		for l := lo + 1; l <= after && !m.verified[c.contract]; l++ {
			if ep.verified(c.contract, l) {
				m.verified[c.contract] = true
			}
		}
	}
}

func (m *modelRun) unverifyAll() {
	for k := range m.verified {
		m.verified[k] = false
	}
}

// --- steps ------------------------------------------------------------------

func (m *modelRun) endpoint() *modelEndpoint {
	ep := &modelEndpoint{chain: m.chain, mode: "good"}
	switch r := m.rng.Intn(10); {
	case r == 0:
		ep.mode = "down"
	case r == 1:
		ep.mode = "lagging"
	case r == 2:
		ep.mode = "partial"
		ep.drop = map[string]bool{}
		for _, c := range m.contracts() {
			if m.rng.Intn(2) == 0 {
				ep.drop[c.contract] = true
			}
		}
	}
	return ep
}

// enforce runs the enforcing image to the chain tip (start > 0: pinned).
func (m *modelRun) enforce(what string, start int64, ep *modelEndpoint, afterGap bool) {
	before := m.snapshot()
	cur, _ := m.e.cursor("main")
	// a start whose marker does not validate the stored rows reads them again
	marker, mok := m.e.cursor("main:contract_builds")
	unbound := cur > 0 && (!mok || !m.markerBound("main", marker, cur))
	// a contract with no stored build at the resume point is read at it
	// even when the marker is bound
	var missing []string
	if cur > 0 && start == 0 {
		for _, c := range m.contracts() {
			var n int
			_ = m.e.pool.QueryRow(context.Background(), `SELECT count(*) FROM (SELECT DISTINCT ON (entity_key) removed FROM relay_contract_builds
				WHERE protocol = $1 AND contract_id = $2 AND ledger <= $3 ORDER BY entity_key, ledger DESC, removed DESC) x WHERE NOT removed`, c.protocol, c.contract, cur).Scan(&n)
			if n == 0 {
				missing = append(missing, c.contract)
			}
		}
	}
	from, o := start, start
	if !m.started {
		o, from = 10, 10
	}
	svc := m.service(o, m.chain.tip, ep)
	rowsBefore := m.poolRowsAll()
	trustBefore := m.e.e6TrustState()
	ctx, cancel := context.WithCancel(context.Background())
	err := svc.Run(ctx)
	cancel()
	m.log("%s (start=%d end=%d rpc=%s) cursor %d -> %v  err=%v", what, o, m.chain.tip, ep.mode, cur, m.snapshot(), err)
	if err != nil && m.runMode == "chunked" && strings.Contains(err.Error(), "main cursor not reconciled") {
		// a chunked re-fold that holds or excludes is refused by design (it
		// asks for a serial re-fold); the main cursor must not move
		if now, _ := m.e.cursor("main"); now != cur {
			m.fail("R4c", "%s: a chunked re-fold refused (%s) but moved the main cursor %d -> %d", what, firstLine(err.Error()), cur, now)
		}
		m.checkTrust(what)
		return
	}
	if err != nil && (m.runMode != "" || m.ahead) && (errors.Is(err, orion.ErrBindsNoTrust) || errors.As(err, new(*versions.RefusedError))) {
		// A7: a run that binds no trust (chunked, no gold, skipping past the
		// cursor) stops at a hold or a refusal, and commits nothing.
		if now, _ := m.e.cursor("main"); now != cur {
			m.fail("A7", "%s: a no-trust run stopped (%s) but moved the main cursor %d -> %d", what, firstLine(err.Error()), cur, now)
		}
		if after := m.e.e6TrustState(); after != trustBefore {
			m.fail("A7", "%s: a no-trust run stopped (%s) but wrote trust:\nbefore %s\nafter  %s", what, firstLine(err.Error()), trustBefore, after)
		}
		if after := m.poolRowsAll(); !reflect.DeepEqual(after, rowsBefore) {
			m.fail("A7", "%s: a no-trust run stopped (%s) but changed gold rows", what, firstLine(err.Error()))
		}
		return
	}
	if err != nil {
		m.fail("R4", "%s: the enforcing start failed as a whole (rpc=%s prod=%v): %s", what, ep.mode, m.prod, firstLine(err.Error()))
		return
	}
	if start > 0 {
		// a pinned start verifies its own builds: read at its start, or carried
		m.unverifyAll()
		m.noteRead(ep, start)
	} else if afterGap || unbound {
		m.noteRead(ep, cur)
	} else {
		for _, id := range missing {
			if !m.verified[id] && ep.verified(id, cur) {
				m.verified[id] = true
			}
		}
	}
	// A2: a held protocol's age stays visible to the API: its health row is
	// not healthy and its last synced ledger is where it holds
	for _, c := range realCases {
		hc, held := m.e.cursor("main:version_hold:" + c.protocol)
		if !held {
			continue
		}
		var status string
		var synced int64
		if err := m.e.pool.QueryRow(context.Background(), `SELECT status, coalesce(last_sync_ledger, 0) FROM adapter_health WHERE adapter_id = $1`, c.protocol).Scan(&status, &synced); err != nil {
			m.fail("A2", "%s: %s holds at %d with no health row", what, c.protocol, hc)
		} else if status == "healthy" || (synced != hc && synced != hc+1) {
			// (the health row names the refused ledger, frontier+1, by design:
			// version_hold.go overran)
			m.fail("A2", "%s: %s holds at %d but its health reads %s at %d", what, c.protocol, hc, status, synced)
		}
	}
	// A6: an unbound marker with the RPC down holds (no fold of unverified
	// trust) and the run ends by saying the next start needs a seed
	if start == 0 && unbound && ep.mode == "down" && m.runMode == "" {
		seedHint := false
		for _, l := range m.logTail(3) {
			if strings.Contains(l, "seed") {
				seedHint = true
			}
		}
		if !seedHint {
			m.fail("A6", "%s: unbound marker at %d, rpc down: the run does not end by naming the seed step (last: %s)", what, cur, strings.Join(m.logTail(1), ""))
		}
	}
	// A3: rows a non-enforcing image wrote between the last verified ledger
	// and the cursor are kept (never deleted) and named as unverified
	if afterGap && m.gapRows > 0 {
		var n int
		_ = m.e.pool.QueryRow(context.Background(), `SELECT count(*) FROM aquarius_pool_config WHERE entity_key LIKE 'gap:%'`).Scan(&n)
		if n < m.gapRows {
			m.fail("A3", "%s: %d row(s) the old image wrote were deleted (%d left)", what, m.gapRows, n)
		}
		// named and counted, by this start or by a seed step since the gap
		if !m.gapNamed && !m.namesGapRows() {
			m.fail("A3", "%s: %d row(s) written by a non-enforcing image after the last verified ledger are not reported unverified (rows=%d)", what, m.gapRows, m.gapRows)
		}
		m.gapRows, m.gapNamed = 0, false
	}
	m.noteFolded(before, from)
	m.noteSeededInRun(ep, before, from)
	m.started = true
	m.checkFolded(before, from, start > 0 && o == start && cur > 0, what)
	m.checkTrust(what)
	m.checkNoTrust(what, cur)
	m.checkStanding(svc, rowsBefore, what)
	m.checkExclusions(what)
}

// checkStanding: X5. While a pool's exclusion stands on record (no
// readmission), the running fold excludes it and gold has no row of it after
// the FIRST exclusion ledger: an approval alone, or a pinned start inside the
// exclusion, does not bring it back (T11).
// checkNoTrust: E6. A run that writes no gold, runs in chunks, or skips
// ledgers past the cursor binds no trust: the builds marker it leaves is not
// bound to the cursor it wrote.
func (m *modelRun) checkNoTrust(what string, cur int64) {
	if m.runMode == "" && !m.ahead {
		return
	}
	now, ok := m.e.cursor("main")
	if !ok || now == cur {
		return
	}
	if marker, mok := m.e.cursor("main:contract_builds"); mok && m.markerBound("main", marker, now) {
		m.fail("E6", "%s: a %s run moved the cursor %d -> %d and bound the builds marker there", what, map[bool]string{true: "skipping", false: m.runMode}[m.ahead], cur, now)
	}
}

func has64(list []int64, v int64) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func (m *modelRun) poolRowsAll() map[string][]int64 {
	out := map[string][]int64{}
	for _, p := range m.chain.pools {
		out[p.c.contract] = m.poolRows(p.c.contract, 0, 1<<40)
	}
	return out
}

func (m *modelRun) checkStanding(svc *Service, rowsBefore map[string][]int64, what string) {
	a, _ := svc.Registry.Get("aquarius")
	after, held := m.progress("aquarius")
	for _, p := range m.chain.pools {
		id := p.c.contract
		excl := m.exclusion("aquarius", id)
		if excl == 0 {
			continue
		}
		first := excl
		if seen, had := m.excludedAt[id]; had && seen < first {
			first = seen
		}
		// only rows this run wrote: a re-fold does not delete the rows an
		// earlier run wrote past a ledger it now excludes the pool from
		var fresh []int64
		for _, l := range m.poolRows(id, first+1, after) {
			if !has64(rowsBefore[id], l) {
				fresh = append(fresh, l)
			}
		}
		if len(fresh) > 0 {
			m.fail("X5", "%s: pool %s excluded since %d (on record at %d) got gold rows %v after it in this run", what, id[:8], first, excl, fresh)
		}
		if a != nil && a.priorState != nil && !held && a.hold == nil {
			if _, out := a.priorState.Excluded[id]; !out {
				m.fail("X5", "%s: pool %s's exclusion stands on record (ledger %d) but the running fold does not exclude it", what, id[:8], excl)
			}
		}
	}
}

// gap: a non-enforcing image folds to `to`: the cursor moves, the builds
// marker does not, holds and exclusions are not honoured, health reads
// healthy.
func (m *modelRun) gap(what string, to int64) {
	cur, _ := m.e.cursor("main")
	if to <= cur {
		to = cur + 1
	}
	m.e.exec(`UPDATE cursors SET ledger = $1, updated_at = now() WHERE name = 'main'`, to)
	m.e.exec(`TRUNCATE relay_fold_checkpoints`)
	m.e.exec(`UPDATE adapter_health SET status = 'healthy', error = NULL, last_sync_ledger = $1`, to)
	m.oldImageDiscovers(cur, to)
	m.unverifyAll()
	// A3: the old image writes gold rows for the configured aquarius pool
	for l := cur + 1; l <= to; l++ {
		m.e.exec(`INSERT INTO aquarius_pool_config (entity_key, ledger, payload) VALUES ($1, $2, '{}')`,
			fmt.Sprintf("gap:%s:%d", realCases[1].contract, l), l)
		m.gapRows++
	}
	m.log("%s: non-enforcing image %d -> %d (%d gold rows)", what, cur, to, to-cur)
}

// rewind: the cursor is rewound (a dump restore or an operator rewind for a
// re-fold) and a non-enforcing image folds forward to exactly the builds
// marker: ledger equality, but the cursor was written by another image.
func (m *modelRun) rewind(what string) bool {
	cur, _ := m.e.cursor("main")
	marker, ok := m.e.cursor("main:contract_builds")
	if !ok || marker != cur || cur <= 11 {
		return false
	}
	back := max(int64(11), cur-1-int64(m.rng.Intn(4)))
	m.e.exec(`UPDATE cursors SET ledger = $1, updated_at = now() WHERE name = 'main'`, back)
	m.e.exec(`UPDATE cursors SET ledger = $1, updated_at = now() WHERE name = 'main'`, marker)
	m.e.exec(`TRUNCATE relay_fold_checkpoints`)
	m.e.exec(`UPDATE adapter_health SET status = 'healthy', error = NULL, last_sync_ledger = $1`, marker)
	m.oldImageDiscovers(back, marker)
	m.unverifyAll()
	m.log("%s: cursor rewound %d -> %d, old image folds forward to %d (= the builds marker)", what, cur, back, marker)
	return true
}

// oldImageDiscovers: the old image scans the router too and records the
// pools deployed in its range (pending ratification).
func (m *modelRun) oldImageDiscovers(from, to int64) {
	for _, p := range m.chain.pools {
		if p.deployed > from && p.deployed <= to {
			m.e.exec(`INSERT INTO discovered_contracts (contract_id, protocol, kind, first_seen_ledger, last_seen_ledger, live, metadata, updated_at)
				VALUES ($1, 'aquarius', 'pool', $2, $2, false, jsonb_build_object('factory_id', $3::text), now()) ON CONFLICT (contract_id) DO NOTHING`,
				p.c.contract, p.deployed, aquariusRouter)
		}
	}
}

func (m *modelRun) seed(what string, ep *modelEndpoint) {
	cur, _ := m.e.cursor("main")
	reports, err := m.service(0, m.chain.tip, ep).SeedContractBuilds(context.Background())
	var outcome error
	if err == nil {
		_, outcome = SeedStepOutcome(reports)
	}
	var unverified []string
	for _, c := range m.contracts() {
		if !ep.verified(c.contract, cur) {
			unverified = append(unverified, c.protocol+"/"+c.contract[:6])
		}
	}
	pass := err == nil && outcome == nil
	m.log("%s at %d (rpc=%s): err=%v outcome=%v; model unverified=%v", what, cur, ep.mode, err, outcome, unverified)
	if pass && len(unverified) > 0 {
		m.fail("R3", "%s: seed step passed (exit 0) at %d with unverified contracts %v (rpc=%s)", what, cur, unverified, ep.mode)
	}
	// A3: a seed that binds the marker over the old image's rows names them
	if m.gapRows > 0 && m.namesGapRows() {
		m.gapNamed = true
	}
	m.noteRead(ep, cur)
	m.checkTrust(what)
}

// namesGapRows: the last run's log names at least the rows the old image
// wrote as unverified (the aquarius report also counts any other row past
// the last verified ledger).
func (m *modelRun) namesGapRows() bool {
	if m.logs == nil {
		return false
	}
	const tag = "unverified: protocol=aquarius rows="
	for _, l := range strings.Split(m.logs.String(), "\n") {
		var rows int
		if i := strings.Index(l, tag); i >= 0 {
			if _, err := fmt.Sscanf(l[i+len(tag):], "%d", &rows); err == nil && rows >= m.gapRows {
				return true
			}
		}
	}
	return false
}

// --- the chain ------------------------------------------------------------

func modelPoolCase(n int) realCase {
	var h xdr.Hash
	h[0], h[1] = 0xA0, byte(n)
	id, err := strkey.Encode(strkey.VersionByteContract, h[:])
	if err != nil {
		panic(err)
	}
	return realCase{protocol: "aquarius", contract: id, build: realCases[1].build}
}

func (m *modelRun) advance(n int) {
	for i := 0; i < n; i++ {
		m.chain.tip++
		l := m.chain.tip
		// a new aquarius pool through the router
		if len(m.chain.pools) < 3 && m.rng.Intn(100) < 8 {
			p := &modelPool{c: modelPoolCase(len(m.chain.pools)), deployed: l}
			build := p.c.build
			if m.rng.Intn(10) < 4 {
				build = buildUnknown
			}
			if m.rng.Intn(5) == 0 && l > 12 {
				p.listedAt = l - 1 - int64(m.rng.Intn(2))
			}
			m.chain.pools = append(m.chain.pools, p)
			m.chain.writes[p.c.contract] = []bindings.ContractBuild{{Executable: build, Ledger: l}}
			m.log("chain %d: aquarius pool %s deployed on %s (listed as a token from %d)", l, p.c.contract[:8], short(build), p.listedAt)
		}
		// the share token draws from its own stream (older seeds keep their chain)
		if m.srng != nil && m.srng.Intn(100) < 3 {
			m.chain.writes[modelShare.contract] = append(m.chain.writes[modelShare.contract], bindings.ContractBuild{Executable: buildUnknown, Ledger: l})
			m.log("chain %d: aquarius share token %s unapproved upgrade", l, modelShare.contract[:6])
		}
		// A4: two instance writes of one configured contract in one ledger, an
		// unapproved build then the build back (the ledger ends approved)
		if m.srng != nil && m.srng.Intn(100) < 2 {
			c := realCases[m.srng.Intn(len(realCases))]
			prev, _ := m.chain.at(c.contract, l)
			m.chain.writes[c.contract] = append(m.chain.writes[c.contract],
				bindings.ContractBuild{Executable: buildUnknown, Ledger: l}, bindings.ContractBuild{Executable: prev.Executable, Ledger: l})
			m.log("chain %d: %s %s two instance writes in one ledger: %s then %s", l, c.protocol, c.contract[:6], short(buildUnknown), short(prev.Executable))
		}
		for _, c := range m.contracts() {
			if c.contract == modelShare.contract {
				continue
			}
			if m.pool(c.contract) != nil && m.pool(c.contract).deployed == l {
				continue
			}
			r := m.rng.Intn(100)
			prev, _ := m.chain.at(c.contract, l)
			switch {
			case r < 4:
				m.chain.writes[c.contract] = append(m.chain.writes[c.contract], bindings.ContractBuild{Executable: buildUnknown, Ledger: l})
				m.log("chain %d: %s %s unapproved upgrade", l, c.protocol, c.contract[:6])
			case r < 8 && c.protocol == "blend":
				m.chain.writes[c.contract] = append(m.chain.writes[c.contract], bindings.ContractBuild{Executable: modelApproved2, Ledger: l})
				m.log("chain %d: blend approved upgrade", l)
			case r < 25:
				m.chain.writes[c.contract] = append(m.chain.writes[c.contract], bindings.ContractBuild{Executable: prev.Executable, Ledger: l})
			}
		}
	}
}

func (m *modelRun) script(max int64) ledgerScript {
	s := ledgerScript{}
	all := append(append([]realCase{}, realCases...), modelShare)
	for _, p := range m.chain.pools {
		all = append(all, p.c)
	}
	for seq := int64(10); seq <= max; seq++ {
		var w []ledgerChange
		for _, c := range all {
			p := m.pool(c.contract)
			if p != nil && p.deployed > seq {
				continue
			}
			for _, iw := range m.chain.writes[c.contract] {
				if iw.Ledger == seq {
					created := seq == 10 || (p != nil && p.deployed == seq)
					w = append(w, ledgerChange{entry: instanceEntry(m.t, c.hash(m.t), iw.Executable), created: created})
				}
			}
			if m.chain.quiet[c.contract][seq] {
				continue
			}
			w = append(w, c.write(m.t))
		}
		s[seq] = map[string][]ledgerChange{"all": w}
	}
	return s
}

// --- one sequence -----------------------------------------------------------

func runModelSequence(t *testing.T, seed int64, steps int) []modelFailure {
	rng := rand.New(rand.NewSource(seed))
	chain := &modelChain{tip: 10, writes: map[string][]bindings.ContractBuild{}}
	for _, c := range append(append([]realCase{}, realCases...), modelShare) {
		chain.writes[c.contract] = []bindings.ContractBuild{{Executable: c.build, Ledger: 10}}
	}
	m := &modelRun{t: t, rng: rng, chain: chain, approved: map[string]bool{}, pinned: map[string]bool{},
		verified: map[string]bool{}, excludedAt: map[string]int64{}, readmitOK: map[string]bool{}}
	m.prod = rng.Intn(2) == 0
	adv := make([]int, steps+1)
	total := 0
	for i := range adv {
		adv[i] = 2 + rng.Intn(4)
		total += adv[i]
	}
	full := &modelRun{t: t, rng: rand.New(rand.NewSource(seed ^ 0x5eed)), chain: chain}
	if os.Getenv("MODEL_NOSHARE") == "" {
		full.srng = rand.New(rand.NewSource(seed ^ 0x5a7e))
	}
	full.advance(total + 2*steps + 2)
	m.trace = append(m.trace, fmt.Sprintf("prod schema (no raw_ledgers) = %v", m.prod))
	m.trace = append(m.trace, full.trace...)
	maxL := chain.tip
	// v3: quiet spans of the configured contracts (no storage writes for 3-7
	// ledgers; upgrades still land), drawn from their own stream
	m.qrng = rand.New(rand.NewSource(seed ^ 0x9017))
	chain.quiet = map[string]map[int64]bool{}
	for _, c := range realCases {
		chain.quiet[c.contract] = map[int64]bool{}
		for l := int64(12); l <= maxL; l++ {
			if m.qrng.Intn(100) < 6 {
				n := int64(3 + m.qrng.Intn(5))
				for q := l; q < l+n && q <= maxL; q++ {
					chain.quiet[c.contract][q] = true
				}
				m.trace = append(m.trace, fmt.Sprintf("chain %d..%d: %s %s quiet (no storage writes)", l, min(l+n-1, maxL), c.protocol, c.contract[:6]))
				l += n
			}
		}
	}
	chain.tip = 10
	m.e = &e2e{t: t, pool: newE2EPool(t), bundles: bundlesFor(t, 10, maxL, m.script(maxL))}
	for _, c := range realCases {
		m.verified[c.contract] = true
	}
	m.verified[modelShare.contract] = true

	chain.tip += int64(adv[0])
	m.enforce("first start", 0, &modelEndpoint{chain: chain, mode: "good"}, false)
	ops := []string{"restart", "restart", "resync", "gap", "gap", "rewind", "pinned", "seed", "reseed", "approve", "readmit", "pin", "unpin"}
	for i := 1; i <= steps; i++ {
		chain.tip = min(maxL, chain.tip+int64(adv[i]))
		op := ops[rng.Intn(len(ops))]
		what := fmt.Sprintf("step %d %s", i, op)
		switch op {
		case "restart":
			m.enforce(what, 0, m.endpoint(), false)
		case "resync":
			m.e.exec(`TRUNCATE relay_fold_checkpoints`)
			m.enforce(what, 0, m.endpoint(), false)
		case "gap":
			m.gap(what, chain.tip-int64(rng.Intn(4)))
			chain.tip = min(maxL, chain.tip+2)
			if rng.Intn(2) == 0 {
				m.seed(what+" then seed", m.endpoint())
			}
			m.enforce(what+" then re-enforce", 0, m.endpoint(), true)
		case "rewind":
			if m.rewind(what) {
				m.enforce(what+" then re-enforce", 0, m.endpoint(), true)
			} else {
				m.enforce(what+" (no-op) restart", 0, m.endpoint(), false)
			}
		case "pinned":
			cur, _ := m.e.cursor("main")
			s := max(11, cur+1-int64(rng.Intn(3)))
			// v3: a third of the pinned starts land inside a standing
			// exclusion (after its first ledger), half of those after an
			// approval of the excluded build
			var inside []string
			for id, l := range m.excludedAt {
				if l+1 <= cur+1 {
					inside = append(inside, id)
				}
			}
			sort.Strings(inside)
			if len(inside) > 0 && m.qrng.Intn(3) == 0 {
				id := inside[m.qrng.Intn(len(inside))]
				l := m.excludedAt[id]
				s = l + 1 + int64(m.qrng.Intn(int(cur+1-l)))
				if m.qrng.Intn(2) == 0 {
					m.approved[buildUnknown] = true
					m.log("%s: release approves %s", what, short(buildUnknown))
				}
				what += fmt.Sprintf(" inside the exclusion of %s (since %d)", id[:8], l)
			} else if m.qrng.Intn(4) == 0 && cur+3 < chain.tip {
				// v3: an operator re-fold from a later ledger: the start skips
				// (cur, s), so an upgrade there is never folded (the reviewer's
				// skipped-upgrade case)
				s = cur + 2 + int64(m.qrng.Intn(2))
				what += " (ahead)"
				m.ahead = true
			}
			// v3: replay modes: serial, chunked (2 workers), or no gold writes
			switch r := m.qrng.Intn(3); {
			case r == 1 && chain.tip-s >= 3:
				m.runMode = "chunked"
			case r == 2:
				m.runMode = "nowrite"
			}
			if m.runMode != "" {
				what += " (" + m.runMode + ")"
			}
			m.enforce(fmt.Sprintf("%s from %d", what, s), s, m.endpoint(), false)
			m.runMode, m.ahead = "", false
		case "seed":
			m.seed(what, m.endpoint())
		case "reseed":
			ep := m.endpoint()
			m.seed(what+" #1", ep)
			m.seed(what+" #2", ep)
		case "approve":
			m.approved[buildUnknown] = true
			m.log("%s: release approves %s for the blend and aquarius pool roles", what, short(buildUnknown))
			m.enforce(what+" then start", 0, m.endpoint(), false)
		case "readmit":
			// readmission: the build approved, then a pinned re-fold from at
			// or before the earliest exclusion ledger
			var lo int64
			for id, l := range m.excludedAt {
				if lo == 0 || l < lo {
					lo = l
				}
				m.readmitOK[id] = true
			}
			m.approved[buildUnknown] = true
			if lo == 0 {
				m.enforce(what+" (nothing excluded) restart", 0, m.endpoint(), false)
				break
			}
			m.log("%s: approve %s and re-fold from %d", what, short(buildUnknown), lo)
			pending := map[string]int64{}
			for id, l := range m.excludedAt {
				pending[id] = l
			}
			rep := m.endpoint()
			m.enforce(fmt.Sprintf("%s pinned from %d", what, lo), lo, rep, false)
			// X4l (the pre-v3 readmission liveness check) is retired: v3 A5
			// says only a load ends an exclusion, which A5 above checks.
			_ = pending
		case "pin", "unpin":
			var cand []*modelPool
			for _, p := range chain.pools {
				if p.deployed <= chain.tip && m.pinned[p.c.contract] == (op == "unpin") {
					cand = append(cand, p)
				}
			}
			if len(cand) == 0 {
				m.enforce(what+" (no pool) restart", 0, m.endpoint(), false)
				break
			}
			p := cand[rng.Intn(len(cand))]
			m.pinned[p.c.contract] = op == "pin"
			m.log("%s: aquarius contract_ids %s %s", what, map[bool]string{true: "adds", false: "drops"}[op == "pin"], p.c.contract[:8])
			m.enforce(what+" then start", 0, m.endpoint(), false)
		}
	}
	if len(m.fails) > 0 {
		t.Logf("seed %d trace:\n  %s", seed, strings.Join(m.trace, "\n  "))
	}
	return m.fails
}

func TestZZModelEnforcementRule(t *testing.T) {
	saved := seedRetryDelays
	seedRetryDelays = []time.Duration{0, 0}
	t.Cleanup(func() { seedRetryDelays = saved })
	seqs := envInt("MODEL_SEQS", 40)
	steps := envInt("MODEL_STEPS", 10)
	base := int64(envInt("MODEL_SEED", 1))
	byRule := map[string]int{}
	first := map[string]string{}
	failedSeqs := 0
	for i := 0; i < seqs; i++ {
		seed := base + int64(i)
		var fails []modelFailure
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			fails = runModelSequence(t, seed, steps)
			for _, f := range fails {
				t.Errorf("%s: %s", f.rule, f.msg)
			}
		})
		if len(fails) > 0 {
			failedSeqs++
		}
		for _, f := range fails {
			byRule[f.rule]++
			if _, ok := first[f.rule]; !ok {
				first[f.rule] = fmt.Sprintf("seed %d: %s", seed, f.msg)
			}
		}
	}
	var rules []string
	for r := range byRule {
		rules = append(rules, r)
	}
	sort.Strings(rules)
	t.Logf("MODEL SUMMARY: %d sequences x %d steps from seed %d; %d sequences failed", seqs, steps, base, failedSeqs)
	for _, r := range rules {
		t.Logf("MODEL %s: %d failure(s); first: %s", r, byRule[r], first[r])
	}
}

// modelLogger: MODEL_LOG=1 prints the relay's own log (one seed at a time).
func modelLogger() *slog.Logger {
	if os.Getenv("MODEL_LOG") == "" {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// logger: the relay log of this run, kept for the A3 and A6 observers (and
// printed too with MODEL_LOG=1).
func (m *modelRun) logger() *slog.Logger {
	m.logs = &bytes.Buffer{}
	h := slog.NewTextHandler(m.logs, &slog.HandlerOptions{Level: slog.LevelInfo})
	if os.Getenv("MODEL_LOG") != "" {
		return slog.New(teeHandler{h, slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})})
	}
	return slog.New(h)
}

type teeHandler struct{ a, b slog.Handler }

func (t teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return t.a.Enabled(ctx, l) || t.b.Enabled(ctx, l)
}
func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	_ = t.b.Handle(ctx, r.Clone())
	return t.a.Handle(ctx, r)
}
func (t teeHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return teeHandler{t.a.WithAttrs(as), t.b.WithAttrs(as)}
}
func (t teeHandler) WithGroup(n string) slog.Handler {
	return teeHandler{t.a.WithGroup(n), t.b.WithGroup(n)}
}

// logTail: the last n lines of the last run's relay log.
func (m *modelRun) logTail(n int) []string {
	if m.logs == nil {
		return nil
	}
	lines := strings.Split(strings.TrimSpace(m.logs.String()), "\n")
	return lines[max(0, len(lines)-n):]
}

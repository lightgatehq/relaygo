package relay

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// Pool exclusion.
//
// A refusal holds the whole protocol only when it is the protocol's own: a
// configured or ratified contract running a build the allow-list does not
// approve. Two refusals belong to one pool instead, and a third party can
// cause them:
//
//   - a discovered pool that no operator ratified (anyone can deploy one
//     through the factory; auto_ratify makes it live but does not review it)
//     refuses, for any reason;
//   - an unratified AMM pool's share token refuses: the pool and its token
//     are excluded;
//   - a reserve asset refuses as unapproved (unknown build or wrong role):
//     every pool that lists it as a reserve is excluded, a configured or
//     ratified pool included (a ninth reserve on a live pool).
//
// The excluded pool, and every asset only excluded pools list, leave the
// fold: their changes are dropped before the gate and the adapter see them
// (state.Projector), the protocol re-folds the ledger without them and keeps
// folding. The exclusion is visible (health excluded_contracts, the
// lightgate_relay_contract_excluded gauge, a warning) and durable: a config
// record at the ledger (relay_contract_exclusions), carried in the fold state
// like the verified builds and hydrated on a restart. An excluded pool's data
// stays as of the ledger before its exclusion.
//
// Every other refusal holds the protocol: a shared contract (factory,
// router, manager, backstop, oracle and feeds, vault, stake, comet) or a
// configured or ratified pool's own build. Those serve every pool, or are
// the protocol's own; excluding them would leave the protocol folding on a
// contract the list does not approve.
//
// A missing build on an asset listed by a configured or ratified pool is not
// an exclusion: the build is unverified, not refused (the seeder or the
// contract-build migration step establishes it), so it holds the protocol as
// before. Listed only by unratified pools, it excludes them.

// markUnratified records discovered contracts as not ratified.
func (r *AdapterRegistration) markUnratified(ids ...string) {
	if r.unratified == nil {
		r.unratified = map[string]struct{}{}
	}
	for _, id := range ids {
		r.unratified[id] = struct{}{}
	}
}

// exclusionFor returns the contracts a refusal excludes (contract ->
// reason), or nil when the refusal is the protocol's own and holds it.
func exclusionFor(reg *AdapterRegistration, prior *bindings.LedgerState, refused *versions.RefusedError) map[string]string {
	if refused == nil || refused.Contract == "" {
		return nil
	}
	var already map[string]string
	if prior != nil {
		already = prior.Excluded
	}
	reason := refused.Error()
	out := map[string]string{}
	switch {
	case refused.Role == versions.RolePool || refused.Reason == versions.ReasonUnbound:
		if _, ok := reg.unratified[refused.Contract]; !ok {
			return nil
		}
		out[refused.Contract] = reason
	case refused.Role == versions.RoleShareToken:
		// An unratified AMM pool's own share token.
		pool, ok := reg.AMMShareTokens[refused.Contract]
		if !ok {
			return nil
		}
		if _, ok := reg.unratified[pool]; !ok {
			return nil
		}
		out[pool] = reason
		out[refused.Contract] = reason
	case refused.Role == versions.RoleAsset:
		pools := poolsListing(prior, refused.Contract, already)
		if len(pools) == 0 {
			return nil
		}
		switch refused.Reason {
		case versions.ReasonUnknown, versions.ReasonWrongRole:
		case versions.ReasonMissing:
			// Unverified, not refused: it excludes only when every pool
			// listing it is unratified; otherwise it holds as before.
			for _, p := range pools {
				if _, ok := reg.unratified[p]; !ok {
					return nil
				}
			}
		default:
			return nil
		}
		for _, p := range pools {
			// The pool's own record names the asset it was excluded over;
			// a configured pool's says so (an incident, see configuredExcluded).
			if _, ok := reg.configured[p]; ok {
				out[p] = fmt.Sprintf("configured pool %s excluded over reserve asset %s at ledger %d: %s", p, refused.Contract, refused.Ledger, reason)
			} else {
				out[p] = fmt.Sprintf("pool %s excluded over reserve asset %s at ledger %d: %s", p, refused.Contract, refused.Ledger, reason)
			}
		}
		out[refused.Contract] = reason
	default:
		return nil
	}
	// Assets that only excluded pools list leave with them.
	for _, asset := range assetsOnlyListedBy(prior, out, already) {
		if _, ok := out[asset]; !ok {
			out[asset] = reason
		}
	}
	return out
}

// poolsListing returns the pools (not already excluded) whose state lists
// asset as a reserve or a pool token.
func poolsListing(st *bindings.LedgerState, asset string, excluded map[string]string) []string {
	if st == nil {
		return nil
	}
	set := map[string]struct{}{}
	for _, p := range st.Pools {
		for _, r := range p.Reserves {
			if r.AssetID == asset {
				set[p.ContractID] = struct{}{}
			}
		}
	}
	for _, p := range st.AMMPools {
		for _, tok := range p.Tokens {
			if tok.AssetID == asset {
				set[p.ContractID] = struct{}{}
			}
		}
	}
	var out []string
	for id := range set {
		if _, ok := excluded[id]; !ok {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// assetsOnlyListedBy returns the reserve assets every listing pool of which
// is excluded (now or already).
func assetsOnlyListedBy(st *bindings.LedgerState, now, already map[string]string) []string {
	if st == nil {
		return nil
	}
	gone := func(id string) bool {
		_, a := now[id]
		_, b := already[id]
		return a || b
	}
	listed := map[string]bool{} // asset -> listed by an included pool
	for _, p := range st.Pools {
		for _, r := range p.Reserves {
			if r.AssetID == "" {
				continue
			}
			if !gone(p.ContractID) {
				listed[r.AssetID] = true
			} else if _, ok := listed[r.AssetID]; !ok {
				listed[r.AssetID] = false
			}
		}
	}
	var out []string
	for asset, included := range listed {
		if !included && !gone(asset) {
			out = append(out, asset)
		}
	}
	sort.Strings(out)
	return out
}

// withExclusions returns a copy of prior that also excludes add.
func withExclusions(prior *bindings.LedgerState, add map[string]string) *bindings.LedgerState {
	next := bindings.LedgerState{}
	if prior != nil {
		next = *prior
	}
	merged := make(map[string]string, len(next.Excluded)+len(add))
	for id, r := range next.Excluded {
		merged[id] = r
	}
	for id, r := range add {
		merged[id] = r
	}
	next.Excluded = merged
	return &next
}

// excludeContracts applies an exclusion to the registration before the
// ledger is folded again without them, announces it, and returns the
// records that persist it with the ledger.
func (s *Service) excludeContracts(ctx context.Context, reg *AdapterRegistration, add map[string]string, ledger int64) []bindings.ConfigRecord {
	var before map[string]string
	if reg.priorState != nil {
		before = reg.priorState.Excluded
	}
	reg.priorState = withExclusions(reg.priorState, add)
	s.newExclusions += len(add)
	if s.Logger != nil {
		ids := make([]string, 0, len(add))
		for id := range add {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			s.Logger.Warn("contract excluded from the fold: its version refusal is this pool's alone; the protocol keeps folding",
				"adapter", reg.AdapterID, "contract", id, "ledger", ledger, "refusal", add[id])
		}
	}
	s.announceExclusions(reg, add)
	return state.ExclusionRecords(reg.Versions.Protocol(), before, reg.priorState.Excluded, ledger)
}

// announceExclusions makes exclusions visible: health and the gauge.
func (s *Service) announceExclusions(reg *AdapterRegistration, excluded map[string]string) {
	if len(excluded) == 0 {
		return
	}
	if configured := configuredExcluded(reg, excluded); len(configured) > 0 {
		if s.Logger != nil {
			for id, r := range configured {
				s.Logger.Error("a configured contract is excluded from the fold", "adapter", reg.AdapterID, "contract", id, "reason", r)
			}
		}
		if s.Health != nil {
			s.Health.Update(func(h *observability.HealthState) {
				if h.ConfiguredExcluded == nil {
					h.ConfiguredExcluded = map[string]map[string]string{}
				}
				m := h.ConfiguredExcluded[reg.ProtocolID]
				if m == nil {
					m = map[string]string{}
					h.ConfiguredExcluded[reg.ProtocolID] = m
				}
				for id, r := range configured {
					m[id] = r
				}
			})
		}
	}
	if s.Metrics != nil && s.Metrics.ContractExcluded != nil {
		for id := range excluded {
			s.Metrics.ContractExcluded.WithLabelValues(reg.AdapterID, id).Set(1)
		}
	}
	if s.Health != nil {
		s.Health.Update(func(h *observability.HealthState) {
			if h.ExcludedContracts == nil {
				h.ExcludedContracts = map[string]map[string]string{}
			}
			m := h.ExcludedContracts[reg.ProtocolID]
			if m == nil {
				m = map[string]string{}
				h.ExcludedContracts[reg.ProtocolID] = m
			}
			for id, r := range excluded {
				m[id] = r
			}
		})
	}
}

// projectWithExclusions projects one ledger of reg. A refusal that is one
// pool's alone excludes that pool (and the assets only it lists) and the
// ledger is projected again without them; the loop ends at a fold, or at a
// refusal that is the protocol's own. It returns the exclusion records with
// the projection's.
func (s *Service) projectWithExclusions(ctx context.Context, reg *AdapterRegistration, changes []bindings.ContractDataChange, ledger int64, project func() (*bindings.LedgerState, []bindings.ConfigRecord, error)) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	var excl []bindings.ConfigRecord
	for attempt := 0; ; attempt++ {
		next, records, err := project()
		refused, ok := asRefusal(err)
		if !ok || reg.Versions == nil {
			return next, append(excl, records...), err
		}
		add := exclusionFor(reg, reg.priorState, refused)
		if len(add) == 0 || attempt > 1+len(changes) {
			return next, records, err
		}
		excl = append(excl, s.excludeContracts(ctx, reg, add, ledger)...)
	}
}

// registerStateAssets registers the reserve assets st's pools list (not
// those of excluded pools) with the adapter, which binds them to the asset
// role.
func registerStateAssets(reg *AdapterRegistration, st *bindings.LedgerState) {
	if reg.RegisterOwnedAssets == nil || st == nil {
		return
	}
	for _, pool := range st.Pools {
		if _, excluded := st.Excluded[pool.ContractID]; excluded {
			continue
		}
		for _, reserve := range pool.Reserves {
			if reserve.AssetID != "" {
				reg.RegisterOwnedAssets(reserve.AssetID)
			}
		}
	}
}

// checkBoundBuilds checks restored builds of the contracts bound to a role
// (Gate.CheckBuilds over them). A restored build of a contract no role is
// bound to yet (a reserve asset the fold registers later, a pair a factory
// names) is carried unchecked here: the gate checks a carried build again,
// role included, at every write to the contract.
func checkBoundBuilds(gate *versions.Gate, builds versions.Builds, ledger int64, excluded ...map[string]string) error {
	bound := make(versions.Builds, len(builds))
	for id, b := range builds {
		if len(excluded) > 0 {
			if _, out := excluded[0][id]; out {
				continue
			}
		}
		if _, ok := gate.RoleOf(id); ok {
			bound[id] = b
		}
	}
	return gate.CheckBuilds(bound, ledger)
}

// unboundContracts returns the ids no role is bound to on reg's gate.
func unboundContracts(reg *AdapterRegistration, ids []string) []string {
	if reg.Versions == nil {
		return nil
	}
	var out []string
	for _, id := range ids {
		if _, ok := reg.Versions.RoleOf(id); !ok {
			out = append(out, id)
		}
	}
	return out
}

// Backfill after approval. An excluded pool's gold rows stop at the ledger
// before its exclusion. Once a reviewed release approves the build (or the
// reserve asset) that excluded it, a pinned re-fold of the protocol from at
// or before that ledger backfills it: the re-fold resumes with the
// exclusions in force at its start (none recorded inside its range: they
// are hydrated as of the resume point), tombstones those recorded inside its
// range, and folds the pool's writes under the new allow-list. A contract
// the new list still refuses is excluded again at the same ledger, which
// overwrites its tombstone.

// liftExclusionsForRefold tombstones, for a pinned re-fold from startLedger,
// every stored exclusion recorded at or after startLedger that was not
// already in force before it.
func (s *Service) liftExclusionsForRefold(ctx context.Context, startLedger int64) error {
	readmitAt := startLedger
	if s.Store != nil && s.Config != nil {
		if cursor, found, err := s.cursorStart(ctx); err != nil {
			return err
		} else if found && cursor > readmitAt {
			readmitAt = cursor
		}
	}
	all, err := s.exclusionRecordsAsOf(ctx, math.MaxInt64)
	if err != nil {
		return fmt.Errorf("load excluded contracts: %w", err)
	}
	before, err := s.exclusionRecordsAsOf(ctx, startLedger-1)
	if err != nil {
		return fmt.Errorf("load excluded contracts as of %d: %w", startLedger-1, err)
	}
	inForce := map[string]struct{}{}
	for _, rec := range before {
		inForce[rec.EntityKey] = struct{}{}
	}
	for _, reg := range s.Registry.All() {
		if reg.Versions == nil {
			continue
		}
		prefix := reg.Versions.Protocol() + "|"
		var lifted []bindings.ConfigRecord
		for _, rec := range all {
			if !strings.HasPrefix(rec.EntityKey, prefix) || int64(rec.Ledger) < startLedger {
				continue
			}
			if _, ok := inForce[rec.EntityKey]; ok {
				continue
			}
			lifted = append(lifted, bindings.ConfigRecord{Kind: state.ExclusionKind, EntityKey: rec.EntityKey, Ledger: rec.Ledger, Removed: true, Payload: rec.Payload})
		}
		if len(lifted) > 0 && s.Logger != nil {
			s.Logger.Info("pinned re-fold lifts exclusions recorded inside its range; it decides them again",
				"adapter", reg.AdapterID, "start_ledger", startLedger, "exclusions", len(lifted))
		}
		reg.liftedExclusions = lifted
		reg.readmitAt = readmitAt
		reg.readmitSeen = nil
		reg.readmitKnown = nil
		if len(lifted) > 0 {
			known, err := s.contractsWithRecords(ctx, prefix, lifted, readmitAt)
			if err != nil {
				return err
			}
			reg.readmitKnown = known
		}
	}
	return nil
}

// contractsWithRecords returns the lifted contracts that have a gold record
// (other than a build or an exclusion) at or before ledger.
func (s *Service) contractsWithRecords(ctx context.Context, prefix string, lifted []bindings.ConfigRecord, ledger int64) (map[string]bool, error) {
	var records []bindings.ConfigRecord
	var err error
	switch {
	case s.loadConfigFn != nil:
		records, err = s.loadConfigFn(ctx)
	case s.Store != nil:
		records, err = s.Store.LoadConfig(ctx)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load config records: %w", err)
	}
	out := map[string]bool{}
	for _, l := range lifted {
		id := strings.TrimPrefix(l.EntityKey, prefix)
		for _, rec := range records {
			if rec.Kind == state.ExclusionKind || rec.Kind == state.BuildKind || rec.Removed || int64(rec.Ledger) > ledger {
				continue
			}
			if strings.Contains(rec.EntityKey, id) {
				out[id] = true
				break
			}
		}
	}
	return out, nil
}

// decideReadmissions runs on each ledger a pinned re-fold folds while it has
// exclusions to decide. It notes which lifted contracts this ledger's records
// name; at readmitAt it lifts each one the fold carries and did not exclude
// again (returning their tombstones), and keeps the others excluded, on
// record and in the state.
//
// A configured contract that is not readmitted holds its protocol at this
// ledger (T12): the returned error is that refusal.
func (s *Service) decideReadmissions(reg *AdapterRegistration, next *bindings.LedgerState, records []bindings.ConfigRecord, ledger int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	prefix := reg.Versions.Protocol() + "|"
	if reg.readmitSeen == nil {
		reg.readmitSeen = map[string]bool{}
	}
	for _, lifted := range reg.liftedExclusions {
		id := strings.TrimPrefix(lifted.EntityKey, prefix)
		for _, rec := range records {
			if rec.Kind != state.ExclusionKind && rec.Kind != state.BuildKind && strings.Contains(rec.EntityKey, id) {
				reg.readmitSeen[id] = true
			}
		}
	}
	var tombstones []bindings.ConfigRecord
	var undecided []bindings.ConfigRecord
	var held error
	for _, lifted := range reg.liftedExclusions {
		id := strings.TrimPrefix(lifted.EntityKey, prefix)
		// decided once the re-fold reaches both the cursor it started below
		// and the exclusion ledger
		if ledger < reg.readmitAt || ledger < int64(lifted.Ledger) {
			undecided = append(undecided, lifted)
			continue
		}
		if next != nil {
			if _, again := next.Excluded[id]; again {
				continue // excluded again by this re-fold: its own record stands
			}
		}
		if reg.readmitSeen[id] || reg.readmitKnown[id] || carriesContract(next, id) {
			tombstones = append(tombstones, lifted)
			if s.Logger != nil {
				s.Logger.Info("contract readmitted: the pinned re-fold folded it from its exclusion ledger", "adapter", reg.AdapterID, "contract", id, "exclusion_ledger", lifted.Ledger, "ledger", ledger)
			}
			continue
		}
		reason := fmt.Sprintf("not readmitted: the pinned re-fold through ledger %d did not fold contract %s (excluded at %d)", ledger, id, lifted.Ledger)
		if s.Logger != nil {
			s.Logger.Error("contract stays excluded: the pinned re-fold wrote no row of it", "adapter", reg.AdapterID, "contract", id, "exclusion_ledger", lifted.Ledger, "ledger", ledger)
		}
		if next != nil {
			if next.Excluded == nil {
				next.Excluded = map[string]string{}
			}
			next.Excluded[id] = reason
		}
		s.announceExclusions(reg, map[string]string{id: reason})
		if _, ok := reg.configured[id]; ok && held == nil {
			held = &versions.RefusedError{Protocol: reg.ProtocolID, Contract: id, Ledger: ledger, Reason: reasonConfiguredExcluded}
		}
	}
	reg.liftedExclusions = undecided
	if len(undecided) == 0 {
		reg.readmitSeen = nil
		reg.readmitKnown = nil
	}
	if held != nil {
		reg.liftedExclusions, reg.readmitSeen, reg.readmitKnown = nil, nil, nil
		return next, nil, held
	}
	return next, tombstones, nil
}

// carriesContract reports whether a folded state carries a contract: a
// pool, or an asset a carried pool lists or whose metadata it holds.
func carriesContract(st *bindings.LedgerState, id string) bool {
	if st == nil {
		return false
	}
	for _, p := range st.Pools {
		if p.ContractID == id {
			return true
		}
		for _, r := range p.Reserves {
			if r.AssetID == id {
				return true
			}
		}
	}
	for _, a := range st.Assets {
		if a.ContractID == id {
			return true
		}
	}
	for _, a := range st.AMMAssets {
		if a.ContractID == id {
			return true
		}
	}
	for _, p := range st.AMMPools {
		if p.ContractID == id {
			return true
		}
	}
	return false
}

// exclusionRecordsAsOf returns the exclusion records in force at ledger.
func (s *Service) exclusionRecordsAsOf(ctx context.Context, ledger int64) ([]bindings.ConfigRecord, error) {
	if s.loadConfigFn != nil {
		records, err := s.loadConfigFn(ctx)
		if err != nil {
			return nil, err
		}
		latest := map[string]bindings.ConfigRecord{}
		for _, rec := range records {
			if rec.Kind != state.ExclusionKind || int64(rec.Ledger) > ledger {
				continue
			}
			if cur, ok := latest[rec.EntityKey]; !ok || rec.Ledger >= cur.Ledger {
				latest[rec.EntityKey] = rec
			}
		}
		var out []bindings.ConfigRecord
		for _, rec := range latest {
			if !rec.Removed {
				out = append(out, rec)
			}
		}
		return out, nil
	}
	if s.Store == nil {
		return nil, nil
	}
	return s.Store.LoadConfigKindAsOf(ctx, state.ExclusionKind, ledger)
}

// excludeRefusedAtRestore checks restored builds (a gold hydrate or a
// checkpoint restore at ledger) and decides a refusal the way the fold
// does: a refusal that is one pool's alone excludes it (from ledger+1, the
// first ledger folded) and the check runs again; any other refusal is
// returned, and holds the protocol. It returns the state with the
// exclusions and their records.
func (s *Service) excludeRefusedAtRestore(ctx context.Context, reg *AdapterRegistration, st *bindings.LedgerState, ledger int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	var recs []bindings.ConfigRecord
	for attempt := 0; ; attempt++ {
		var excluded map[string]string
		if st != nil {
			excluded = st.Excluded
		}
		var builds versions.Builds
		if st != nil {
			builds = st.Builds
		}
		err := checkBoundBuilds(reg.Versions, builds, ledger, excluded)
		refused, ok := asRefusal(err)
		if !ok {
			return st, recs, err
		}
		add := exclusionFor(reg, st, refused)
		if len(add) == 0 || attempt > len(builds) {
			return st, recs, err
		}
		next := withExclusions(st, add)
		recs = append(recs, state.ExclusionRecords(reg.Versions.Protocol(), excluded, next.Excluded, ledger+1)...)
		st = next
		s.newExclusions += len(add)
		if s.Logger != nil {
			s.Logger.Warn("restored contract build refused: excluded from the fold; the protocol keeps folding",
				"adapter", reg.AdapterID, "ledger", ledger, "excluded", len(add), "refusal", refused.Error())
		}
		s.announceExclusions(reg, add)
	}
}

// excludeDiscoveryRoleConflicts returns the discovered contracts that can be
// bound as pools. One the gate already binds to another role (a reserve
// asset: a pool listed the address before the pool was deployed) is
// excluded, with every pool that lists it, and the exclusion persists with
// this ledger. A configured pool that lists it is excluded too, exactly as
// for an unapproved reserve asset.
func (s *Service) excludeDiscoveryRoleConflicts(ctx context.Context, reg *AdapterRegistration, ids []string, ledger int64) []string {
	if reg.Versions == nil {
		return ids
	}
	var already map[string]string
	if reg.priorState != nil {
		already = reg.priorState.Excluded
	}
	keep := ids[:0:0]
	add := map[string]string{}
	for _, id := range ids {
		role, bound := reg.Versions.RoleOf(id)
		if !bound || role == versions.RolePool {
			keep = append(keep, id)
			continue
		}
		if _, done := already[id]; done {
			continue
		}
		reason := fmt.Sprintf("discovered pool %s is already bound as %s: a pool listed it before it was deployed", id, role)
		add[id] = reason
		for _, p := range poolsListing(reg.priorState, id, already) {
			add[p] = reason
		}
	}
	if len(add) > 0 {
		reg.startBuildRecords = append(reg.startBuildRecords, s.excludeContracts(ctx, reg, add, ledger)...)
	}
	return keep
}

// configuredExcluded returns the excluded contracts the configuration names.
func configuredExcluded(reg *AdapterRegistration, excluded map[string]string) map[string]string {
	var out map[string]string
	for id, r := range excluded {
		if _, ok := reg.configured[id]; !ok {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[id] = r
	}
	return out
}

// reasonConfiguredExcluded: a contract the configuration names is excluded
// by a record from before it was configured (a discovered pool excluded on
// an unapproved build, then pinned). It holds its protocol until a pinned
// re-fold from at or before the exclusion ledger readmits it (RULE.md T12).
const reasonConfiguredExcluded versions.Reason = "configured_contract_excluded"

// configuredBeforeExclusion returns a configured contract whose exclusion is
// not one recorded while it was configured (those carry the "configured
// pool" reason and read unhealthy instead of holding).
func configuredBeforeExclusion(reg *AdapterRegistration, excluded map[string]string) (string, bool) {
	ids := make([]string, 0, len(excluded))
	for id := range excluded {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if _, ok := reg.configured[id]; !ok {
			continue
		}
		if strings.HasPrefix(excluded[id], "configured pool ") {
			continue
		}
		return id, true
	}
	return "", false
}

// holdConfiguredExcluded is T12 at a resume point: an excluded contract that
// is now configured, by an exclusion from before it was configured, holds
// the protocol until a pinned re-fold from at or before the exclusion
// readmits it. It reports whether it held the protocol.
func (s *Service) holdConfiguredExcluded(ctx context.Context, reg *AdapterRegistration, excluded map[string]string, cursor int64) (bool, error) {
	id, ok := configuredBeforeExclusion(reg, excluded)
	if !ok {
		return false, nil
	}
	holdAt, err := s.restoreHoldLedger(ctx, reg, cursor)
	if err != nil {
		return false, err
	}
	refused := &versions.RefusedError{Protocol: reg.ProtocolID, Contract: id, Ledger: holdAt, Reason: reasonConfiguredExcluded}
	if err := s.holdRegistration(ctx, reg, refused, holdAt, time.Time{}, time.Time{}); err != nil {
		return false, err
	}
	return true, nil
}

// restoreHoldLedger is the ledger a refusal at a resume point holds a
// protocol from: the one after the cursor, or after its existing hold
// frontier when that is behind the cursor (its frontier never moves over
// ledgers it did not fold).
func (s *Service) restoreHoldLedger(ctx context.Context, reg *AdapterRegistration, cursor int64) (int64, error) {
	prev, found, err := s.holdFrontier(ctx, reg)
	if err != nil {
		return 0, err
	}
	if found && prev < cursor {
		return prev + 1, nil
	}
	return cursor + 1, nil
}

package relay

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"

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
			out[p] = reason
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
	}
	return nil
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

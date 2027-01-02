package relay

import (
	"context"
	"fmt"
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
//     are excluded.
//
// A reserve asset is WATCHED (RULE.md A1): the relay does not check its
// build, so it never excludes a pool and never holds. The incident job
// reports an unknown build.
//
// The excluded pool leaves the fold: their changes are dropped before the gate and the adapter see them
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
	default:
		return nil
	}
	// RULE.md: an exclusion never covers a contract another pool also uses
	// (lists as a reserve); the refusal holds the protocol instead.
	for id := range out {
		if listedByAnotherPool(prior, id, out) {
			return nil
		}
	}
	return out
}

// listedByAnotherPool reports whether a pool of prior that is not excluded,
// and is not one of the contracts being excluded, lists id as a reserve.
func listedByAnotherPool(prior *bindings.LedgerState, id string, excluding map[string]string) bool {
	if prior == nil {
		return false
	}
	for _, pool := range prior.Pools {
		if _, self := excluding[pool.ContractID]; self {
			continue
		}
		if _, gone := prior.Excluded[pool.ContractID]; gone {
			continue
		}
		for _, r := range pool.Reserves {
			if r.AssetID == id {
				return true
			}
		}
	}
	return false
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
		if stop := s.noTrustStop(refused, "exclude"); stop != nil {
			return nil, nil, stop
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

// An exclusion ends only by a load (RULE.md E5, A5): there is no live
// readmission, and a pinned start, an approval or a restart keeps it.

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
		if stop := s.noTrustStop(refused, "exclude"); stop != nil {
			return nil, nil, stop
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
// bound as pools. One the gate already binds to another checked role is
// excluded, and the exclusion persists with this ledger. A WATCHED asset is
// not bound (RULE.md A1), so a pool at its address binds as a pool.
//
// A run that binds no trust may not exclude (RULE.md A7): it stops at the
// first such pool, before it records any exclusion.
func (s *Service) excludeDiscoveryRoleConflicts(ctx context.Context, reg *AdapterRegistration, found []DiscoveredContract, ids []string, ledger int64) ([]string, error) {
	if reg.Versions == nil {
		return ids, nil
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
		d := DiscoveredContract{ContractID: id, Kind: string(versions.RolePool), LedgerSeq: ledger}
		for _, f := range found {
			if f.ContractID == id {
				d = f
				d.LedgerSeq = ledger
				break
			}
		}
		if err := s.noTrustRoleStop(reg, d, role); err != nil {
			return nil, err
		}
		add[id] = reason
	}
	if len(add) > 0 {
		reg.startBuildRecords = append(reg.startBuildRecords, s.excludeContracts(ctx, reg, add, ledger)...)
	}
	return keep, nil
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
// (a discovered pool excluded on an unapproved build, then pinned). It holds
// its protocol until a load ends the exclusion (RULE.md E2, E5).
const reasonConfiguredExcluded versions.Reason = "configured_contract_excluded"

// configuredBeforeExclusion returns the first excluded contract the
// configuration names.
func configuredBeforeExclusion(reg *AdapterRegistration, excluded map[string]string) (string, bool) {
	ids := make([]string, 0, len(excluded))
	for id := range excluded {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if _, ok := reg.configured[id]; ok {
			return id, true
		}
	}
	return "", false
}

// holdConfiguredExcluded is E2 at a resume point: an excluded contract that
// is now configured holds the protocol until a load ends the exclusion. It
// reports whether it held the protocol.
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

// reasonRollbackRows: gold holds rows of an excluded contract at or past its
// exclusion ledger, which only an image that ignores exclusions writes (a
// rollback to generation 0).
const reasonRollbackRows versions.Reason = "rollback_rows"

// holdRollbackRows holds reg's protocol at start when gold holds rows of one
// of its excluded contracts at or past the exclusion ledger; the rule is
// the same in both engines. Only that protocol is held; the others fold on. The
// refusal names every table, the contract, the ledger range and the count,
// and the hold stays until the written repair procedure removes the rows.
func (s *Service) holdRollbackRows(ctx context.Context, reg *AdapterRegistration, cursor int64) (bool, error) {
	if s.Store == nil || reg.Versions == nil {
		return false, nil
	}
	found, err := s.Store.RollbackRows(ctx, reg.Versions.Protocol())
	if err != nil {
		return false, fmt.Errorf("check rollback rows %s: %w", reg.AdapterID, err)
	}
	if len(found) == 0 {
		return false, nil
	}
	names := make([]string, len(found))
	for i, r := range found {
		names[i] = r.String()
	}
	holdAt, err := s.restoreHoldLedger(ctx, reg, cursor)
	if err != nil {
		return false, err
	}
	refused := &versions.RefusedError{Protocol: reg.ProtocolID, Contract: found[0].Contract, Ledger: holdAt,
		Reason: versions.Reason(fmt.Sprintf("%s: %d table(s) hold rows of excluded contracts past their exclusion ledger, "+
			"written by an image that ignores exclusions (a rollback): %s; repair them with the written rollback-rows procedure",
			reasonRollbackRows, len(found), strings.Join(names, "; ")))}
	if s.Logger != nil {
		s.Logger.Error("rollback rows of excluded contracts in gold: the protocol is held at start",
			"adapter", reg.AdapterID, "rows", strings.Join(names, "; "))
	}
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

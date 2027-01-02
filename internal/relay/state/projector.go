package state

import (
	"fmt"
	"strings"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// Projector is the relay-owned, protocol-agnostic state core. It is the harness
// that drives a single injected ProtocolAdapter: it extracts the raw
// contract_data deltas (protocol-agnostic, with the eviction/TTL fold), filters
// them to the adapter via OwnsContract, and hands the owned changes to the
// adapter's DecodeState. Orchestration lives in relay; protocol decode lives in the
// adapter — adding a protocol is just injecting a different adapter here.
//
// The adapter is a stateless PURE reducer. The cross-ledger accumulator is the
// *bindings.LedgerState, which is relay/projector-owned (the state core) and
// threaded explicitly prior->next through Project; the projector keeps NO mutable
// per-ledger field. Pure-reducer was chosen over an opaque accumulator handle
// precisely so the conformance harness's reference leg is trivially run-twice
// byte-identical: with no hidden scratch on either the projector or the adapter,
// Project(prior, meta, seq) is a deterministic function of its inputs, so two runs
// over the same range yield identical output.
type Projector struct {
	adapter           bindings.ProtocolAdapter
	gate              *versions.Gate
	networkPassphrase string
	// watched are the contracts in a WATCHED role (RULE.md A1): the adapter
	// decodes them, but the relay does not check their build. The incident
	// job does.
	watched map[string]struct{}
}

// Watch marks contracts as WATCHED: their changes reach the adapter but never
// the version gate. A contract bound to a gate role stays checked.
func (p *Projector) Watch(ids ...string) {
	if p.watched == nil {
		p.watched = map[string]struct{}{}
	}
	for _, id := range ids {
		if id != "" {
			p.watched[id] = struct{}{}
		}
	}
}

// NewProjector builds a projector around an injected adapter and the
// adapter's contract-version gate. The gate is mandatory: every ledger's
// changes pass it before the adapter decodes anything, so there is no way to
// fold a protocol without its allow-list. The network passphrase is config (a
// constant), not per-ledger state, so it does not break the pure-reducer
// property — there is no DB, NATS, or clock here by construction.
func NewProjector(adapter bindings.ProtocolAdapter, gate *versions.Gate, networkPassphrase string) (*Projector, error) {
	if adapter == nil {
		return nil, fmt.Errorf("projector: adapter is required")
	}
	if gate == nil {
		return nil, fmt.Errorf("projector %s: a contract-version gate is required", adapter.ID())
	}
	return &Projector{adapter: adapter, gate: gate, networkPassphrase: networkPassphrase}, nil
}

// Gate is the projector's contract-version gate.
func (p *Projector) Gate() *versions.Gate { return p.gate }

// Project folds one ledger's raw close-meta into typed state, threading the prior
// accumulator into the next. rawMeta is supplied by the caller (the edge reads it
// from bronze) so the projector touches no IO and stays unit-testable and
// deterministic. prior may be nil for the first ledger.
func (p *Projector) Project(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64) (*bindings.LedgerState, error) {
	next, _, err := p.ProjectWithConfig(prior, rawMeta, ledgerSeq)
	return next, err
}

// ProjectWithConfig folds one ledger like Project and, additionally, returns the
// adapter's opaque config records for this ledger. The projector stays a pure
// reducer: it hands the freshly folded state and the owned changes to the adapter's
// ConfigRecords (pure), which DECLARES the config changes as opaque records. The
// relay host then PERSISTS them — no I/O happens here, so the fold stays run-twice
// byte-identical. Adapters that do not implement ConfigStateful yield no records.
func (p *Projector) ProjectWithConfig(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	changes, closeTime, err := ExtractContractDataChanges(p.networkPassphrase, rawMeta)
	if err != nil {
		return nil, nil, err
	}
	return p.ProjectExtractedWithConfig(prior, changes, closeTime, ledgerSeq)
}

// Extract runs just the stateless extraction half of ProjectWithConfig — the
// LCM unmarshal + change/TTL/eviction fold — so a caller that needs the raw
// per-ledger change set alongside the fold (the tombstone gate reads written
// Positions entries out of it) can extract once and feed
// ProjectExtractedWithConfig, instead of the extraction running hidden inside
// ProjectWithConfig where the changes are discarded.
func (p *Projector) Extract(rawMeta []byte) ([]bindings.ContractDataChange, time.Time, error) {
	return ExtractContractDataChanges(p.networkPassphrase, rawMeta)
}

// ProjectExtractedWithConfig is ProjectWithConfig with the extraction already
// done — the seam decode-ahead replay feeds. The split line is deliberate: the
// extraction above (LCM unmarshal + change/TTL/eviction fold) is stateless and
// safe to run concurrently ahead of the fold cursor, but the OwnsContract
// filter below is NOT — discovery registers ownership mid-fold, so filtering
// at decode time could drop a pool's changes in the window between its factory
// deploy and its ledger being folded. Everything from the filter down stays on
// the single fold thread.
func (p *Projector) ProjectExtractedWithConfig(prior *bindings.LedgerState, changes []bindings.ContractDataChange, closeTime time.Time, ledgerSeq int64) (*bindings.LedgerState, []bindings.ConfigRecord, error) {
	var err error
	owned, gated := p.split(prior, changes)

	// The version gate runs BEFORE the adapter sees anything. Every instance
	// write must carry a build approved for the contract's role, and every
	// other write must be to a contract whose build is verified — by an
	// instance write in this ledger or carried in prior.Builds (from earlier
	// ledgers, a checkpoint, a chunk seed or a hydrated restart). Anything
	// else refuses the whole ledger for this protocol: nothing is decoded,
	// so no state, config record or gold row can derive from it.
	var known versions.Builds
	if prior != nil {
		known = prior.Builds
	}
	builds, err := p.gate.CheckLedger(gated, ledgerSeq, known)
	if err != nil {
		return nil, nil, err
	}

	// Archived, not deleted: an entry whose TTL lapsed is archival, not removed
	// (see IsPersistentArchival). The fold keeps
	// the entry's last value; a later restore arrives as a live change.
	kept := owned[:0]
	for _, change := range owned {
		if IsPersistentArchival(change, ledgerSeq) {
			continue
		}
		kept = append(kept, change)
	}
	owned = kept

	// Prefer the close-time-aware decode when the adapter offers it. The close
	// time is decoded from the same raw meta as the changes (fold input, not a
	// clock), so the pure-reducer / run-twice property is intact; it is what
	// lets a time-dependent decode — the mainnet oracle-aggregators' MaxAge
	// staleness window — age a silent price feed out instead of serving its
	// last price forever.
	var next *bindings.LedgerState
	if decoder, ok := p.adapter.(bindings.CloseTimeStateDecoder); ok {
		next, err = decoder.DecodeStateAt(prior, owned, ledgerSeq, closeTime)
	} else {
		next, err = p.adapter.DecodeState(prior, owned, ledgerSeq)
	}
	if err != nil {
		return nil, nil, err
	}
	// The verified builds are host-carried: whatever the adapter returned in
	// the field is replaced by what the gate verified.
	if next == nil && (len(builds) > 0 || (prior != nil && len(prior.Excluded) > 0)) {
		next = &bindings.LedgerState{}
	}
	if next != nil {
		next.Builds = builds
		// Exclusions are host-carried like builds.
		if prior != nil {
			next.Excluded = prior.Excluded
		}
	}

	var records []bindings.ConfigRecord
	if cs, ok := p.adapter.(bindings.ConfigStateful); ok {
		records = cs.ConfigRecords(next, owned, ledgerSeq)
	}
	// Builds verified this ledger persist with it, so a restart that
	// hydrates from storage resumes with them.
	records = append(records, BuildRecords(p.gate.Protocol(), known, builds, ledgerSeq)...)
	return next, records, nil
}

// split filters a ledger's changes to what the adapter decodes (owned) and
// what the version gate inspects (gated): every owned change, plus changes to
// contracts the host bound to a role without the adapter owning their
// storage (a factory whose events drive discovery).
func (p *Projector) split(prior *bindings.LedgerState, changes []bindings.ContractDataChange) (owned, gated []bindings.ContractDataChange) {
	owned = make([]bindings.ContractDataChange, 0, len(changes))
	gated = make([]bindings.ContractDataChange, 0, len(changes))
	var excluded map[string]string
	if prior != nil {
		excluded = prior.Excluded
	}
	for _, change := range changes {
		// An excluded contract is out of this protocol's fold: neither the
		// gate nor the adapter sees its changes.
		if _, ok := excluded[change.ContractID]; ok {
			continue
		}
		if p.adapter.OwnsContract(change.ContractID) {
			owned = append(owned, change)
			if !p.isWatched(change.ContractID) {
				gated = append(gated, change)
			}
			continue
		}
		if _, bound := p.gate.RoleOf(change.ContractID); bound {
			gated = append(gated, change)
		}
	}
	return owned, gated
}

// Watched reports whether id was marked WATCHED. A gate resolver asks it, so
// it never consults the gate.
func (p *Projector) Watched(id string) bool {
	_, w := p.watched[id]
	return w
}

// isWatched reports a WATCHED contract no gate role checks.
func (p *Projector) isWatched(id string) bool {
	if !p.Watched(id) {
		return false
	}
	_, bound := p.gate.RoleOf(id)
	return !bound
}

// UnverifiedContracts lists, in first-write order, the contracts this
// ledger's gated changes write to that have no verified build to fold under:
// none carried in prior.Builds and no instance write in the same ledger. The
// gate refuses such a ledger as a missing build; a host that can establish a
// contract's build from outside the fold (a ledger-entry read of its
// instance) asks here which contracts to look up before projecting.
func (p *Projector) UnverifiedContracts(prior *bindings.LedgerState, changes []bindings.ContractDataChange) []string {
	_, gated := p.split(prior, changes)
	instance := map[string]struct{}{}
	for _, c := range gated {
		if versions.IsInstanceWrite(c) {
			instance[c.ContractID] = struct{}{}
		}
	}
	var out []string
	seen := map[string]struct{}{}
	for _, c := range gated {
		if versions.IsInstanceKey(c.KeyXDR) {
			continue
		}
		if _, ok := instance[c.ContractID]; ok {
			continue
		}
		if prior != nil {
			if _, ok := prior.Builds[c.ContractID]; ok {
				continue
			}
		}
		if _, ok := seen[c.ContractID]; ok {
			continue
		}
		seen[c.ContractID] = struct{}{}
		out = append(out, c.ContractID)
	}
	return out
}

// ConfigStateful reports the adapter's config-persistence capability, or (nil,
// false) when the adapter manages no cross-restart config. The relay uses it to
// discover the config kinds/schema to persist and to hydrate priorState on cold
// start, without importing any protocol package.
func (p *Projector) ConfigStateful() (bindings.ConfigStateful, bool) {
	cs, ok := p.adapter.(bindings.ConfigStateful)
	return cs, ok
}

// IsPersistentArchival reports whether a change only says that a PERSISTENT
// contract_data entry was archived: evicted to the hot archive (the close meta's
// evicted-key set, synthesized here as ChangeType "evicted" or forced not-live on
// an in-stream change) or past its TTL (LiveUntilLedgerSeq < ledger). Soroban
// (Protocol 23, CAP-0062) keeps an archived persistent entry's value and
// restores it on the next touch, so it is still the owner's state: a fold must
// never read it as a delete (which closed real Blend positions and tombstoned a
// live reserve's config). Such changes are withheld from the adapter.
//
// What still reaches the fold as not-live:
//   - a TEMPORARY entry that is evicted or past its TTL: Soroban deletes it for
//     good (e.g. Reflector round prices), so it is gone;
//   - an explicit on-chain delete (ChangeType LedgerEntryRemoved, a contract's
//     storage remove) of either durability: a real delete.
//
// Durability comes from the ledger key (ContractDataDurability), which both the
// change stream and the evicted-key set carry.
func IsPersistentArchival(change bindings.ContractDataChange, ledgerSeq int64) bool {
	if change.Durability != xdr.ContractDataDurabilityPersistent.String() {
		return false
	}
	if strings.HasSuffix(change.ChangeType, "Removed") {
		return false
	}
	live := change.Live && change.ValueXDR != nil
	if change.LiveUntilLedgerSeq != nil && int64(*change.LiveUntilLedgerSeq) < ledgerSeq {
		live = false
	}
	return !live
}

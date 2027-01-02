package relay

import (
	"context"
	"fmt"
	"sort"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/relay/state"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// Verified builds at a resume point.
//
// A resume (a live cold start, a replay resume, a catch-up from a hold
// frontier) restores each protocol's verified builds from
// relay_contract_builds, as of the resume point: the record in force at that
// ledger, never a later one. The stored builds are trusted only when an
// enforcing relay folded through the resume point: its builds marker (a cursor
// row it advances with the cursor, in the same transaction) is at or past it.
// Otherwise something else advanced gold (a relay without enforcement, a
// restore, a first start on existing gold), an instance may have changed
// unseen, and every watched contract's build is read again as a ledger
// entry at the resume point. Without a seeder that is a startup error: run
// the contract-build migration step (lightgate-relay -seed-contract-builds)
// first.
//
// When the stored builds are trusted, a watched contract with no stored
// build (a contract added to config, a first start whose migration step
// could not read it) is seeded here too, before anything folds, when a
// seeder is configured.

// BuildVerdict is one contract's line in a build verification report.
type BuildVerdict struct {
	Protocol   string `json:"protocol"`
	Contract   string `json:"contract"`
	Role       string `json:"role,omitempty"`
	Executable string `json:"executable,omitempty"`
	Ledger     int64  `json:"ledger,omitempty"`
	Verdict    string `json:"verdict"`
	Detail     string `json:"detail,omitempty"`
}

// Verdicts of a build verification.
const (
	verdictStored     = "stored"     // trusted stored build
	verdictSeeded     = "seeded"     // read as a ledger entry at the resume point
	verdictUnverified = "unverified" // no build: its first write refuses as missing
	verdictRefused    = "refused"    // the build in place is not approved
)

// BuildReport is the result of verifying one protocol's builds at a ledger.
type BuildReport struct {
	Protocol string         `json:"protocol"`
	Ledger   int64          `json:"ledger"`
	Trusted  bool           `json:"stored_builds_trusted"`
	Marker   int64          `json:"builds_marker"`
	Entries  []BuildVerdict `json:"contracts"`
}

// buildsVerifiedThrough reads the builds marker of this service's main
// cursor (a hold catch-up and a chunk child read their parent's).
func (s *Service) buildsVerifiedThrough(ctx context.Context) (int64, bool, error) {
	if s.buildsMarkerReader != nil {
		return s.buildsMarkerReader(ctx, s.holdBaseName())
	}
	if s.Store == nil {
		return 0, false, nil
	}
	return s.Store.BuildsVerifiedThrough(ctx, s.holdBaseName())
}

// storedBuildsAsOf restores a protocol's verified builds as of ledger.
func (s *Service) storedBuildsAsOf(ctx context.Context, protocol string, records []bindings.ConfigRecord, ledger int64) (versions.Builds, error) {
	if s.Store != nil && s.loadConfigFn == nil {
		asOf, err := s.Store.LoadConfigKindAsOf(ctx, state.BuildKind, ledger)
		if err != nil {
			return nil, err
		}
		return state.HydrateBuilds(protocol, asOf)
	}
	if records == nil && s.loadConfigFn != nil {
		all, err := s.loadConfigFn(ctx)
		if err != nil {
			return nil, err
		}
		records = all
	}
	var inForce []bindings.ConfigRecord
	for _, rec := range records {
		if int64(rec.Ledger) <= ledger {
			inForce = append(inForce, rec)
		}
	}
	return state.HydrateBuilds(protocol, inForce)
}

// watchedContracts is every contract whose build a protocol needs before it
// folds: the contracts bound to a role, the reserve assets and share tokens
// its restored state names, and the contracts with a stored build.
func watchedContracts(reg *AdapterRegistration, seed *bindings.LedgerState, stored versions.Builds) []string {
	set := map[string]struct{}{}
	for _, id := range reg.Versions.Bound() {
		set[id] = struct{}{}
	}
	if seed != nil {
		for _, p := range seed.Pools {
			if _, excluded := seed.Excluded[p.ContractID]; excluded {
				continue
			}
			for _, r := range p.Reserves {
				if r.AssetID != "" {
					set[r.AssetID] = struct{}{}
				}
			}
		}
	}
	for id := range reg.AMMShareTokens {
		set[id] = struct{}{}
	}
	for id := range stored {
		set[id] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		if seed != nil {
			if _, excluded := seed.Excluded[id]; excluded {
				continue
			}
		}
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// verifyBuildsAt establishes a protocol's builds at ledger before it folds.
// stored are its builds restored as of ledger; trusted says whether they may
// be used as they are (see above). It returns the builds to carry, the
// records to persist with the first folded ledger (seeded builds), and the
// report. It fails only when the stored builds are not trusted and no seeder
// can read them again.
func (s *Service) verifyBuildsAt(ctx context.Context, reg *AdapterRegistration, seed *bindings.LedgerState, stored versions.Builds, ledger int64, trusted bool, marker int64) (versions.Builds, []bindings.ConfigRecord, BuildReport, error) {
	report := BuildReport{Protocol: reg.ProtocolID, Ledger: ledger, Trusted: trusted, Marker: marker}
	watched := watchedContracts(reg, seed, stored)
	var need []string
	for _, id := range watched {
		if _, ok := stored[id]; trusted && ok {
			continue
		}
		need = append(need, id)
	}
	out := versions.Builds{}
	if trusted {
		for id, b := range stored {
			out[id] = b
		}
	}
	var seeded versions.Builds
	if len(need) > 0 {
		if s.BuildSeeder == nil {
			if !trusted {
				return nil, nil, report, fmt.Errorf("contract builds of %s are not verified at ledger %d (builds marker %d): "+
					"run the contract-build migration step (lightgate-relay -seed-contract-builds) or configure LIGHTGATE_RPC_URL", reg.ProtocolID, ledger, marker)
			}
		} else {
			got, err := s.seedWithRetry(ctx, need, ledger)
			if err != nil {
				if !trusted {
					return nil, nil, report, fmt.Errorf("verify contract builds of %s at ledger %d: %w", reg.ProtocolID, ledger, err)
				}
				if s.Logger != nil {
					s.Logger.Warn("contract build seeding at start failed; unverified contracts refuse on their first write",
						"adapter", reg.AdapterID, "ledger", ledger, "contracts", len(need), "error", err)
				}
			} else {
				seeded = got
			}
		}
	}
	for id, b := range seeded {
		out[id] = b
	}
	for _, id := range watched {
		role, _ := reg.Versions.RoleOf(id)
		v := BuildVerdict{Protocol: reg.ProtocolID, Contract: id, Role: string(role)}
		b, ok := out[id]
		switch {
		case !ok:
			v.Verdict = verdictUnverified
			v.Detail = "no ledger entry at or before the ledger"
		case seeded != nil && seeded[id] == b:
			v.Verdict, v.Executable, v.Ledger = verdictSeeded, b.Executable, b.Ledger
		default:
			v.Verdict, v.Executable, v.Ledger = verdictStored, b.Executable, b.Ledger
		}
		if _, bound := reg.Versions.RoleOf(id); ok && bound {
			if err := reg.Versions.Check(id, versions.Executable(b.Executable), ledger); err != nil {
				v.Verdict, v.Detail = verdictRefused, err.Error()
			}
		} else if ok {
			v.Detail = "no role bound yet: checked at its first write"
		}
		report.Entries = append(report.Entries, v)
	}
	var prior versions.Builds
	if trusted {
		prior = stored
	}
	records := state.BuildRecords(reg.Versions.Protocol(), prior, out, ledger)
	return out, records, report, nil
}

// storeForBuilds is the slice of the gold store the migration step writes.
type storeForBuilds interface {
	WriteVerifiedBuilds(ctx context.Context, cursorName, cursorKind string, ledger int64, records []bindings.ConfigRecord) error
}

var _ storeForBuilds = (*orion.Store)(nil)

// logBuildReport logs a verification report: one line per protocol, and one
// per contract that is not a trusted stored build.
func (s *Service) logBuildReport(r BuildReport) {
	if s.Logger == nil {
		return
	}
	counts := map[string]int{}
	for _, e := range r.Entries {
		counts[e.Verdict]++
		if e.Verdict != verdictStored {
			s.Logger.Info("contract build at resume", "protocol", e.Protocol, "contract", e.Contract, "role", e.Role,
				"verdict", e.Verdict, "executable", e.Executable, "entry_ledger", e.Ledger, "detail", e.Detail)
		}
	}
	s.Logger.Info("contract builds verified at resume", "protocol", r.Protocol, "ledger", r.Ledger,
		"stored_trusted", r.Trusted, "builds_marker", r.Marker, "stored", counts[verdictStored], "seeded", counts[verdictSeeded],
		"unverified", counts[verdictUnverified], "refused", counts[verdictRefused])
}

// SeedContractBuilds is the contract-build migration step, run once before
// the first enforcing start on existing gold (and after anything without
// enforcement advanced gold). At the committed cursor it reads the build of
// every watched contract of every protocol as a ledger entry (the stored
// builds are not trusted), checks each against the allow-list, and writes
// the builds with the builds marker at the cursor in one transaction. It
// does not fold and does not move the cursor. The report lists every
// contract and its verdict: a refused or unverified contract holds its
// protocol when the relay starts, and is named here first.
func (s *Service) SeedContractBuilds(ctx context.Context) ([]BuildReport, error) {
	if s.Store == nil || s.Registry == nil {
		return nil, fmt.Errorf("seed contract builds: gold store and registry are required")
	}
	if s.BuildSeeder == nil {
		return nil, fmt.Errorf("seed contract builds: a GetLedgerEntries endpoint is required (LIGHTGATE_RPC_URL)")
	}
	cursor, found, err := s.cursorStart(ctx)
	if err != nil {
		return nil, fmt.Errorf("read cursor %s: %w", s.Config.Cursor.Name, err)
	}
	if !found || cursor <= 0 {
		return nil, fmt.Errorf("seed contract builds: cursor %s does not exist; a first fold verifies builds as it goes", s.Config.Cursor.Name)
	}
	marker, _, err := s.buildsVerifiedThrough(ctx)
	if err != nil {
		return nil, err
	}
	records, err := s.Store.LoadConfig(ctx)
	if err != nil {
		return nil, err
	}
	var reports []BuildReport
	var all []bindings.ConfigRecord
	for _, reg := range s.Registry.All() {
		if reg.Versions == nil || reg.Projector == nil {
			continue
		}
		var seed *bindings.LedgerState
		if cs, ok := reg.Projector.ConfigStateful(); ok {
			kinds := map[string]struct{}{}
			for _, schema := range cs.ConfigSchema() {
				kinds[schema.Kind] = struct{}{}
			}
			var mine []bindings.ConfigRecord
			for _, rec := range records {
				if _, ok := kinds[rec.Kind]; ok {
					mine = append(mine, rec)
				}
			}
			if len(mine) > 0 {
				if seed, err = cs.HydrateConfig(mine); err != nil {
					return nil, fmt.Errorf("hydrate config %s: %w", reg.AdapterID, err)
				}
			}
		}
		stored, err := s.storedBuildsAsOf(ctx, reg.Versions.Protocol(), records, cursor)
		if err != nil {
			return nil, err
		}
		_, recs, report, err := s.verifyBuildsAt(ctx, reg, seed, stored, cursor, false, marker)
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
		all = append(all, recs...)
	}
	if err := s.Store.WriteVerifiedBuilds(ctx, s.Config.Cursor.Name, s.Config.Cursor.Kind, cursor, all); err != nil {
		return nil, fmt.Errorf("write verified builds at %d: %w", cursor, err)
	}
	for _, r := range reports {
		s.logBuildReport(r)
	}
	return reports, nil
}

// BuildReportProblems counts the contracts the reports list as refused or
// unverified.
func BuildReportProblems(reports []BuildReport) int {
	n := 0
	for _, r := range reports {
		for _, e := range r.Entries {
			if e.Verdict == verdictRefused || e.Verdict == verdictUnverified {
				n++
			}
		}
	}
	return n
}

// SeedStepOutcome is the contract-build migration step's verdict on its
// reports. A refused build fails the step: from the start it holds its
// protocol, or excludes the pools that list it. An unverified contract (no
// ledger entry at or before the cursor: it was last written after it) does
// not: its next instance write establishes its build, and only a data write
// that comes first refuses as a missing build. It is a warning, and the step
// succeeds.
func SeedStepOutcome(reports []BuildReport) (warning string, err error) {
	refused, unverified := 0, 0
	for _, r := range reports {
		for _, e := range r.Entries {
			switch e.Verdict {
			case verdictRefused:
				refused++
			case verdictUnverified:
				unverified++
			}
		}
	}
	if unverified > 0 {
		warning = fmt.Sprintf("seed contract builds: %d contract(s) unverified (last written after the cursor); "+
			"each verifies on its next instance write, and a data write before that refuses as a missing build (see the report)", unverified)
	}
	if refused > 0 {
		err = fmt.Errorf("seed contract builds: %d contract(s) refused; from the start each holds its protocol "+
			"or excludes the pools that list it (see the report)", refused)
	}
	return warning, err
}

// storedExclusionsAsOf restores a protocol's excluded contracts as of
// ledger.
func (s *Service) storedExclusionsAsOf(ctx context.Context, protocol string, _ []bindings.ConfigRecord, ledger int64) (map[string]string, error) {
	records, err := s.exclusionRecordsAsOf(ctx, ledger)
	if err != nil {
		return nil, err
	}
	return state.HydrateExclusions(protocol, records)
}

// hasStoredExclusions reports whether records hold an exclusion of reg's
// protocol.
func (s *Service) hasStoredExclusions(reg *AdapterRegistration, records []bindings.ConfigRecord) bool {
	if reg.Versions == nil {
		return false
	}
	ex, _ := state.HydrateExclusions(reg.Versions.Protocol(), records)
	return len(ex) > 0
}

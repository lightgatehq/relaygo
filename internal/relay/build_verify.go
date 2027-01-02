package relay

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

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
	// SeedError is the endpoint error when the contracts could not be read
	// (their verdict is then unverified).
	SeedError string `json:"seed_error,omitempty"`
	// GapChecked says the unverified range (builds marker, ledger] was read
	// from the ledger lake: GapChanged contracts changed their instance in it.
	GapChecked bool     `json:"gap_checked_in_lake,omitempty"`
	GapChanged []string `json:"gap_changed,omitempty"`
}

// verifyGapFromLake checks the range (marker, ledger] in the ledger lake for
// the watched contracts. It returns the builds in force at ledger: the stored
// ones, with each contract whose instance changed in the range at its last
// write and each removed one dropped. It reports false when there is no lake,
// no marker to start from, the range is too long, or the read failed.
func (s *Service) verifyGapFromLake(ctx context.Context, reg *AdapterRegistration, watched []string, stored versions.Builds, marker, ledger int64, report *BuildReport) (versions.Builds, bool) {
	if s.GapVerifier == nil || marker <= 0 || ledger <= marker || ledger-marker > s.GapVerifier.MaxGap() {
		return nil, false
	}
	changed, removed, err := s.GapVerifier.VerifyGap(ctx, watched, marker, ledger)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Warn("ledger lake check of the unverified range failed; reading the builds again at the resume point",
				"adapter", reg.AdapterID, "from", marker+1, "to", ledger, "error", err)
		}
		return nil, false
	}
	out := versions.Builds{}
	for id, b := range stored {
		out[id] = b
	}
	for id := range removed {
		delete(out, id)
	}
	for id, b := range changed {
		out[id] = b
		report.GapChanged = append(report.GapChanged, id)
	}
	for id := range removed {
		report.GapChanged = append(report.GapChanged, id)
	}
	sort.Strings(report.GapChanged)
	report.GapChecked = true
	if s.Logger != nil {
		s.Logger.Info("unverified range checked in the ledger lake", "adapter", reg.AdapterID,
			"from", marker+1, "to", ledger, "watched", len(watched), "changed", len(changed), "removed", len(removed))
	}
	return out, true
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

// checkedContracts is every contract whose build a protocol needs before it
// folds: the contracts bound to a role, its share tokens, and the contracts
// with a stored build. A WATCHED contract (a reserve asset) is not checked
// by the relay (RULE.md A1).
func checkedContracts(reg *AdapterRegistration, seed *bindings.LedgerState, stored versions.Builds) []string {
	set := map[string]struct{}{}
	for _, id := range reg.Versions.Bound() {
		set[id] = struct{}{}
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
	watched := checkedContracts(reg, seed, stored)
	storedAtStart := stored
	// A held protocol's stored builds cover it only through its hold
	// frontier, not through the marker: the range it held over is checked,
	// never trusted (RULE.md E4).
	if frontier, held, err := s.holdFrontier(ctx, reg); err != nil {
		return nil, nil, report, err
	} else if held && frontier < marker {
		marker, trusted = frontier, false
		report.Marker, report.Trusted = marker, false
	}
	if !trusted {
		// The range (marker, ledger] was folded without enforcement (a
		// rollback, a restore). When the ledger lake can read it, it is
		// checked, not skipped: a contract with no instance change there ran
		// its stored build at ledger; a changed one runs its last write.
		if checked, ok := s.verifyGapFromLake(ctx, reg, watched, stored, marker, ledger, &report); ok {
			stored, trusted = checked, true
		}
	}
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
				// No endpoint: the same as one that is down (RULE.md A6).
				// The protocol starts with these contracts unverified, so
				// their first write holds it alone; the run ends saying the
				// next start needs a seed.
				report.SeedError = fmt.Sprintf("no endpoint (LIGHTGATE_RPC_URL) and builds marker %d does not cover ledger %d", marker, ledger)
				s.needSeed = append(s.needSeed, reg.ProtocolID)
				if s.Logger != nil {
					s.Logger.Warn("contract builds are not verified at start and no endpoint can read them; unverified contracts refuse on their first write and hold this protocol",
						"adapter", reg.AdapterID, "ledger", ledger, "builds_marker", marker, "contracts", len(need))
				}
			}
		} else {
			got, err := s.seedWithRetry(ctx, need, ledger)
			if err != nil {
				// The endpoint is down (or behind). This protocol starts with
				// the contracts it could not read unverified, so their first
				// write refuses and holds this protocol alone; the other
				// protocols start. Untrusted stored builds are removed below,
				// never carried.
				report.SeedError = err.Error()
				if !trusted {
					s.needSeed = append(s.needSeed, reg.ProtocolID)
				}
				if s.Logger != nil {
					s.Logger.Warn("contract build seeding at start failed; unverified contracts refuse on their first write and hold this protocol",
						"adapter", reg.AdapterID, "ledger", ledger, "contracts", len(need), "stored_trusted", trusted, "error", err)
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
			if report.SeedError != "" {
				v.Detail = "not read: " + report.SeedError
			}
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
	if report.GapChecked {
		prior = storedAtStart
	}
	records := state.BuildRecords(reg.Versions.Protocol(), prior, out, ledger)
	if !trusted || report.GapChecked {
		// Unverified means no trusted build: a stored build that was not read
		// again here is removed at the resume point. Left in place, it would be
		// trusted by the next start (the marker moves with this one) and fold
		// a build nobody verified.
		records = append(records, state.BuildTombstones(reg.Versions.Protocol(), storedAtStart, out, ledger)...)
	}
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
	marker, markerFound, err := s.buildsVerifiedThrough(ctx)
	if err != nil {
		return nil, err
	}
	if !markerFound {
		marker = 0
	}
	// The discovered pools are bound first, as a start binds them: the step
	// verifies or names every contract the next start will check.
	if err := s.seedDiscoveredContracts(ctx); err != nil {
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
		var mine []bindings.ConfigRecord
		if cs, ok := reg.Projector.ConfigStateful(); ok {
			kinds := map[string]struct{}{}
			for _, schema := range cs.ConfigSchema() {
				kinds[schema.Kind] = struct{}{}
			}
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
		// A3: the seed binds the marker over rows written without
		// enforcement; it names them first.
		s.reportUnverifiedRows(reg, mine, marker, cursor, marker >= cursor)
		// An endpoint that is down, partial or behind is not a step failure:
		// the contracts it could not read are UNVERIFIED (exit 3), and the
		// report names the cause.
		reports = append(reports, report)
		all = append(all, recs...)
	}
	if outcome := endpointUnverified(reports); outcome != nil {
		// Nothing new was read: the step writes nothing (no builds, no
		// marker), so the next start reads them again.
		for _, r := range reports {
			s.logBuildReport(r)
		}
		return reports, outcome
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

// Exit codes of the contract-build migration step.
// (RULE.md): 0 every watched contract is trusted or unborn; 1 the step
// itself failed (database, config); 2 is left to usage errors (the flag
// package exits 2 on a bad argument); 3 contracts are unverified and none is
// refused (an endpoint down, partial or behind included); 4 a build is
// refused.
const (
	SeedExitFailed     = 1
	SeedExitUnverified = 3
	SeedExitRefused    = 4
)

// SeedRefusedError is the migration step's verdict when a build is refused:
// from the start each refused contract holds its protocol or excludes the
// pools that list it.
type SeedRefusedError struct{ Contracts []string }

func (e *SeedRefusedError) Error() string {
	return fmt.Sprintf("seed contract builds: %d contract(s) refused: %s; from the start each holds its protocol "+
		"or excludes the pools that list it (see the report)", len(e.Contracts), strings.Join(e.Contracts, ", "))
}

// SeedUnverifiedError is the migration step's verdict when no build is
// refused but some contracts have none: neither the endpoint nor the ledger
// lake could read their instance at the cursor. They carry no trusted build
// (a stored one is removed), so the first write that depends on one refuses
// and holds its protocol. The step does not pass silently: it names them and
// exits with SeedExitUnverified.
type SeedUnverifiedError struct{ Contracts []string }

func (e *SeedUnverifiedError) Error() string {
	return fmt.Sprintf("seed contract builds: %d contract(s) unverified at the cursor: %s; they have no trusted build, "+
		"and the first write that depends on one refuses and holds its protocol (configure the ledger lake to read "+
		"an instance written after the cursor, see the report)", len(e.Contracts), strings.Join(e.Contracts, ", "))
}

// SeedExitCode maps the migration step's outcome to its exit code (see the
// constants above).
func SeedExitCode(err error) int {
	var unverified *SeedUnverifiedError
	var refused *SeedRefusedError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &refused):
		return SeedExitRefused
	case errors.As(err, &unverified):
		return SeedExitUnverified
	default:
		return SeedExitFailed
	}
}

// SeedStepOutcome is the contract-build migration step's verdict on its
// reports: a *SeedRefusedError when a build is refused, else a
// *SeedUnverifiedError when contracts are unverified, else nil. The warning
// names the unverified contracts whenever there are any, refusal or not.
func SeedStepOutcome(reports []BuildReport) (warning string, err error) {
	var refused, unverified []string
	for _, r := range reports {
		for _, e := range r.Entries {
			switch e.Verdict {
			case verdictRefused:
				refused = append(refused, e.Protocol+"/"+e.Contract)
			case verdictUnverified:
				unverified = append(unverified, e.Protocol+"/"+e.Contract)
			}
		}
	}
	if len(unverified) > 0 {
		warning = (&SeedUnverifiedError{Contracts: unverified}).Error()
	}
	switch {
	case len(refused) > 0:
		return warning, &SeedRefusedError{Contracts: refused}
	case len(unverified) > 0:
		return warning, &SeedUnverifiedError{Contracts: unverified}
	}
	return warning, nil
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

// dropStoredBuildsForPinnedStart runs before a pinned start (replay with an
// explicit start ledger). Such a run folds from an empty state: every build
// it uses is verified inside the run (an instance write, or a seeded entry no
// newer than the ledger), none is restored. The builds stored before the
// start are not what the run carries, and the ledgers it skips were never
// checked, so the stored builds in force at start-1 are removed there. The
// builds marker the run advances then describes exactly the builds stored:
// nothing from before the skipped range is trusted by a later start or a
// catch-up.
func (s *Service) dropStoredBuildsForPinnedStart(ctx context.Context, startLedger int64) error {
	if s.Registry == nil || s.catchUpFor != "" || s.holdBase != "" || startLedger <= 1 {
		return nil
	}
	if s.Store == nil && s.loadConfigFn == nil {
		return nil
	}
	for _, reg := range s.Registry.All() {
		if reg.Versions == nil {
			continue
		}
		stored, err := s.storedBuildsAsOf(ctx, reg.Versions.Protocol(), nil, startLedger-1)
		if err != nil {
			return fmt.Errorf("read stored builds %s before pinned start %d: %w", reg.AdapterID, startLedger, err)
		}
		if len(stored) == 0 {
			continue
		}
		reg.startBuildRecords = append(reg.startBuildRecords, state.BuildTombstones(reg.Versions.Protocol(), stored, nil, startLedger-1)...)
		if s.Logger != nil {
			s.Logger.Info("pinned start: stored builds before the start are removed; the run verifies its own",
				"adapter", reg.AdapterID, "start_ledger", startLedger, "removed", len(stored))
		}
	}
	return nil
}

// endpointUnverified is the seed step's verdict when the endpoint failed for
// some protocol: every contract it could not read is UNVERIFIED (exit 3,
// unless another is refused: exit 4), with the endpoint's error as cause.
func endpointUnverified(reports []BuildReport) error {
	failed := false
	for _, r := range reports {
		if r.SeedError != "" {
			failed = true
		}
	}
	if !failed {
		return nil
	}
	if _, err := SeedStepOutcome(reports); err != nil {
		return err
	}
	return &SeedUnverifiedError{}
}

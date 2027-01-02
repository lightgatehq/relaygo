package relay

import (
	"errors"
	"fmt"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// NoTrustStopExitCode is the exit code of a run that stopped under RULE.md A7.
const NoTrustStopExitCode = 5

// NoTrustStopError is RULE.md A7: a run that binds no trust (RULE.md E6: a
// start past the ledger after the cursor, a window that ends before the
// cursor, a chunked run, a run that writes no gold) meets a build the list
// refuses. It may neither hold nor exclude (both are trust), so it stops
// before it writes either, and the ledgers it folded before the refusal are
// all it has committed. Only runReplay makes a Store that binds no trust;
// live mode, a resume from the cursor, a re-fold window that starts at or
// before the ledger after the cursor and ends at or past it, and a version
// hold's catch-up bind trust and hold or exclude as before.
type NoTrustStopError struct {
	Refused *versions.RefusedError
	// Why the run binds no trust (bindsNoTrust's reason).
	Why string
	// Would is what a normal run does here: "hold" or "exclude".
	Would string
	// Conflict is set for a discovered pool at an address the gate already
	// binds to another role (Refused.Role). Its build is not read: the
	// refusal is the role.
	Conflict *RoleConflict
}

// RoleConflict is a discovered contract whose address the gate already
// binds to another role.
type RoleConflict struct {
	// DiscoveredAs is the role the discovery gives it ("pool").
	DiscoveredAs versions.Role
	// Factory is the contract whose deploy discovered it.
	Factory string
	// Pools are the pools involved: the discovered pool, then each pool of
	// the folded state that lists the address.
	Pools []string
}

// noTrustRunInstead is the step the stop names, the same for every A7 stop.
const noTrustRunInstead = "Run instead: lightgate-relay run -config <relay.yaml> -seed-contract-builds (relay stopped), " +
	"then one normal start that writes gold, from the cursor, in one range"

func (e *NoTrustStopError) Error() string {
	r := e.Refused
	if c := e.Conflict; c != nil {
		return fmt.Sprintf("stopped (RULE.md A7): %s contract %s is bound as %s and discovered as %s at ledger %d "+
			"(factory %s); build not read: the refusal is its role, not a build; pools involved: %s; "+
			"this run %s and binds no trust, so it may not %s it, and nothing from ledger %d on is committed. %s",
			r.Protocol, r.Contract, r.Role, c.DiscoveredAs, r.Ledger, c.Factory, strings.Join(c.Pools, ", "),
			e.Why, e.Would, r.Ledger, noTrustRunInstead)
	}
	build := "runs build " + string(r.Executable)
	if r.Executable == "" {
		// A missing build: the ledger carries none for the contract.
		build = "has no build on record"
	}
	return fmt.Sprintf("stopped (RULE.md A7): %s contract %s (role %s) %s at ledger %d, refused (%s); "+
		"this run %s and binds no trust, so it may not %s it, and nothing from ledger %d on is committed. %s",
		r.Protocol, r.Contract, r.Role, build, r.Ledger, r.Reason, e.Why, e.Would, r.Ledger, noTrustRunInstead)
}

func (e *NoTrustStopError) Unwrap() []error { return []error{orion.ErrBindsNoTrust, e.Refused} }

// noTrustStop returns the A7 stop for refused when this run binds no trust,
// and nil when it binds trust.
func (s *Service) noTrustStop(refused *versions.RefusedError, would string) error {
	if s.Store == nil || s.Store.BindsTrust() || refused == nil {
		return nil
	}
	return &NoTrustStopError{Refused: refused, Why: s.noTrustWhy, Would: would}
}

// noTrustRoleStop is the A7 stop for a discovered contract at an address the
// gate binds to role, or nil when this run binds trust. It reads nothing:
// the pools come from the folded state in memory.
func (s *Service) noTrustRoleStop(reg *AdapterRegistration, d DiscoveredContract, role versions.Role) error {
	if s.Store == nil || s.Store.BindsTrust() {
		return nil
	}
	pools := []string{d.ContractID + " (discovered)"}
	if p := reg.priorState; p != nil {
		for _, pool := range p.Pools {
			for _, r := range pool.Reserves {
				if r.AssetID == d.ContractID {
					pools = append(pools, pool.ContractID+" (lists it)")
					break
				}
			}
		}
	}
	if pool, ok := reg.AMMShareTokens[d.ContractID]; ok {
		pools = append(pools, pool+" (its share token)")
	}
	return &NoTrustStopError{
		Refused: &versions.RefusedError{Protocol: reg.Versions.Protocol(), Contract: d.ContractID, Role: role, Ledger: d.LedgerSeq,
			Reason: "role_conflict"},
		Why: s.noTrustWhy, Would: "exclude",
		Conflict: &RoleConflict{DiscoveredAs: versions.Role(d.Kind), Factory: d.FactoryID, Pools: pools},
	}
}

// RunExitCode is the process exit code for an error the relay returned: the
// A7 stop, else the seed step's codes (1 for any other failure).
func RunExitCode(err error) int {
	var stop *NoTrustStopError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &stop):
		return NoTrustStopExitCode
	default:
		return SeedExitCode(err)
	}
}

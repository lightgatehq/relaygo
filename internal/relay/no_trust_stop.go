package relay

import (
	"errors"
	"fmt"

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
}

func (e *NoTrustStopError) Error() string {
	r := e.Refused
	build := "runs build " + string(r.Executable)
	if r.Executable == "" {
		// A discovered pool at an address bound to another role: the refusal
		// is its role, read before its build.
		build = "(build not read: the refusal is its role)"
	}
	return fmt.Sprintf("stopped (RULE.md A7): %s contract %s (role %s) %s at ledger %d, refused (%s); "+
		"this run %s and binds no trust, so it may not %s it, and nothing from ledger %d on is committed. "+
		"Run instead: lightgate-relay run -config <relay.yaml> -seed-contract-builds (relay stopped), "+
		"then one normal start that writes gold, from the cursor, in one range",
		r.Protocol, r.Contract, r.Role, build, r.Ledger, r.Reason, e.Why, e.Would, r.Ledger)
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

// Package contractversions is the relay's single source of truth for which
// contract builds it will fold: the checked-in allow-list in allowlist.yaml,
// embedded at build time.
//
// The gate itself (roles, refusal, the per-ledger check) lives in the
// adapter library's versions package and ships no hashes; approving a build
// is this relay's decision, taken on review evidence, so the list lives
// here. Each entry approves one WASM hash (or the built-in Stellar Asset
// Contract, for one named token) for one role of one protocol and cites the
// review that approved it. A hash that has only been seen on chain is not
// approved.
//
// There is no runtime override: no config key, environment variable or flag
// adds a hash or turns the check off. Approving a build is a reviewed change
// to allowlist.yaml and a new build of the relay.
package contractversions

import (
	_ "embed"
	"fmt"
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	"gopkg.in/yaml.v3"
)

//go:embed allowlist.yaml
var embedded []byte

// Entry is one approval in allowlist.yaml.
type Entry struct {
	Role         string `yaml:"role"`
	Hash         string `yaml:"hash"`
	StellarAsset bool   `yaml:"stellar_asset"`
	Contract     string `yaml:"contract"`
	Name         string `yaml:"name"`
	Class        string `yaml:"class"`
	Evidence     string `yaml:"evidence"`
}

type file struct {
	Version   int                `yaml:"version"`
	Protocols map[string][]Entry `yaml:"protocols"`
}

// Allowlist is a parsed allow-list: per protocol, the approved builds.
type Allowlist struct {
	protocols map[string][]versions.Allowance
}

// Embedded parses the checked-in allow-list. A parse error is a build defect.
func Embedded() (*Allowlist, error) { return Parse(embedded) }

// Parse reads an allow-list document. Unknown keys are rejected so a typo
// cannot silently drop an approval.
func Parse(b []byte) (*Allowlist, error) {
	var f file
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("contract-version allow-list: %w", err)
	}
	if f.Version != 1 {
		return nil, fmt.Errorf("contract-version allow-list: unsupported version %d", f.Version)
	}
	out := &Allowlist{protocols: map[string][]versions.Allowance{}}
	for protocol, entries := range f.Protocols {
		for _, e := range entries {
			out.protocols[protocol] = append(out.protocols[protocol], versions.Allowance{
				Role:         versions.Role(strings.TrimSpace(e.Role)),
				Hash:         strings.TrimSpace(e.Hash),
				StellarAsset: e.StellarAsset,
				Contract:     strings.TrimSpace(e.Contract),
				Name:         strings.TrimSpace(e.Name),
				Class:        strings.TrimSpace(e.Class),
				Evidence:     strings.TrimSpace(e.Evidence),
			})
		}
		// Validate every protocol up front, enabled or not, so a malformed
		// approval fails the build's tests rather than a later deploy.
		if len(entries) > 0 {
			if _, err := versions.NewPolicy(protocol, out.protocols[protocol]); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// FromAllowances builds an allow-list directly (tests and tools).
func FromAllowances(byProtocol map[string][]versions.Allowance) *Allowlist {
	out := &Allowlist{protocols: map[string][]versions.Allowance{}}
	for p, a := range byProtocol {
		out.protocols[p] = append([]versions.Allowance(nil), a...)
	}
	return out
}

// Policy returns the validated policy for one protocol. A protocol with no
// approvals is an error: an enabled protocol cannot start without an explicit
// allow-list.
func (a *Allowlist) Policy(protocol string) (*versions.Policy, error) {
	if a == nil {
		return nil, fmt.Errorf("contract-version allow-list is not loaded")
	}
	return versions.NewPolicy(protocol, a.protocols[protocol])
}

// Protocols lists the protocols with at least one approval, sorted.
func (a *Allowlist) Protocols() []string {
	out := make([]string, 0, len(a.protocols))
	for p, entries := range a.protocols {
		if len(entries) > 0 {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

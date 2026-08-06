// Package reconciliation computes a deterministic bidirectional full-leg
// census at one immutable ledger boundary.
package reconciliation

import (
	"fmt"
	"math/big"
	"sort"
	"strings"
)

// Identity is the complete position-leg identity. No field may be collapsed.
type Identity struct {
	Address      string `json:"address"`
	Contract     string `json:"contract"`
	Asset        string `json:"asset"`
	PositionType string `json:"position_type"`
}

// Leg is one on-chain or gold position leg at Boundary.
type Leg struct {
	Identity
	Amount   string `json:"amount"`
	Active   bool   `json:"active"`
	Boundary int64  `json:"boundary"`
}

// Input is one provenance-pinned census side.
type Input struct {
	Boundary   int64  `json:"boundary"`
	Provenance string `json:"provenance"`
	Rows       []Leg  `json:"rows"`
}

// Classification is one report row with both source legs where available.
type Classification struct {
	Class    string   `json:"class"`
	Identity Identity `json:"identity"`
	OnChain  *Leg     `json:"on_chain,omitempty"`
	Gold     *Leg     `json:"gold,omitempty"`
	Reason   string   `json:"reason,omitempty"`
}

// Summary contains every required reconciliation class.
type Summary struct {
	Matched        int `json:"matched"`
	Missing        int `json:"missing_from_gold"`
	Stale          int `json:"stale_in_gold"`
	AmountMismatch int `json:"amount_mismatch"`
	Unresolved     int `json:"unresolved"`
}

// Report is stable machine-readable census output.
type Report struct {
	Version         int              `json:"version"`
	Boundary        int64            `json:"boundary"`
	OnChainSource   string           `json:"on_chain_source"`
	GoldSource      string           `json:"gold_source"`
	Summary         Summary          `json:"summary"`
	Classifications []Classification `json:"classifications"`
}

// HasResidual reports whether the census is not a complete match.
func (r Report) HasResidual() bool {
	return r.Summary.Missing+r.Summary.Stale+r.Summary.AmountMismatch+r.Summary.Unresolved > 0
}

// Census compares active on-chain and active gold legs by the complete tuple.
// Inactive gold history is intentionally excluded from stale classification.
func Census(onChain, gold Input) (Report, error) {
	report := Report{
		Version: 1, Boundary: onChain.Boundary,
		OnChainSource: onChain.Provenance, GoldSource: gold.Provenance,
	}
	if onChain.Boundary <= 0 || gold.Boundary <= 0 || onChain.Boundary != gold.Boundary {
		return report, fmt.Errorf("census requires one positive common ledger boundary: on_chain=%d gold=%d", onChain.Boundary, gold.Boundary)
	}
	if strings.TrimSpace(onChain.Provenance) == "" || strings.TrimSpace(gold.Provenance) == "" {
		return report, fmt.Errorf("both census inputs require immutable provenance")
	}
	onMap, onIssues := index("on_chain", onChain)
	goldMap, goldIssues := index("gold", gold)
	report.Classifications = append(report.Classifications, onIssues...)
	report.Classifications = append(report.Classifications, goldIssues...)

	keys := make(map[string]Identity, len(onMap)+len(goldMap))
	for key, leg := range onMap {
		keys[key] = leg.Identity
	}
	for key, leg := range goldMap {
		keys[key] = leg.Identity
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		on, onOK := onMap[key]
		stored, goldOK := goldMap[key]
		switch {
		case onOK && goldOK:
			if !on.Active || !stored.Active {
				report.Classifications = append(report.Classifications, Classification{
					Class: "unresolved", Identity: keys[key], OnChain: &on, Gold: &stored,
					Reason: "same full tuple has incompatible active status",
				})
				continue
			}
			if amountsEqual(on.Amount, stored.Amount) {
				report.Classifications = append(report.Classifications, Classification{
					Class: "matched", Identity: keys[key], OnChain: &on, Gold: &stored,
				})
			} else {
				report.Classifications = append(report.Classifications, Classification{
					Class: "amount_mismatch", Identity: keys[key], OnChain: &on, Gold: &stored,
				})
			}
		case onOK && on.Active:
			report.Classifications = append(report.Classifications, Classification{
				Class: "missing_from_gold", Identity: keys[key], OnChain: &on,
			})
		case goldOK && stored.Active:
			report.Classifications = append(report.Classifications, Classification{
				Class: "stale_in_gold", Identity: keys[key], Gold: &stored,
			})
		}
	}
	sort.Slice(report.Classifications, func(i, j int) bool {
		a, b := report.Classifications[i], report.Classifications[j]
		if identityKey(a.Identity) != identityKey(b.Identity) {
			return identityKey(a.Identity) < identityKey(b.Identity)
		}
		return a.Class < b.Class
	})
	for _, row := range report.Classifications {
		switch row.Class {
		case "matched":
			report.Summary.Matched++
		case "missing_from_gold":
			report.Summary.Missing++
		case "stale_in_gold":
			report.Summary.Stale++
		case "amount_mismatch":
			report.Summary.AmountMismatch++
		default:
			report.Summary.Unresolved++
		}
	}
	return report, nil
}

func index(source string, input Input) (map[string]Leg, []Classification) {
	indexed := make(map[string]Leg, len(input.Rows))
	duplicates := make(map[string]struct{})
	var issues []Classification
	for _, leg := range input.Rows {
		key := identityKey(leg.Identity)
		if leg.Boundary <= 0 || leg.Boundary != input.Boundary {
			issues = append(issues, Classification{
				Class: "unresolved", Identity: leg.Identity,
				Reason: fmt.Sprintf("%s: row boundary %d does not equal positive input boundary %d", source, leg.Boundary, input.Boundary),
			})
			continue
		}
		if leg.Address == "" || leg.Contract == "" || leg.Asset == "" || leg.PositionType == "" {
			issues = append(issues, Classification{Class: "unresolved", Identity: leg.Identity, Reason: source + ": incomplete full-tuple identity"})
			continue
		}
		if _, ok := new(big.Rat).SetString(leg.Amount); !ok {
			issues = append(issues, Classification{Class: "unresolved", Identity: leg.Identity, Reason: source + ": invalid exact amount"})
			continue
		}
		if _, duplicate := duplicates[key]; duplicate {
			continue
		}
		if _, ok := indexed[key]; ok {
			issues = append(issues, Classification{
				Class: "unresolved", Identity: leg.Identity, Reason: source + ": duplicate full tuple",
			})
			delete(indexed, key)
			duplicates[key] = struct{}{}
			continue
		}
		indexed[key] = leg
	}
	return indexed, issues
}

func amountsEqual(a, b string) bool {
	ar, aOK := new(big.Rat).SetString(a)
	br, bOK := new(big.Rat).SetString(b)
	return aOK && bOK && ar.Cmp(br) == 0
}

func identityKey(identity Identity) string {
	return identity.Address + "\x00" + identity.Contract + "\x00" + identity.Asset + "\x00" + identity.PositionType
}

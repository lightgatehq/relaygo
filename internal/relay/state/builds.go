package state

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

// Verified contract builds persist as host-owned config records, through the
// same generic config engine as adapter config: one row per (protocol,
// contract) each time the gate verifies a new build for it, committed in the
// same transaction as the ledger's gold rows and cursor. A restart that
// hydrates from storage loads the latest row per contract back into
// LedgerState.Builds, so writes after the restart are checked against the
// build the contract was last seen running.

// BuildKind is the config kind of a verified-build record.
const BuildKind = "relay.contract_build"

// BuildSchema is the config table verified builds persist in.
var BuildSchema = bindings.ConfigTableSchema{
	Kind:  BuildKind,
	Table: "relay_contract_builds",
	Generated: []bindings.ConfigGeneratedColumn{
		{Name: "protocol", SQLType: "text", Expr: "payload->>'protocol'"},
		{Name: "contract_id", SQLType: "text", Expr: "payload->>'contract'"},
		{Name: "executable", SQLType: "text", Expr: "payload->>'executable'"},
	},
	Indexes: []bindings.ConfigIndex{{Name: "relay_contract_builds_protocol", Columns: []string{"protocol"}}},
}

type buildPayload struct {
	Protocol   string `json:"protocol"`
	Contract   string `json:"contract"`
	Executable string `json:"executable"`
}

func buildEntityKey(protocol, contract string) string { return protocol + "|" + contract }

// BuildRecords returns a record for every build in next that is new or
// changed relative to prior, in contract order.
func BuildRecords(protocol string, prior, next versions.Builds, ledger int64) []bindings.ConfigRecord {
	var ids []string
	for id, b := range next {
		if p, ok := prior[id]; ok && p.Executable == b.Executable {
			continue
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	out := make([]bindings.ConfigRecord, 0, len(ids))
	for _, id := range ids {
		payload, _ := json.Marshal(buildPayload{Protocol: protocol, Contract: id, Executable: next[id].Executable})
		out = append(out, bindings.ConfigRecord{Kind: BuildKind, EntityKey: buildEntityKey(protocol, id), Ledger: uint32(ledger), Payload: payload})
	}
	return out
}

// BuildTombstones returns a removal record, at ledger, for every build in
// prior that next does not carry: a stored build that could not be verified
// again. Unverified means no trusted build, so the stored one is removed
// rather than left to be trusted later (a restart, a catch-up) once the
// builds marker has moved past it.
func BuildTombstones(protocol string, prior, next versions.Builds, ledger int64) []bindings.ConfigRecord {
	var ids []string
	for id := range prior {
		if _, ok := next[id]; !ok {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := make([]bindings.ConfigRecord, 0, len(ids))
	for _, id := range ids {
		payload, _ := json.Marshal(buildPayload{Protocol: protocol, Contract: id, Executable: prior[id].Executable})
		out = append(out, bindings.ConfigRecord{Kind: BuildKind, EntityKey: buildEntityKey(protocol, id), Ledger: uint32(ledger), Removed: true, Payload: payload})
	}
	return out
}

// HydrateBuilds rebuilds one protocol's verified builds from persisted build
// records (the latest per contract), ignoring other protocols' records and
// other kinds. A record whose key and payload disagree is an error.
func HydrateBuilds(protocol string, records []bindings.ConfigRecord) (versions.Builds, error) {
	var out versions.Builds
	for _, rec := range records {
		if rec.Kind != BuildKind || rec.Removed || !strings.HasPrefix(rec.EntityKey, protocol+"|") {
			continue
		}
		var p buildPayload
		if err := json.Unmarshal(rec.Payload, &p); err != nil {
			return nil, fmt.Errorf("decode build record %s: %w", rec.EntityKey, err)
		}
		if p.Protocol != protocol || buildEntityKey(p.Protocol, p.Contract) != rec.EntityKey {
			return nil, fmt.Errorf("build record %s names protocol %q contract %q", rec.EntityKey, p.Protocol, p.Contract)
		}
		if out == nil {
			out = versions.Builds{}
		}
		out[p.Contract] = bindings.ContractBuild{Executable: p.Executable, Ledger: int64(rec.Ledger)}
	}
	return out, nil
}

package state

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// Excluded contracts persist like verified builds: one config record per
// (protocol, contract) at the ledger of the exclusion, hydrated on a
// restart, so the exclusion holds across restarts and its ledger is on
// record.

// ExclusionKind is the config kind of an excluded contract.
const ExclusionKind = "relay.contract_exclusion"

// ExclusionSchema is the config table exclusions persist in.
var ExclusionSchema = bindings.ConfigTableSchema{
	Kind:  ExclusionKind,
	Table: "relay_contract_exclusions",
	Generated: []bindings.ConfigGeneratedColumn{
		{Name: "protocol", SQLType: "text", Expr: "payload->>'protocol'"},
		{Name: "contract_id", SQLType: "text", Expr: "payload->>'contract'"},
		{Name: "reason", SQLType: "text", Expr: "payload->>'reason'"},
	},
	Indexes: []bindings.ConfigIndex{{Name: "relay_contract_exclusions_protocol", Columns: []string{"protocol"}}},
}

type exclusionPayload struct {
	Protocol string `json:"protocol"`
	Contract string `json:"contract"`
	Reason   string `json:"reason"`
}

// ExclusionRecords are the records of the contracts in next that prior did
// not exclude, at ledger.
func ExclusionRecords(protocol string, prior, next map[string]string, ledger int64) []bindings.ConfigRecord {
	var ids []string
	for id := range next {
		if _, ok := prior[id]; !ok {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := make([]bindings.ConfigRecord, 0, len(ids))
	for _, id := range ids {
		payload, _ := json.Marshal(exclusionPayload{Protocol: protocol, Contract: id, Reason: next[id]})
		out = append(out, bindings.ConfigRecord{Kind: ExclusionKind, EntityKey: buildEntityKey(protocol, id), Ledger: uint32(ledger), Payload: payload})
	}
	return out
}

// HydrateExclusions restores a protocol's excluded contracts from records.
func HydrateExclusions(protocol string, records []bindings.ConfigRecord) (map[string]string, error) {
	var out map[string]string
	for _, rec := range records {
		if rec.Kind != ExclusionKind || rec.Removed || !strings.HasPrefix(rec.EntityKey, protocol+"|") {
			continue
		}
		var p exclusionPayload
		if err := json.Unmarshal(rec.Payload, &p); err != nil {
			return nil, fmt.Errorf("decode exclusion record %s: %w", rec.EntityKey, err)
		}
		if p.Protocol != protocol || buildEntityKey(p.Protocol, p.Contract) != rec.EntityKey {
			return nil, fmt.Errorf("exclusion record %s names protocol %q contract %q", rec.EntityKey, p.Protocol, p.Contract)
		}
		if out == nil {
			out = map[string]string{}
		}
		out[p.Contract] = p.Reason
	}
	return out, nil
}

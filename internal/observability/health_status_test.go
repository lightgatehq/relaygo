package observability

import (
	"net/http"
	"net/url"
	"testing"
)

// An excluded contract is visible: the snapshot reads degraded with its
// count, and excluded=fail answers 503. held=fail stays about holds only.
func TestHealthDegradesOnExclusionAndOnHold(t *testing.T) {
	q := func(s string) url.Values { v, _ := url.ParseQuery(s); return v }
	var h HealthState
	if s := h.Snapshot(); s.Status != "" || HealthCode(s, q("held=fail&excluded=fail")) != http.StatusOK {
		t.Fatalf("healthy: %+v", s)
	}
	h.Update(func(h *HealthState) {
		h.ExcludedContracts = map[string]map[string]string{"blend": {"CPOOL": "unapproved reserve asset", "CASSET": "same"}}
	})
	s := h.Snapshot()
	if s.Status != "degraded" || s.Excluded != 2 || s.Held {
		t.Fatalf("excluded: %+v", s)
	}
	if HealthCode(s, q("excluded=fail")) != http.StatusServiceUnavailable || HealthCode(s, q("held=fail")) != http.StatusOK || HealthCode(s, nil) != http.StatusOK {
		t.Fatal("excluded: excluded=fail must 503, held=fail and a plain probe must 200")
	}
	h.Update(func(h *HealthState) { h.VersionRefusals = map[string]string{"aquarius": "refused"} })
	s = h.Snapshot()
	if !s.Held || HealthCode(s, q("held=fail")) != http.StatusServiceUnavailable {
		t.Fatalf("held: %+v", s)
	}
}

package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestReserveMappingDiagnosticMetricRegistered pins the
// lightgate_relay_position_legs_unmapped_reserve_total counter: registered
// with the bounded label set (adapter_id, reason) — pool/address/index must
// never become labels.
func TestReserveMappingDiagnosticMetricRegistered(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := NewRelayMetrics(reg)

	m.PositionLegsUnmappedReserve.WithLabelValues("blend", "unmapped_reserve_index").Inc()
	m.PositionLegsUnmappedReserve.WithLabelValues("blend", "duplicate_reserve_index").Inc()
	m.PositionLegsUnmappedReserve.WithLabelValues("blend", "unmapped_reserve_index").Inc()

	if got := testutil.ToFloat64(m.PositionLegsUnmappedReserve.WithLabelValues("blend", "unmapped_reserve_index")); got != 2 {
		t.Errorf("unmapped_reserve_index count = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.PositionLegsUnmappedReserve.WithLabelValues("blend", "duplicate_reserve_index")); got != 1 {
		t.Errorf("duplicate_reserve_index count = %v, want 1", got)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	found := false
	for _, f := range families {
		if f.GetName() != "lightgate_relay_position_legs_unmapped_reserve_total" {
			continue
		}
		found = true
		for _, metric := range f.GetMetric() {
			labels := map[string]bool{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = true
			}
			if len(labels) != 2 || !labels["adapter_id"] || !labels["reason"] {
				t.Errorf("metric labels = %v, want exactly {adapter_id, reason}", labels)
			}
		}
	}
	if !found {
		t.Error("lightgate_relay_position_legs_unmapped_reserve_total not registered")
	}
}

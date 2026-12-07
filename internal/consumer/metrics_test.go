package consumer

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestInitExportsZeroSeries(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	if n := testutil.CollectAndCount(m.Retries); n != 0 {
		t.Fatalf("before Init: %d series", n)
	}
	m.Init("logs")
	for name, c := range map[string]prometheus.Collector{"written": m.Written, "retries": m.Retries, "in_flight": m.InFlight, "write_duration": m.WriteDuration} {
		if n := testutil.CollectAndCount(c); n != 1 {
			t.Errorf("%s: %d series after Init, want 1", name, n)
		}
	}
	if v := testutil.ToFloat64(m.Retries.WithLabelValues("logs")); v != 0 {
		t.Errorf("retries = %v, want 0", v)
	}
}

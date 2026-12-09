package metrics

import (
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	h := NewLatencyHistogram()
	for i := 0; i < 10000; i++ {
		h.Observe(time.Duration(100+i) * time.Microsecond)
	}
	s := h.Snapshot()
	if s.Count != 10000 {
		t.Fatalf("count=%d", s.Count)
	}
	if s.P99 <= s.P50 {
		t.Fatalf("p99 (%v) must exceed p50 (%v)", s.P99, s.P50)
	}
	// All observations are under 12ms, so p99 must remain well under the SLO.
	if s.P99 > 15*time.Millisecond {
		t.Fatalf("p99=%v unexpectedly high", s.P99)
	}
	if s.Max < 10099*time.Microsecond {
		t.Fatalf("max=%v too low", s.Max)
	}
}

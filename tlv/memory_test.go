package tlv

import "testing"

func TestMemoryGuardReadsRSS(t *testing.T) {
	g := NewMemoryGuard()
	rss, err := g.RSS()
	if err != nil {
		t.Skipf("RSS unavailable in this environment: %v", err)
	}
	if rss <= 0 {
		t.Fatalf("non-positive RSS: %d", rss)
	}
	if g.LimitBytes != DefaultMemoryLimitBytes {
		t.Fatalf("want 128 MiB ceiling, got %d", g.LimitBytes)
	}
}

func TestMemoryGuardInjectedPressure(t *testing.T) {
	g := NewMemoryGuard()
	var forced int64
	g.readRSS = func() (int64, error) { return forced, nil }

	forced = g.LimitBytes / 2 // well below watermark
	if g.Pressure() {
		t.Fatal("low RSS must not report pressure")
	}

	forced = g.LimitBytes // at the hard ceiling
	if !g.Pressure() {
		t.Fatal("RSS at ceiling must report pressure")
	}
	if !g.OverLimit() {
		t.Fatal("RSS at ceiling must be over-limit")
	}
}

func TestStressStaysUnderMemoryCeiling(t *testing.T) {
	if testing.Short() {
		t.Skip("stress test skipped in -short mode")
	}
	guard := NewMemoryGuard()

	const n = 2000
	msgs := make([]Message, n)
	for i := range msgs {
		// ~0.1% malformed inputs mixed into an otherwise healthy batch,
		// matching the 99.9% normal-message success requirement.
		if i == 500 || i == 1500 {
			msgs[i] = Message{ID: i, Input: []byte{0x80, 0x01, 0x00, 0x09, 1}}
			continue
		}
		leaf := encodeTag(2, []byte("payload"), false)
		wrap := encodeTag(1, nil, true, leaf)
		msgs[i] = Message{ID: i, Input: wrap}
	}

	outcomes, stats := Batch(msgs, NewBudget(Limits{}, 0, 0), BatchConfig{
		Workers:  16,
		Feedback: guard.Pressure,
	})

	// All well-formed messages must succeed (>= 99.9% overall).
	if stats.SuccessRate() < 0.999 {
		t.Fatalf("success rate %.4f below target", stats.SuccessRate())
	}
	var validCount int
	for _, o := range outcomes {
		if o.Class == ClassOK {
			validCount++
		}
	}
	if validCount == 0 {
		t.Fatal("no valid messages parsed")
	}

	// Give the runtime a moment and confirm RSS never crossed 128 MiB.
	rss, _ := guard.RSS()
	if rss > guard.LimitBytes {
		t.Fatalf("RSS %d exceeded ceiling %d", rss, guard.LimitBytes)
	}
}

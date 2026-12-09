package tlv

import (
	"runtime"
	"sync/atomic"
	"testing"
)

func validMessage(n int) []byte {
	out := encodeTag(1, []byte("ok"), false)
	for i := 1; i < n; i++ {
		out = append(out, encodeTag(uint16(i+1), []byte("x"), false)...)
	}
	return out
}

func TestBatchAllSuccessAndOrdered(t *testing.T) {
	const n = 200
	msgs := make([]Message, n)
	for i := range msgs {
		msgs[i] = Message{ID: i, Input: validMessage(3)}
	}
	b := NewBudget(Limits{}, 0, 0)
	outcomes, stats := Batch(msgs, b, BatchConfig{Workers: 8})

	if len(outcomes) != n {
		t.Fatalf("want %d outcomes, got %d", n, len(outcomes))
	}
	for i, o := range outcomes {
		if o.ID != i {
			t.Fatalf("outcome order broken at %d: ID=%d", i, o.ID)
		}
		if o.Class != ClassOK {
			t.Fatalf("message %d failed: %v", i, o.Err)
		}
	}
	if stats.SuccessRate() < 0.999 {
		t.Fatalf("success rate %.4f below 0.999", stats.SuccessRate())
	}
}

func TestBatchBadInputsNeverPanic(t *testing.T) {
	bad := [][]byte{
		nil,
		{0x00},
		{0x00, 0x01, 0x00, 0x09, 1, 2},
		make([]byte, HardMaxMessageBytes+1),
		{0x80, 0x01, 0x00, 0x00}, // empty constructed container is valid
	}
	msgs := make([]Message, 40)
	for i := range msgs {
		msgs[i] = Message{ID: i, Input: bad[i%len(bad)]}
	}
	outcomes, stats := Batch(msgs, NewBudget(Limits{}, 0, 0),
		BatchConfig{Workers: 4})

	if stats.Panics != 0 {
		t.Fatalf("worker panic escaped: %d", stats.Panics)
	}
	for _, o := range outcomes {
		// Every outcome must carry a deterministic class, never a crash.
		if o.Class.String() == "unknown" {
			t.Fatal("unclassified outcome")
		}
	}
}

func TestBatchDegradationBounded(t *testing.T) {
	const workers = 10
	var pressureOn atomic.Bool
	pressureOn.Store(true) // constant resource pressure

	msgs := make([]Message, 500)
	for i := range msgs {
		msgs[i] = Message{ID: i, Input: validMessage(2)}
	}

	_, stats := Batch(msgs, NewBudget(Limits{}, 0, 0), BatchConfig{
		Workers:        workers,
		MaxDegradation: 0.20,
		Feedback:       func() bool { return pressureOn.Load() },
	})

	// With constant pressure the effective target is workers*(1-0.2)=8.
	// Observed peak must never exceed the base and must reach the floor.
	if stats.PeakWorkers > workers {
		t.Fatalf("peak %d exceeds base %d", stats.PeakWorkers, workers)
	}
	if stats.MinWorkers != 8 {
		t.Fatalf("want floor 8 (20%% drop), got %d", stats.MinWorkers)
	}
	if stats.Succeeded != len(msgs) {
		t.Fatalf("throttling must not drop messages: %d/%d",
			stats.Succeeded, len(msgs))
	}
}

func TestBatchDefaultWorkers(t *testing.T) {
	msgs := []Message{{ID: 0, Input: validMessage(1)}}
	outcomes, _ := Batch(msgs, NewBudget(Limits{}, 0, 0), BatchConfig{})
	if outcomes[0].Class != ClassOK {
		t.Fatalf("default-config batch failed: %v", outcomes[0].Err)
	}
	if runtime.NumCPU() < 1 {
		t.Fatal("runtime reports no CPUs")
	}
}

func TestBatchEmpty(t *testing.T) {
	outcomes, stats := Batch(nil, NewBudget(Limits{}, 0, 0), BatchConfig{})
	if len(outcomes) != 0 || stats.Total != 0 {
		t.Fatal("empty batch must yield empty results")
	}
}

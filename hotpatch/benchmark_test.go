package hotpatch

import (
	"context"
	"testing"
	"time"
)

// BenchmarkPrimaryOnly vs BenchmarkWithShadow quantify the cost of mirroring
// traffic. The shadow path is detached, so the per-request ns/op of the
// primary must stay flat; extra work appears as background CPU within the 20%
// shadow budget.
func BenchmarkPrimaryOnly(b *testing.B) {
	m := NewManager()
	gen := echoGen("primary", 0)
	_ = m.Register(gen, nil)
	_ = m.Promote("primary")
	b.Cleanup(func() { _ = m.Close(context.Background()) })

	req := Request{ID: "x", Payload: 1}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = m.Invoke(context.Background(), req)
	}
}

func BenchmarkWithShadow(b *testing.B) {
	m := NewManager()
	primary := echoGen("primary", 0)
	shadow := echoGen("shadow", 0)
	_ = m.Register(primary, nil)
	_ = m.Register(shadow, nil)
	_ = m.Promote("primary")
	_ = m.SetShadow("shadow")
	b.Cleanup(func() { _ = m.Close(context.Background()) })

	req := Request{ID: "x", Payload: 1}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = m.Invoke(context.Background(), req)
	}
	b.StopTimer()
	m.WaitDrained()
}

// TestShadowCPUWithin20Percent measures actual process CPU time for an
// identical workload with and without shadowing. The shadow generation runs
// identical, CPU-bound logic, so the process-CPU delta is the real surcharge;
// the SLO allows at most +20%.
func TestShadowCPUWithin20Percent(t *testing.T) {
	type run struct {
		cpu     time.Duration
		count   uint64
		shadow  uint64
		dropped uint64
	}
	measure := func(withShadow bool) run {
		opts := []Option{}
		if withShadow {
			// The SLO budgets +20% CPU for shadowing. Sample below 20% to
			// leave headroom for framework overhead; the CPU admission guard
			// adds a closed-loop backstop if utilisation spikes anyway.
			opts = append(opts,
				WithShadowSampleRate(0.1),
				WithCPUAdmission(0.8),
			)
		}
		m := NewManager(opts...)
		primary := &cpuGen{name: "primary"}
		_ = m.Register(primary, nil)
		if withShadow {
			shadow := &cpuGen{name: "shadow"}
			_ = m.Register(shadow, nil)
			_ = m.SetShadow("shadow")
		}
		_ = m.Promote("primary")
		t.Cleanup(func() { _ = m.Close(context.Background()) })

		// Fixed-duration steady state keeps rusage noise low and lets the
		// admission loop converge; compare CPU cost per primary request.
		const duration = 2 * time.Second
		start := procCPUTime(t)
		deadline := time.Now().Add(duration)
		var n uint64
		for time.Now().Before(deadline) {
			_, _ = m.Invoke(context.Background(), Request{ID: "r", Payload: int(n)})
			n++
		}
		m.WaitDrained()
		s := m.Snapshot()
		return run{
			cpu:     procCPUTime(t).Sub(start),
			count:   n,
			shadow:  s.ShadowRequests,
			dropped: s.ShadowDropped,
		}
	}

	baseline := measure(false)
	withShadow := measure(true)
	basePerReq := float64(baseline.cpu) / float64(baseline.count)
	shadowPerReq := float64(withShadow.cpu) / float64(withShadow.count)
	surcharge := (shadowPerReq - basePerReq) / basePerReq
	t.Logf("CPU/req baseline=%v shadow-mode=%v | shadow=%d (%.1f%%) dropped=%d | surcharge=%.2f%% (limit +20%%)",
		time.Duration(basePerReq), time.Duration(shadowPerReq),
		withShadow.shadow, 100*float64(withShadow.shadow)/float64(withShadow.count),
		withShadow.dropped, surcharge*100)
	if surcharge > 0.20 {
		t.Fatalf("shadow CPU surcharge %.2f%% exceeded the 20%% budget", surcharge*100)
	}
}

func procCPUTime(t *testing.T) time.Time {
	t.Helper()
	var ru unixRusage
	if err := getrusage(&ru); err != nil {
		t.Skipf("rusage unavailable: %v", err)
	}
	return time.Unix(0, ru.userNano()+ru.sysNano())
}

type cpuGen struct {
	name string
}

func (g *cpuGen) Name() string { return g.name }

// Invoke performs a fixed amount of pure CPU work (no sleeps/IO) so CPU time
// is deterministic and identical across generations.
func (g *cpuGen) Invoke(_ context.Context, req Request) (Response, error) {
	seed := int64(req.Payload.(int)) + 1
	acc := seed
	for i := int64(0); i < 200000; i++ {
		acc = (acc*1103515245 + 12345) & 0x7fffffff
	}
	return Response{Body: acc}, nil
}

func (g *cpuGen) Close(context.Context) error { return nil }

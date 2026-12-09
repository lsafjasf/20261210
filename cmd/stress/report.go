package main

import (
	"fmt"
	"os"
	"runtime"
	"time"

	"lineageengine/pkg/engine"
)

type verdict struct {
	name string
	got  float64
	want float64
	unit string
	pass bool
}

func report(e *engine.Engine, baselineCPU float64, peakRSS int64, goroutinesAtStart int, limit thresholds) {
	// Post-settle CPU sample: the load is gone, only idle engine goroutines
	// remain. Give the sampler a fresh window.
	time.Sleep(500 * time.Millisecond)
	postCPU, err := engine.ProcessCPUPercent()
	if err != nil {
		postCPU = 0
	}

	lin := e.LineageSnapshot()
	s := e.Snapshot()

	// CPU must fall back to within 110% of the idle-engine baseline. With a
	// near-zero baseline the absolute post-load value is compared directly;
	// otherwise it is normalized against the measured baseline.
	cpuLimit := limit.cpuPercent
	if baselineCPU > 1.0 {
		cpuLimit = baselineCPU * 1.10
	}

	verdicts := []verdict{
		{
			name: "detached_threads", got: float64(lin.DetachedThreads), want: 0,
			pass: lin.DetachedThreads == 0 && s.OutstandingOrphans == 0 && s.Stuck == 0,
		},
		{
			name: "post_load_cpu_percent", got: postCPU, want: limit.cpuPercent,
			unit: "%", pass: postCPU <= cpuLimit,
		},
		{
			name: "request_p99_ms", got: s.RequestP99Ms, want: limit.p99Ms,
			unit: "ms", pass: s.RequestP99Ms <= limit.p99Ms,
		},
		{
			name: "reclaim_max_ms", got: s.ReclaimMaxMs, want: limit.reapDelayMaxSec * 1000,
			unit: "ms", pass: s.ReclaimMaxMs <= limit.reapDelayMaxSec*1000,
		},
		{
			name: "peak_rss_mb", got: float64(peakRSS) / (1024 * 1024), want: limit.peakRSSMB,
			unit: "MB", pass: float64(peakRSS)/(1024*1024) <= limit.peakRSSMB,
		},
	}

	fmt.Println("\n=== SLO REPORT ===")
	fmt.Printf("baseline_cpu_percent=%.2f post_cpu_percent=%.2f\n", baselineCPU, postCPU)
	fmt.Printf("request_hist=%d all_units_completed=%d avg=%.2fms p99=%.2fms max=%.2fms\n",
		s.RequestCount, s.Completed, s.RequestAvgMs, s.RequestP99Ms, s.RequestMaxMs)
	fmt.Printf("rejected=%d inline=%d\n", s.Rejected, s.InlineRan)
	fmt.Printf("queue_wait_p99=%.2fms exec_p99=%.2fms exec_max=%.2fms\n",
		s.QueueWaitP99Ms, s.ExecP99Ms, s.ExecMaxMs)
	fmt.Printf("orphans_created=%d reclaimed=%d reclaim_p99=%.2fms reclaim_max=%.2fms deadline_missed=%d stuck=%d\n",
		s.OrphansCreated, s.OrphansReclaimed, s.ReclaimP99Ms, s.ReclaimMaxMs,
		s.ReapDeadlineMissed, s.Stuck)
	fmt.Printf("goroutines start=%d end=%d\n", goroutinesAtStart, runtime.NumGoroutine())

	allPass := true
	for _, v := range verdicts {
		status := "PASS"
		if !v.pass {
			status = "FAIL"
			allPass = false
		}
		limit := v.want
		if v.name == "post_load_cpu_percent" {
			limit = cpuLimit
		}
		fmt.Printf("[%s] %s: got=%.2f%s want<=%.2f%s\n", status, v.name, v.got, v.unit, limit, v.unit)
	}

	fmt.Println("\n=== LINEAGE (post-settle) ===")
	fmt.Printf("owners=%d live=%d orphan=%d detached=%d\n",
		len(lin.Owners), lin.PendingUnits+lin.RunningUnits, lin.OrphanUnits, lin.DetachedThreads)

	e.Shutdown()
	if !allPass {
		os.Exit(1)
	}
	fmt.Println("\nALL SLOs PASS")
}

package engine

import "runtime"

// Stats is a point-in-time metrics snapshot for SLO assertions.
type Stats struct {
	Submitted          int64   `json:"submitted"`
	Completed          int64   `json:"completed"`
	Rejected           int64   `json:"rejected"`
	InlineRan          int64   `json:"inline_ran"`
	Running            int64   `json:"running"`
	OwnersRetired      int64   `json:"owners_retired"`
	OrphansCreated     int64   `json:"orphans_created"`
	OrphansReclaimed   int64   `json:"orphans_reclaimed"`
	ReapDeadlineMissed int64   `json:"reap_deadline_missed"`
	Stuck              int64   `json:"stuck_units"`
	OutstandingOrphans int     `json:"outstanding_orphans"`
	Goroutines         int     `json:"goroutines"`
	RequestCount       int64   `json:"request_count"`
	RequestAvgMs       float64 `json:"request_avg_ms"`
	RequestP99Ms       float64 `json:"request_p99_ms"`
	RequestMaxMs       float64 `json:"request_max_ms"`
	QueueWaitP99Ms     float64 `json:"queue_wait_p99_ms"`
	ExecP99Ms          float64 `json:"exec_p99_ms"`
	ExecMaxMs          float64 `json:"exec_max_ms"`
	ReclaimP99Ms       float64 `json:"reclaim_p99_ms"`
	ReclaimMaxMs       float64 `json:"reclaim_max_ms"`
}

// Snapshot returns counters plus request and reclaim latency percentiles.
func (e *Engine) Snapshot() Stats {
	m := e.metrics
	count, avg, p99, max := e.hist.snapshot()
	_, _, waitP99, _ := e.waitHist.snapshot()
	_, _, execP99, execMax := e.execHist.snapshot()
	_, _, reclaimP99, reclaimMax := e.reclaimHist.snapshot()
	return Stats{
		Submitted:          m.submitted.Get(),
		Completed:          m.completed.Get(),
		Rejected:           m.rejected.Get(),
		InlineRan:          m.inlineRan.Get(),
		Running:            m.running.Get(),
		OwnersRetired:      m.ownersRetired.Get(),
		OrphansCreated:     m.orphansCreated.Get(),
		OrphansReclaimed:   m.orphansReclaimed.Get(),
		ReapDeadlineMissed: m.reapDeadlineMissed.Get(),
		Stuck:              m.stuck.Get(),
		OutstandingOrphans: e.reap.outstandingOrphans(),
		Goroutines:         runtime.NumGoroutine(),
		RequestCount:       count,
		RequestAvgMs:       avg,
		RequestP99Ms:       p99,
		RequestMaxMs:       max,
		QueueWaitP99Ms:     waitP99,
		ExecP99Ms:          execP99,
		ExecMaxMs:          execMax,
		ReclaimP99Ms:       reclaimP99,
		ReclaimMaxMs:       reclaimMax,
	}
}

// RequestP99 returns the end-to-end (submit to finish) p99 in milliseconds.
func (e *Engine) RequestP99() float64 { return e.hist.percentile(0.99) }

// ReclaimP99 returns the orphan-to-reclaimed p99 in milliseconds.
func (e *Engine) ReclaimP99() float64 { return e.reclaimHist.percentile(0.99) }

// ReclaimMax returns the largest observed orphan-to-reclaim delay in ms.
func (e *Engine) ReclaimMax() float64 {
	_, _, _, max := e.reclaimHist.snapshot()
	return max
}

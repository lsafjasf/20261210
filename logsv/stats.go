package logsv

import "sync/atomic"

// storeStats holds atomic counters for SLO verification.
type storeStats struct {
	putBytes      atomic.Int64 // payload bytes written by clients
	reclaimed     atomic.Int64 // segment bytes freed by GC
	garbageTotal  atomic.Int64 // bytes that became garbage (overwrite/delete/expire)
	gcPasses      atomic.Int64
	segmentsFreed atomic.Int64
}

func (st *storeStats) init() {}

// Snapshot is a point-in-time view of store metrics.
type Snapshot struct {
	LiveBytes     int64
	SegmentBytes  int64
	Reclaimed     int64
	GarbageTotal  int64
	GCPasses      int64
	SegmentsFreed int64
	NumSegments   int
}

// Stats returns current metrics. LiveBytes is derived from segment
// accounting (sum of per-segment live bytes).
func (s *Store) Stats() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	var segBytes, liveBytes int64
	for _, seg := range s.segments {
		segBytes += seg.size
		liveBytes += seg.liveBytes.Load()
	}
	return Snapshot{
		LiveBytes:     liveBytes,
		SegmentBytes:  segBytes,
		Reclaimed:     s.stats.reclaimed.Load(),
		GarbageTotal:  s.stats.garbageTotal.Load(),
		GCPasses:      s.stats.gcPasses.Load(),
		SegmentsFreed: s.stats.segmentsFreed.Load(),
		NumSegments:   len(s.segments),
	}
}

// addGarbage records n bytes becoming unreachable.
func (s *Store) addGarbage(n int64) {
	if n > 0 {
		s.stats.garbageTotal.Add(n)
	}
}

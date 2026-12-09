package server

import "runtime"

type runtimeStats struct {
	goroutines int
	heapBytes  uint64
}

func readRuntimeStats(out *runtimeStats) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	out.goroutines = runtime.NumGoroutine()
	out.heapBytes = m.HeapAlloc
}

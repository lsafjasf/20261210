package acceptance

import (
	"sync/atomic"
	"time"
)

type MemoryMonitor struct {
	peakRSSKib atomic.Int64
	stop       chan struct{}
	done       chan struct{}
}

func StartMemoryMonitor() *MemoryMonitor {
	monitor := &MemoryMonitor{stop: make(chan struct{}), done: make(chan struct{})}
	monitor.peakRSSKib.Store(parseRSSKib())
	go func() {
		defer close(monitor.done)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-monitor.stop:
				return
			case <-ticker.C:
				current := parseRSSKib()
				for {
					peak := monitor.peakRSSKib.Load()
					if current <= peak ||
						monitor.peakRSSKib.CompareAndSwap(peak, current) {
						break
					}
				}
			}
		}
	}()
	return monitor
}

func (monitor *MemoryMonitor) Stop(limitMib int) MemoryReport {
	close(monitor.stop)
	<-monitor.done
	current := parseRSSKib()
	peak := monitor.peakRSSKib.Load()
	if highWater := parsePeakRSSKib(); highWater > peak {
		peak = highWater
	}
	limitKib := int64(limitMib) * 1024
	return MemoryReport{
		LimitMib:      limitMib,
		PeakRSSKib:    peak,
		PeakRSSMib:    float64(peak) / 1024,
		CurrentRSSKib: current,
		WithinLimit:   peak <= limitKib,
	}
}

package lease

import (
	"context"
	"fmt"
	"os"
	"runtime/pprof"
	"sort"
	"sync"
	"testing"
	"time"
)

type profileConn struct{}

func (profileConn) Close() error { return nil }

func TestAcquireWaveProfile(t *testing.T) {
	f, err := os.Create("/home/hj/tmp/wave.cpu.prof")
	if err != nil {
		t.Fatal(err)
	}
	_ = pprof.StartCPUProfile(f)
	defer func() {
		pprof.StopCPUProfile()
		_ = f.Close()
	}()

	const n = 100_000
	m := NewManager(Config{MaxLeases: n, Clock: RealClock{}, Metrics: NewMetrics()})
	ctx := context.Background()
	var wg sync.WaitGroup
	lat := make([]int64, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			t0 := time.Now()
			_, err := m.Acquire(ctx, fmt.Sprintf("c-%d", i), profileConn{})
			lat[i] = time.Since(t0).Nanoseconds()
			if err != nil {
				t.Errorf("acquire %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	wall := time.Since(start)
	sorted := append([]int64(nil), lat...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	t.Logf("wall=%s p50=%s p99=%s max=%s", wall, time.Duration(sorted[n/2]), time.Duration(sorted[n*99/100]), time.Duration(sorted[n-1]))
	if err := m.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

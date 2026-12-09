// Command bench drives a ~1GiB mixed workload against the log-structured
// store and verifies the generational-GC SLOs:
//
//   - zero read errors for live keys
//   - garbage reclamation rate >= 90%
//   - foreground read p99 <= 120ms
//   - disk usage <= 1.25x live data at all times
//   - garbage reclaimed well within 5 minutes
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/example/logsv/logsv"
)

var (
	totalBytes = flag.Int64("gb", 1<<30, "total client payload bytes to write")
	dir        = flag.String("dir", "", "data directory (default: temp dir)")
	writers    = flag.Int("writers", 6, "writer goroutines")
	readers    = flag.Int("readers", 4, "reader goroutines")
)

// valueSizes is the large-object mix: 16KiB/64KiB/256KiB/1MiB.
var valueSizes = []int{16 << 10, 64 << 10, 256 << 10, 1 << 20}
var valueWeights = []int{40, 30, 20, 10}

func pickSize(r *rand.Rand) int {
	x := r.Intn(100)
	acc := 0
	for i, w := range valueWeights {
		acc += w
		if x < acc {
			return valueSizes[i]
		}
	}
	return valueSizes[0]
}

func fillValue(buf []byte, r *rand.Rand) {
	for i := 0; i+8 <= len(buf); i += 8 {
		v := r.Uint64()
		for b := 0; b < 8; b++ {
			buf[i+b] = byte(v >> (8 * b))
		}
	}
}

type latencies struct {
	mu sync.Mutex
	ns []int64
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.ns = append(l.ns, int64(d))
	l.mu.Unlock()
}

func (l *latencies) percentile(p float64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.ns) == 0 {
		return 0
	}
	cp := make([]int64, len(l.ns))
	copy(cp, l.ns)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * p)
	return time.Duration(cp[idx])
}

func main() {
	flag.Parse()
	d := *dir
	if d == "" {
		var err error
		d, err = os.MkdirTemp("", "logsv-bench-*")
		if err != nil {
			panic(err)
		}
		defer os.RemoveAll(d)
	}
	fmt.Printf("bench dir: %s\n", d)

	store, err := logsv.Open(d, &logsv.Options{
		SegmentMaxBytes: 64 << 20,
		GCInterval:      5 * time.Second,
	})
	if err != nil {
		panic(err)
	}
	defer store.Close()

	var (
		written       atomic.Int64
		readErrs      atomic.Int64
		readCount     atomic.Int64
		writeErrs     atomic.Int64
		maxRatioX1000 atomic.Int64
		stop          atomic.Bool
	)
	readLat := &latencies{}

	// Pinned live keys: never deleted or overwritten; reads must never fail.
	const pinnedKeys = 128
	pinnedVal := make([]byte, 256<<10)
	pr := rand.New(rand.NewSource(7))
	fillValue(pinnedVal, pr)
	for i := 0; i < pinnedKeys; i++ {
		if err := store.Put(fmt.Sprintf("pinned/%04d", i), pinnedVal, nil); err != nil {
			panic(err)
		}
	}

	// Disk-ratio sampler: enforces the 1.25x growth bound.
	var samplerWG sync.WaitGroup
	samplerWG.Add(1)
	go func() {
		defer samplerWG.Done()
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for !stop.Load() {
			<-t.C
			snap := store.Stats()
			if snap.LiveBytes < 64<<20 {
				continue
			}
			ratio := int64(float64(snap.SegmentBytes) / float64(snap.LiveBytes) * 1000)
			for {
				cur := maxRatioX1000.Load()
				if ratio <= cur || maxRatioX1000.CompareAndSwap(cur, ratio) {
					break
				}
			}
		}
	}()

	// Readers hammer the pinned live keys.
	var readerWG sync.WaitGroup
	for i := 0; i < *readers; i++ {
		readerWG.Add(1)
		go func(id int) {
			defer readerWG.Done()
			r := rand.New(rand.NewSource(int64(id)))
			for !stop.Load() {
				k := fmt.Sprintf("pinned/%04d", r.Intn(pinnedKeys))
				start := time.Now()
				_, err := store.Get(k)
				readLat.add(time.Since(start))
				readCount.Add(1)
				if err != nil {
					readErrs.Add(1)
				}
			}
		}(i)
	}

	// Writers run the mixed workload until totalBytes is reached.
	var writerWG sync.WaitGroup
	keySeq := atomic.Int64{}
	for i := 0; i < *writers; i++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			r := rand.New(rand.NewSource(int64(100 + id)))
			for written.Load() < *totalBytes {
				op := r.Intn(100)
				size := pickSize(r)
				switch {
				case op < 45: // new key
					buf := make([]byte, size)
					fillValue(buf, r)
					key := fmt.Sprintf("obj/%d/%d", id, keySeq.Add(1))
					var opts *logsv.PutOptions
					if r.Intn(100) < 15 {
						opts = &logsv.PutOptions{TTL: time.Duration(5+r.Intn(25)) * time.Second}
					}
					if err := store.Put(key, buf, opts); err != nil {
						writeErrs.Add(1)
					} else {
						written.Add(int64(size))
					}
				case op < 70: // overwrite an existing key
					n := keySeq.Load()
					if n == 0 {
						continue
					}
					buf := make([]byte, size)
					fillValue(buf, r)
					key := fmt.Sprintf("obj/%d/%d", r.Intn(*writers), 1+r.Int63n(n))
					if err := store.Put(key, buf, nil); err == nil {
						written.Add(int64(size))
					} else {
						writeErrs.Add(1)
					}
				case op < 90: // read a (possibly live) key
					n := keySeq.Load()
					if n == 0 {
						continue
					}
					key := fmt.Sprintf("obj/%d/%d", r.Intn(*writers), 1+r.Int63n(n))
					store.Get(key) // result ignored; SLO reads use pinned keys
				default: // delete
					n := keySeq.Load()
					if n == 0 {
						continue
					}
					key := fmt.Sprintf("obj/%d/%d", r.Intn(*writers), 1+r.Int63n(n))
					store.Delete(key)
				}
			}
		}(i)
	}

	start := time.Now()
	writerWG.Wait()
	loadDur := time.Since(start)
	stop.Store(true)
	readerWG.Wait()
	samplerWG.Wait()

	fmt.Printf("load phase: %s, payload written: %.2f GiB\n",
		loadDur.Round(time.Millisecond), float64(written.Load())/float64(int64(1)<<30))

	// Settle phase: GC may lag up to 5 minutes; poll until the reclamation
	// SLO is met or the window closes.
	settleStart := time.Now()
	var finalSnap logsv.Snapshot
	settled := false
	for time.Since(settleStart) < 5*time.Minute {
		finalSnap = store.Stats()
		rate := 0.0
		if finalSnap.GarbageTotal > 0 {
			rate = float64(finalSnap.Reclaimed) / float64(finalSnap.GarbageTotal)
		}
		if rate >= 0.90 {
			settled = true
			break
		}
		time.Sleep(2 * time.Second)
	}
	finalSnap = store.Stats()
	settleDur := time.Since(settleStart)

	p99 := readLat.percentile(0.99)
	reclaimRate := 0.0
	if finalSnap.GarbageTotal > 0 {
		reclaimRate = float64(finalSnap.Reclaimed) / float64(finalSnap.GarbageTotal)
	}
	maxRatio := float64(maxRatioX1000.Load()) / 1000

	fmt.Println("---- SLO report ----")
	fmt.Printf("live read errors:      %d / %d reads\n", readErrs.Load(), readCount.Load())
	fmt.Printf("write errors:          %d\n", writeErrs.Load())
	fmt.Printf("read p99:              %s (SLO <= 120ms)\n", p99.Round(time.Microsecond))
	fmt.Printf("reclaim rate:          %.2f%% (SLO >= 90%%)\n", reclaimRate*100)
	fmt.Printf("max disk/live ratio:   %.3f (SLO <= 1.25)\n", maxRatio)
	fmt.Printf("final segment bytes:   %.2f GiB, live: %.2f GiB\n",
		float64(finalSnap.SegmentBytes)/float64(int64(1)<<30),
		float64(finalSnap.LiveBytes)/float64(int64(1)<<30))
	fmt.Printf("gc passes:             %d, segments freed: %d\n",
		finalSnap.GCPasses, finalSnap.SegmentsFreed)
	fmt.Printf("settle time:           %s (limit 5m0s)\n", settleDur.Round(time.Second))

	failed := false
	check := func(name string, ok bool) {
		if !ok {
			failed = true
			fmt.Printf("FAIL: %s\n", name)
		}
	}
	check("zero live read errors", readErrs.Load() == 0)
	check("zero write errors", writeErrs.Load() == 0)
	check("read p99 <= 120ms", p99 <= 120*time.Millisecond)
	check("reclaim rate >= 90%", reclaimRate >= 0.90)
	check("disk growth <= 25%", maxRatio <= 1.25)
	check("settled within 5 minutes", settled)
	if failed {
		os.Exit(1)
	}
	fmt.Println("ALL SLOs PASSED")
}

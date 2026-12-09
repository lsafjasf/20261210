package tlv

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// DefaultMemoryLimitBytes is the product memory ceiling: 128 MiB.
const DefaultMemoryLimitBytes = 128 << 20

// MemoryGuard reports resource pressure from live process RSS. It is safe
// for concurrent use and cheap enough to poll every millisecond.
type MemoryGuard struct {
	// LimitBytes is the RSS ceiling; pressure starts at Watermark of it.
	LimitBytes int64
	// Watermark is the fraction of LimitBytes that triggers throttling.
	Watermark float64

	readRSS func() (int64, error)
}

// NewMemoryGuard builds a guard with the 128 MiB ceiling and a default
// 0.85 watermark so throttling starts before the hard limit is reached.
func NewMemoryGuard() *MemoryGuard {
	return &MemoryGuard{
		LimitBytes: DefaultMemoryLimitBytes,
		Watermark:  0.85,
		readRSS:    readProcessRSS,
	}
}

// Pressure is a BatchConfig.Feedback callback. It returns true when RSS
// crosses the watermark and also forces a GC pass to return transient
// allocations before throttling workers.
func (g *MemoryGuard) Pressure() bool {
	rss, err := g.readRSS()
	if err != nil {
		return false
	}
	threshold := int64(float64(g.LimitBytes) * g.Watermark)
	if rss >= threshold {
		runtime.GC()
		rss, _ = g.readRSS()
	}
	return rss >= threshold
}

// OverLimit reports whether RSS has reached the hard 128 MiB ceiling.
func (g *MemoryGuard) OverLimit() bool {
	rss, err := g.readRSS()
	if err != nil {
		return false
	}
	return rss >= g.LimitBytes
}

// RSS returns the current resident set size in bytes.
func (g *MemoryGuard) RSS() (int64, error) { return g.readRSS() }

// readProcessRSS reads VmRSS from /proc on Linux.
func readProcessRSS() (int64, error) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, os.ErrInvalid
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0, err
		}
		return kb * 1024, nil
	}
	return 0, scanner.Err()
}

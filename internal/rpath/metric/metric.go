// Package metric measures sampler overhead and target memory without using
// external profiling tools.
package metric

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Report is the JSON shape written to run-metrics.json.
type Report struct {
	Reason            string    `json:"reason"`
	At                time.Time `json:"at"`
	ElapsedMS         int64     `json:"elapsed_ms"`
	Events            int64     `json:"events"`
	TargetPID         int       `json:"target_pid"`
	TargetThreads     int       `json:"target_threads"`
	TargetRSSMB       float64   `json:"target_rss_mb"`
	TargetRSSDeltaMB  float64   `json:"target_rss_delta_mb"`
	SamplerCPUPercent float64   `json:"sampler_cpu_percent"`
	SamplerRSSMB      float64   `json:"sampler_rss_mb"`
	TracedThreads     int       `json:"traced_threads"`
}

// Sampler records process CPU ticks from /proc/self/stat.
type Sampler struct {
	start      time.Time
	startTicks int64
}

// NewSampler starts an overhead measurement.
func NewSampler() *Sampler {
	return &Sampler{start: time.Now(), startTicks: selfCPUTicks()}
}

// CPUPercent returns average whole-process CPU use since start.
func (s *Sampler) CPUPercent() float64 {
	elapsed := time.Since(s.start).Seconds()
	if elapsed <= 0 {
		return 0
	}
	delta := selfCPUTicks() - s.startTicks
	if delta < 0 {
		delta = 0
	}
	return float64(delta) / 100.0 / elapsed * 100.0
}

// ElapsedMS returns wall milliseconds since sampling started.
func (s *Sampler) ElapsedMS() int64 {
	return time.Since(s.start).Milliseconds()
}

// RSSMB reads resident memory for pid. A missing process returns zero.
func RSSMB(pid int) float64 {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kib, err := strconv.ParseFloat(fields[1], 64)
				if err == nil {
					return kib / 1024.0
				}
			}
		}
	}
	return 0
}

// SelfRSSMB returns the sampler's current RSS in MiB.
func SelfRSSMB() float64 { return RSSMB(os.Getpid()) }

func selfCPUTicks() int64 {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	text := string(data)
	closeParen := strings.LastIndexByte(text, ')')
	if closeParen < 0 || closeParen+2 >= len(text) {
		return 0
	}
	fields := strings.Fields(text[closeParen+2:])
	if len(fields) < 13 {
		return 0
	}
	utime, _ := strconv.ParseInt(fields[11], 10, 64)
	stime, _ := strconv.ParseInt(fields[12], 10, 64)
	return utime + stime
}

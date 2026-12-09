//go:build linux

package engine

import (
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	procMu       sync.Mutex
	lastCPUTicks float64
	lastCPUTime  time.Time
	clockTicks   = 100.0 // _SC_CLK_TCK on Linux/amd64
)

func readProcStat() (ticks float64, rssBytes int64, err error) {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, 0, err
	}
	// comm may contain spaces/parens; cut at the last ')'.
	s := string(data)
	closeIdx := strings.LastIndex(s, ")")
	fields := strings.Fields(s[closeIdx+2:])
	// Field layout after comm: state(0) ppid pgrp ... utime=11, stime=12,
	// ... rss=21 (0-based within this slice).
	if len(fields) < 22 {
		return 0, 0, os.ErrInvalid
	}
	utime, _ := strconv.ParseFloat(fields[11], 64)
	stime, _ := strconv.ParseFloat(fields[12], 64)
	rssPages, _ := strconv.ParseInt(fields[21], 10, 64)
	pageSize := int64(4096)
	return utime + stime, rssPages * pageSize, nil
}

// ProcessCPUPercent returns process CPU usage as a percentage of one core
// (e.g. 110 means 1.1 cores), measured since the previous call.
func ProcessCPUPercent() (float64, error) {
	ticks, _, err := readProcStat()
	if err != nil {
		return 0, err
	}
	procMu.Lock()
	defer procMu.Unlock()
	now := time.Now()
	if lastCPUTime.IsZero() {
		lastCPUTicks = ticks
		lastCPUTime = now
		return 0, nil
	}
	dt := now.Sub(lastCPUTime).Seconds()
	dticks := ticks - lastCPUTicks
	lastCPUTicks = ticks
	lastCPUTime = now
	if dt <= 0 {
		return 0, nil
	}
	return (dticks / clockTicks) / dt * 100.0, nil
}

// ProcessRSSBytes returns current resident set size in bytes.
func ProcessRSSBytes() (int64, error) {
	_, rss, err := readProcStat()
	return rss, err
}

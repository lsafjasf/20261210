package metrics

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

// RSSBytes returns current resident set size in bytes, read from /proc.
func RSSBytes() int64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return rssViaSysinfo()
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	var ps int64 = 4096
	if sc := int64(syscall.Getpagesize()); sc > 0 {
		ps = sc
	}
	return pages * ps
}

func rssViaSysinfo() int64 {
	// Fallback for non-Linux hosts; ru_maxrss is a high-water mark only.
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return ru.Maxrss * 1024
}

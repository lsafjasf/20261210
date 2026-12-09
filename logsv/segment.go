package logsv

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
)

// Generation of a segment. Data written by clients starts in GenYoung;
// data that survives a collection is rewritten into GenOld segments.
type generation int

const (
	GenYoung generation = iota
	GenOld
)

func (g generation) String() string {
	if g == GenOld {
		return "old"
	}
	return "young"
}

// segment is one append-only log file plus its live-byte accounting.
type segment struct {
	id   uint64
	gen  generation
	path string

	file *os.File
	size int64 // bytes written so far (== next append offset)

	liveBytes      atomic.Int64 // bytes still referenced by the index
	earliestExpiry atomic.Int64 // min expiresAt in segment, 0 = none
	moved          atomic.Int64 // live bytes copied out during collection
	collecting     atomic.Bool  // a GC pass is working on this segment
	dead           atomic.Bool  // file removed from disk
}

// noteExpiry records a record's expiry time if it is the earliest so far.
func (s *segment) noteExpiry(expiresAt int64) {
	if expiresAt == 0 {
		return
	}
	for {
		cur := s.earliestExpiry.Load()
		if cur != 0 && cur <= expiresAt {
			return
		}
		if s.earliestExpiry.CompareAndSwap(cur, expiresAt) {
			return
		}
	}
}

// hasExpiredData reports whether the segment may contain expired records.
func (s *segment) hasExpiredData(now int64) bool {
	e := s.earliestExpiry.Load()
	return e != 0 && now >= e
}

func (s *segment) garbageBytes() int64 {
	g := s.size - s.liveBytes.Load()
	if g < 0 {
		return 0
	}
	return g
}

func (s *segment) garbageRatio() float64 {
	if s.size == 0 {
		return 0
	}
	return float64(s.garbageBytes()) / float64(s.size)
}

func segmentFileName(id uint64, gen generation) string {
	return fmt.Sprintf("seg-%06d-%s.log", id, gen)
}

func parseSegmentFileName(name string) (uint64, generation, bool) {
	if !strings.HasPrefix(name, "seg-") || !strings.HasSuffix(name, ".log") {
		return 0, 0, false
	}
	core := strings.TrimSuffix(strings.TrimPrefix(name, "seg-"), ".log")
	parts := strings.Split(core, "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	id, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	var gen generation
	switch parts[1] {
	case "young":
		gen = GenYoung
	case "old":
		gen = GenOld
	default:
		return 0, 0, false
	}
	return id, gen, true
}

// listSegmentFiles returns the segment ids present in dir, sorted ascending.
func listSegmentFiles(dir string) ([]uint64, []generation, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	var ids []uint64
	var gens []generation
	for _, e := range entries {
		if id, gen, ok := parseSegmentFileName(e.Name()); ok {
			ids = append(ids, id)
			gens = append(gens, gen)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	// keep gens aligned with sorted ids
	gmap := make(map[uint64]generation, len(ids))
	for i, id := range ids {
		_ = i
		_ = id
	}
	for _, e := range entries {
		if id, gen, ok := parseSegmentFileName(e.Name()); ok {
			gmap[id] = gen
		}
	}
	gens = gens[:0]
	for _, id := range ids {
		gens = append(gens, gmap[id])
	}
	return ids, gens, nil
}

func openSegment(dir string, id uint64, gen generation, write bool) (*segment, error) {
	path := filepath.Join(dir, segmentFileName(id, gen))
	flag := os.O_RDWR
	if write {
		flag = os.O_CREATE | os.O_RDWR | os.O_APPEND
	}
	f, err := os.OpenFile(path, flag, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &segment{id: id, gen: gen, path: path, file: f, size: st.Size()}, nil
}

func (s *segment) close() { s.file.Close() }

func (s *segment) remove() {
	s.file.Close()
	os.Remove(s.path)
	s.dead.Store(true)
}

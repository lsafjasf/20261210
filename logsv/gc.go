package logsv

import (
	"bufio"
	"os"
	"sort"
	"time"
)

// gcLoop is the background collector. It wakes on GCInterval, on explicit
// triggers (disk pressure), and keeps garbage within the 5-minute bound.
func (s *Store) gcLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.opts.GCInterval)
	pressure := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	defer pressure.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-t.C:
			s.collectOnce(false)
		case <-s.gcTrigger:
			s.collectOnce(true)
		case <-pressure.C:
			if s.diskOverBudget() {
				s.collectOnce(true)
			}
		}
	}
}

// triggerGC asks the collector to run soon (non-blocking).
func (s *Store) triggerGC() {
	select {
	case s.gcTrigger <- struct{}{}:
	default:
	}
}

func (s *Store) diskOverBudget() bool {
	snap := s.Stats()
	budget := float64(snap.LiveBytes) * s.opts.DiskBudgetRatio
	if budget < 32<<20 {
		budget = 32 << 20 // small-store floor
	}
	return float64(snap.SegmentBytes) > budget
}

// candidate pairs a segment with its garbage ratio at selection time.
type candidate struct {
	seg   *segment
	ratio float64
}

// collectOnce runs one collection pass. When forced (disk pressure) it
// lowers admission thresholds until the projected reclamation brings disk
// usage back under budget.
func (s *Store) collectOnce(forced bool) {
	s.gcMu.Lock()
	defer s.gcMu.Unlock()
	s.stats.gcPasses.Add(1)
	s.rotateActiveIfGarbage()
	cands, overBudget := s.selectCandidates(forced)
	if len(cands) == 0 {
		s.collectStraggler()
		return
	}
	// Collect oldest-first so tombstones can be dropped safely.
	sort.Slice(cands, func(i, j int) bool { return cands[i].seg.id < cands[j].seg.id })
	for _, c := range cands {
		s.collectSegment(c.seg)
	}
	if overBudget {
		s.triggerGC() // keep going until under budget
	}
}

// rotateActiveIfGarbage seals the active segment when it holds enough
// garbage to be worth collecting, making it eligible for the next pass.
func (s *Store) rotateActiveIfGarbage() {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.active
	if a == nil || a.size < 4<<20 {
		return
	}
	if a.garbageRatio() < s.opts.YoungGarbageRatio {
		return
	}
	a.file.Sync()
	id := s.nextID
	s.nextID++
	seg, err := openSegment(s.dir, id, GenYoung, true)
	if err != nil {
		return
	}
	s.segments[id] = seg
	s.active = seg
}

// collectStraggler handles the idle case: no segment crosses its
// generation threshold, but garbage still lingers. Collect the segments
// with the most garbage (down to a low floor) until residual garbage is
// small relative to live data, so long-term reclamation converges without
// rewriting cold data wholesale.
func (s *Store) collectStraggler() {
	for i := 0; i < 8; i++ {
		snap := s.Stats()
		residual := snap.SegmentBytes - snap.LiveBytes
		if residual <= snap.LiveBytes/32 || residual < 8<<20 {
			return
		}
		s.mu.Lock()
		var best *segment
		for _, seg := range s.segments {
			if seg == s.active || seg == s.gcActive || seg.dead.Load() || seg.collecting.Load() {
				continue
			}
			if best == nil || seg.garbageBytes() > best.garbageBytes() {
				best = seg
			}
		}
		s.mu.Unlock()
		if best == nil {
			return
		}
		if best.garbageBytes() < 1<<20 || best.garbageRatio() < 0.02 {
			return
		}
		s.collectSegment(best)
	}
}

func (s *Store) selectCandidates(forced bool) ([]candidate, bool) {
	s.mu.Lock()
	segs := make([]*segment, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg != s.active && seg != s.gcActive && !seg.dead.Load() && !seg.collecting.Load() {
			segs = append(segs, seg)
		}
	}
	s.mu.Unlock()

	var out []candidate
	now := nowNano()
	for _, seg := range segs {
		r := seg.garbageRatio()
		threshold := s.opts.YoungGarbageRatio
		if seg.gen == GenOld {
			threshold = s.opts.OldGarbageRatio
		}
		if r >= threshold || seg.hasExpiredData(now) {
			out = append(out, candidate{seg, r})
		}
	}
	overBudget := s.diskOverBudget()
	if overBudget {
		// Admit additional segments, most-garbage-first, until projected
		// free space brings us under the budget.
		snap := s.Stats()
		budget := float64(snap.LiveBytes) * s.opts.DiskBudgetRatio
		excess := float64(snap.SegmentBytes) - budget
		selected := make(map[uint64]bool, len(out))
		var projected float64
		for _, c := range out {
			selected[c.seg.id] = true
			projected += float64(c.seg.garbageBytes())
		}
		rest := make([]candidate, 0, len(segs))
		for _, seg := range segs {
			if !selected[seg.id] {
				rest = append(rest, candidate{seg, seg.garbageRatio()})
			}
		}
		sort.Slice(rest, func(i, j int) bool { return rest[i].ratio > rest[j].ratio })
		for _, c := range rest {
			if projected >= excess {
				break
			}
			if c.ratio <= 0 {
				break
			}
			out = append(out, c)
			projected += float64(c.seg.garbageBytes())
		}
	}
	return out, overBudget
}

// collectSegment rewrites the live records of seg into the old-generation
// output segment, then removes seg's file.
func (s *Store) collectSegment(seg *segment) {
	if !seg.collecting.CompareAndSwap(false, true) {
		return
	}
	defer seg.collecting.Store(false)
	f, err := os.Open(seg.path)
	if err != nil {
		return
	}
	defer f.Close()

	now := nowNano()
	br := bufio.NewReaderSize(f, 1<<20)
	seg.moved.Store(0)
	var hdr [recordHeader]byte
	var scratch []byte
	var off int64
	for {
		if _, err := readFull(br, hdr[:]); err != nil {
			break
		}
		keyLen, valLen, ok := parseHeaderLens(hdr[:])
		if !ok {
			break
		}
		total := encodedLen(keyLen, valLen)
		if cap(scratch) < total {
			scratch = make([]byte, total)
		}
		buf := scratch[:total]
		copy(buf, hdr[:])
		if _, err := readFull(br, buf[recordHeader:]); err != nil {
			break
		}
		rec, _, derr := decodeRecordFrom(buf)
		if derr != nil {
			break
		}
		s.processGCRecord(seg, rec, off, int32(total), now)
		off += int64(total)
	}

	// Remove the segment. Reclaimed garbage is the segment's size minus
	// the live bytes that were copied out and still occupy disk elsewhere.
	s.mu.Lock()
	delete(s.segments, seg.id)
	s.mu.Unlock()
	freed := seg.size - seg.moved.Load()
	if freed < 0 {
		freed = 0
	}
	seg.remove()
	s.stats.reclaimed.Add(freed)
	s.stats.segmentsFreed.Add(1)
}

// processGCRecord decides the fate of one record during collection.
func (s *Store) processGCRecord(seg *segment, rec *record, off int64, total int32, now int64) {
	key := string(rec.key)
	sh := s.shardOf(key)

	if rec.tombstone {
		// Drop the tombstone only when no older segment can still hold a
		// copy of this key (recovery replays in id order).
		if s.hasOlderSegment(seg.id) {
			s.gcMoveTombstone(seg, rec, total)
		} else {
			seg.liveBytes.Add(-int64(total))
			s.addGarbage(int64(total))
		}
		return
	}

	sh.mu.RLock()
	ent := sh.m[key]
	live := ent != nil && ent.segID == seg.id && ent.offset == off
	expired := ent != nil && ent.expired(now)
	sh.mu.RUnlock()

	switch {
	case !live:
		// Superseded or deleted; noteStale already accounted it.
	case expired:
		sh.mu.Lock()
		if cur := sh.m[key]; cur != nil && cur.segID == seg.id && cur.offset == off {
			delete(sh.m, key)
			seg.liveBytes.Add(-int64(total))
			s.addGarbage(int64(total))
		}
		sh.mu.Unlock()
	default:
		s.gcRewrite(seg, rec, off, total, sh, key)
	}
}

// gcMoveTombstone carries a tombstone into the old-generation segment.
// Tombstones have no index entry, so no index update is needed.
func (s *Store) gcMoveTombstone(seg *segment, rec *record, total int32) {
	dst, _, ok := s.gcAppend(rec, total)
	if !ok {
		return
	}
	dst.liveBytes.Add(int64(total))
	seg.liveBytes.Add(-int64(total))
	seg.moved.Add(int64(total))
}

// gcAppend writes rec into the old-generation output segment.
// Uses s.gcBuf, which is private to the serialized collector.
func (s *Store) gcAppend(rec *record, total int32) (*segment, int64, bool) {
	if cap(s.gcBuf) < int(total) {
		s.gcBuf = make([]byte, total)
	}
	buf := s.gcBuf[:total]
	encodeRecord(buf, rec)

	s.mu.Lock()
	if s.gcActive == nil || s.gcActive.size+int64(total) > s.opts.SegmentMaxBytes {
		if err := s.rotateGCLocked(); err != nil {
			s.mu.Unlock()
			return nil, 0, false
		}
	}
	dst := s.gcActive
	newOff := dst.size
	if _, err := dst.file.Write(buf); err != nil {
		s.mu.Unlock()
		return nil, 0, false
	}
	dst.size += int64(total)
	dst.noteExpiry(rec.expiresAt)
	s.mu.Unlock()
	return dst, newOff, true
}

// gcRewrite copies a still-live record into the old-generation segment and
// atomically repoints the index if it still references the old location.
func (s *Store) gcRewrite(seg *segment, rec *record, off int64, total int32, sh *shard, key string) {
	dst, newOff, ok := s.gcAppend(rec, total)
	if !ok {
		return
	}

	sh.mu.Lock()
	if cur := sh.m[key]; cur != nil && cur.segID == seg.id && cur.offset == off {
		sh.m[key] = &indexEntry{
			segID:     dst.id,
			offset:    newOff,
			totalLen:  total,
			expiresAt: rec.expiresAt,
		}
		dst.liveBytes.Add(int64(total))
		seg.liveBytes.Add(-int64(total))
		seg.moved.Add(int64(total))
	} else {
		// Lost a race with a concurrent write: the copy is garbage.
		s.addGarbage(int64(total))
	}
	sh.mu.Unlock()
}

// hasOlderSegment reports whether any non-removed segment has id < minID.
func (s *Store) hasOlderSegment(minID uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.segments {
		if id < minID {
			return true
		}
	}
	return false
}

// rotateGCLocked seals the current GC output segment and opens a new
// old-generation one. Caller holds s.mu.
func (s *Store) rotateGCLocked() error {
	if s.gcActive != nil {
		s.gcActive.file.Sync()
	}
	id := s.nextID
	s.nextID++
	seg, err := openSegment(s.dir, id, GenOld, true)
	if err != nil {
		return err
	}
	s.segments[id] = seg
	s.gcActive = seg
	return nil
}

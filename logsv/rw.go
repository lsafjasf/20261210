package logsv

import (
	"time"
)

// PutOptions carries per-write settings.
type PutOptions struct {
	// TTL, if > 0, makes the value expire TTL from now. Expired values read
	// as ErrNotFound and are reclaimed by the collector.
	TTL time.Duration
}

// Put stores value under key. A nil opts means no expiry.
func (s *Store) Put(key string, value []byte, opts *PutOptions) error {
	if s.isClosed() {
		return ErrClosed
	}
	var expiresAt int64
	if opts != nil && opts.TTL > 0 {
		expiresAt = nowNano() + int64(opts.TTL)
	}
	rec := &record{key: []byte(key), value: value, expiresAt: expiresAt}
	return s.appendRecord(rec)
}

// Delete removes key, writing a tombstone so older segments stay
// consistent after recovery.
func (s *Store) Delete(key string) error {
	if s.isClosed() {
		return ErrClosed
	}
	rec := &record{key: []byte(key), tombstone: true}
	return s.appendRecord(rec)
}

// Get returns the live value for key, or ErrNotFound.
func (s *Store) Get(key string) ([]byte, error) {
	if s.isClosed() {
		return nil, ErrClosed
	}
	sh := s.shardOf(key)
	sh.mu.RLock()
	entPtr := sh.m[key]
	var ent indexEntry
	if entPtr != nil {
		ent = *entPtr
	}
	sh.mu.RUnlock()
	if entPtr == nil {
		return nil, ErrNotFound
	}
	now := nowNano()
	if ent.expired(now) {
		return nil, ErrNotFound
	}
	s.mu.RLock()
	seg := s.segments[ent.segID]
	s.mu.RUnlock()
	if seg == nil {
		return nil, ErrNotFound
	}
	rec, err := readRecordAt(seg.file, ent.offset, int(ent.totalLen))
	if err != nil {
		return nil, err
	}
	if rec.tombstone || string(rec.key) != key {
		return nil, ErrNotFound
	}
	out := make([]byte, len(rec.value))
	copy(out, rec.value)
	return out, nil
}

// appendRecord encodes rec into the active segment and updates the index.
func (s *Store) appendRecord(rec *record) error {
	total := encodedLen(len(rec.key), len(rec.value))
	buf := make([]byte, total)
	encodeRecord(buf, rec)

	s.enforceDiskBudget()

	s.mu.Lock()
	if s.active.size+int64(total) > s.opts.SegmentMaxBytes && s.active.size > 0 {
		if err := s.rotateLocked(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	seg := s.active
	off := seg.size
	if _, err := seg.file.Write(buf); err != nil {
		s.mu.Unlock()
		return err
	}
	seg.size += int64(total)
	seg.noteExpiry(rec.expiresAt)
	if s.opts.SyncWrites {
		seg.file.Sync()
	}
	s.mu.Unlock()

	key := string(rec.key)
	sh := s.shardOf(key)
	sh.mu.Lock()
	old := sh.m[key]
	if rec.tombstone {
		delete(sh.m, key)
	} else {
		sh.m[key] = &indexEntry{
			segID:     seg.id,
			offset:    off,
			totalLen:  int32(total),
			expiresAt: rec.expiresAt,
		}
		seg.liveBytes.Add(int64(total))
	}
	if old != nil {
		if oldSeg := s.segmentByID(old.segID); oldSeg != nil {
			oldSeg.liveBytes.Add(-int64(old.totalLen))
			s.addGarbage(int64(old.totalLen))
		}
	}
	sh.mu.Unlock()

	s.stats.putBytes.Add(int64(len(rec.value)))
	return nil
}

// segmentByID looks up a segment in the registry.
func (s *Store) segmentByID(id uint64) *segment {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.segments[id]
}

// enforceDiskBudget applies soft backpressure so on-disk segment bytes
// never exceed live data by more than the hard 1.25x bound: writers pause
// briefly while the collector catches up.
func (s *Store) enforceDiskBudget() {
	const hardRatio = 1.25
	const floor = 32 << 20
	for i := 0; i < 400; i++ {
		snap := s.Stats()
		budget := float64(snap.LiveBytes) * hardRatio
		if budget < floor {
			budget = floor
		}
		if float64(snap.SegmentBytes) <= budget {
			return
		}
		s.triggerGC()
		time.Sleep(5 * time.Millisecond)
	}
}

// rotateLocked seals the active segment and opens a fresh young one.
// Caller holds s.mu.
func (s *Store) rotateLocked() error {
	if s.active != nil {
		s.active.file.Sync()
	}
	id := s.nextID
	s.nextID++
	seg, err := openSegment(s.dir, id, GenYoung, true)
	if err != nil {
		return err
	}
	s.segments[id] = seg
	s.active = seg
	return nil
}

func (s *Store) isClosed() bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return s.isClose
}

// Close stops background work and flushes files.
func (s *Store) Close() error {
	s.closeMu.Lock()
	if s.isClose {
		s.closeMu.Unlock()
		return nil
	}
	s.isClose = true
	s.closeMu.Unlock()
	close(s.closed)
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, seg := range s.segments {
		seg.file.Sync()
		seg.close()
	}
	return nil
}

// syncLoop periodically fsyncs the active segment.
func (s *Store) syncLoop() {
	defer s.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-t.C:
			s.mu.Lock()
			if s.active != nil {
				s.active.file.Sync()
			}
			s.mu.Unlock()
		}
	}
}

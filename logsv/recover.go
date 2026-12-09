package logsv

import (
	"io"
)

// recover scans existing segment files, rebuilds the index and per-segment
// live-byte accounting, then opens a fresh active segment.
func (s *Store) recover() error {
	ids, gens, err := listSegmentFiles(s.dir)
	if err != nil {
		return err
	}
	var maxID uint64
	for i, id := range ids {
		seg, err := openSegment(s.dir, id, gens[i], false)
		if err != nil {
			return err
		}
		s.segments[id] = seg
		if id > maxID {
			maxID = id
		}
		if err := s.replaySegment(seg); err != nil {
			return err
		}
	}
	s.nextID = maxID + 1
	return s.rotateLocked()
}

// replaySegment walks all records in seg, applying them to the index and
// computing seg.liveBytes. Tolerates a torn tail write.
func (s *Store) replaySegment(seg *segment) error {
	const chunk = 4 << 20
	buf := make([]byte, chunk)
	var off int64
	var pending []byte
	for {
		n, err := seg.file.ReadAt(buf, off)
		data := buf[:n]
		if len(pending) > 0 {
			data = append(pending, data...)
		}
		consumed := 0
		for consumed < len(data) {
			rec, recLen, derr := decodeRecordFrom(data[consumed:])
			if derr != nil {
				break
			}
			s.applyReplay(seg, rec, off+int64(consumed), recLen)
			consumed += recLen
		}
		pending = append(pending[:0], data[consumed:]...)
		off += int64(n)
		if err == io.EOF || (err == nil && n == 0) {
			break
		}
		if err != nil {
			return err
		}
	}
	// Torn tail: truncate to last good offset so future appends are clean.
	good := off - int64(len(pending))
	if good < seg.size {
		if truncErr := seg.file.Truncate(good); truncErr == nil {
			seg.size = good
		}
	}
	return nil
}

func (s *Store) applyReplay(seg *segment, rec *record, off int64, recLen int) {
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
			totalLen:  int32(recLen),
			expiresAt: rec.expiresAt,
		}
		seg.liveBytes.Add(int64(recLen))
		seg.noteExpiry(rec.expiresAt)
	}
	sh.mu.Unlock()
	if old != nil {
		if oldSeg, ok := s.segments[old.segID]; ok {
			oldSeg.liveBytes.Add(-int64(old.totalLen))
		}
	}
}

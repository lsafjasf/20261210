package logsv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// On-disk record layout (all integers little-endian):
//
//	[0:4]   magic (0x4C565353 "LSVS")
//	[4:8]   header+payload CRC32 (covers bytes 8..end)
//	[8:16]  expiresAt (unix nano, 0 = never)
//	[16:18] key length
//	[18:19] flags (bit0: tombstone)
//	[19:23] reserved
//	[23:27] value length
//	[27:]   key, then value
const (
	recordMagic   = 0x4C565353
	recordHeader  = 27
	flagTombstone = 1 << 0
)

var errCorrupt = errors.New("logsv: corrupt record")

// parseHeaderLens extracts key/value lengths from a raw header, validating
// the magic. Used by the collector's streaming scan.
func parseHeaderLens(hdr []byte) (keyLen, valLen int, ok bool) {
	if len(hdr) < recordHeader {
		return 0, 0, false
	}
	if binary.LittleEndian.Uint32(hdr[0:4]) != recordMagic {
		return 0, 0, false
	}
	return int(binary.LittleEndian.Uint16(hdr[16:18])),
		int(binary.LittleEndian.Uint32(hdr[23:27])), true
}

// readFull reads exactly len(buf) bytes, returning io.EOF/io.ErrUnexpectedEOF
// on short reads.
func readFull(r io.Reader, buf []byte) (int, error) {
	return io.ReadFull(r, buf)
}

type record struct {
	key       []byte
	value     []byte
	expiresAt int64
	tombstone bool
}

func encodedLen(keyLen, valLen int) int { return recordHeader + keyLen + valLen }

func encodeRecord(dst []byte, rec *record) int {
	total := encodedLen(len(rec.key), len(rec.value))
	if len(dst) < total {
		panic("logsv: encodeRecord buffer too small")
	}
	binary.LittleEndian.PutUint32(dst[0:4], recordMagic)
	binary.LittleEndian.PutUint64(dst[8:16], uint64(rec.expiresAt))
	binary.LittleEndian.PutUint16(dst[16:18], uint16(len(rec.key)))
	if rec.tombstone {
		dst[18] = flagTombstone
	} else {
		dst[18] = 0
	}
	binary.LittleEndian.PutUint32(dst[19:23], 0)
	binary.LittleEndian.PutUint32(dst[23:27], uint32(len(rec.value)))
	copy(dst[recordHeader:], rec.key)
	copy(dst[recordHeader+len(rec.key):], rec.value)
	crc := crc32.ChecksumIEEE(dst[8:total])
	binary.LittleEndian.PutUint32(dst[4:8], crc)
	return total
}

// decodeRecordFrom parses a record from buf, returning the record and the
// number of bytes consumed.
func decodeRecordFrom(buf []byte) (*record, int, error) {
	if len(buf) < recordHeader {
		return nil, 0, errCorrupt
	}
	if binary.LittleEndian.Uint32(buf[0:4]) != recordMagic {
		return nil, 0, errCorrupt
	}
	keyLen := int(binary.LittleEndian.Uint16(buf[16:18]))
	valLen := int(binary.LittleEndian.Uint32(buf[23:27]))
	total := encodedLen(keyLen, valLen)
	if len(buf) < total {
		return nil, 0, errCorrupt
	}
	want := binary.LittleEndian.Uint32(buf[4:8])
	got := crc32.ChecksumIEEE(buf[8:total])
	if want != got {
		return nil, 0, errCorrupt
	}
	rec := &record{
		key:       buf[recordHeader : recordHeader+keyLen],
		expiresAt: int64(binary.LittleEndian.Uint64(buf[8:16])),
		tombstone: buf[18]&flagTombstone != 0,
	}
	if !rec.tombstone {
		rec.value = buf[recordHeader+keyLen : total]
	}
	return rec, total, nil
}

// readRecordAt reads and decodes the record at off using r, expecting the
// record to span total bytes.
func readRecordAt(r io.ReaderAt, off int64, total int) (*record, error) {
	buf := make([]byte, total)
	if _, err := r.ReadAt(buf, off); err != nil {
		return nil, err
	}
	rec, n, err := decodeRecordFrom(buf)
	if err != nil {
		return nil, err
	}
	if n != total {
		return nil, fmt.Errorf("logsv: record size mismatch: header=%d index=%d", n, total)
	}
	return rec, nil
}

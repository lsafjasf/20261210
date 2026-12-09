package leb128

import (
	"bufio"
	"io"
)

// DecodeUvarint decodes one canonical unsigned LEB128 value from the head of
// data. It returns the value and the number of bytes consumed.
//
// The decoder is strict: truncated input, values that do not fit in 64 bits,
// encodings longer than MaxLen bytes and overlong (non-canonical) encodings
// are all rejected with a wrapped sentinel error.
func DecodeUvarint(data []byte) (uint64, int, error) {
	if len(data) == 0 {
		return 0, 0, ErrEmpty
	}
	var v uint64
	var n int
	for i := 0; i < MaxLen; i++ {
		if i >= len(data) {
			return 0, 0, ErrTruncated
		}
		b := data[i]
		if i == MaxLen-1 {
			// The tenth byte carries only bit 63 and must terminate.
			if b&0x80 != 0 || b&0x7e != 0 {
				return 0, 0, ErrOverflow
			}
			v |= uint64(b&0x01) << 63
			n = MaxLen
			break
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b&0x80 == 0 {
			n = i + 1
			break
		}
	}
	// Canonicalization check: the minimal re-encoding must equal the input
	// bytes exactly. This rejects every overlong form, including an
	// unnecessary tenth byte and a padded zero.
	if !canonicalU(v, data[:n]) {
		return 0, 0, ErrNonCanonical
	}
	return v, n, nil
}

// DecodeVarint decodes one canonical signed LEB128 value from the head of
// data. The rejection rules mirror DecodeUvarint, with signed overflow and
// sign-extension canonicity enforced in addition.
func DecodeVarint(data []byte) (int64, int, error) {
	if len(data) == 0 {
		return 0, 0, ErrEmpty
	}
	var v uint64
	var n int
	for i := 0; i < MaxLen; i++ {
		if i >= len(data) {
			return 0, 0, ErrTruncated
		}
		b := data[i]
		if i == MaxLen-1 {
			payload := b & 0x7f
			// Only an all-zero (positive) or all-one (negative) sign
			// extension byte is legal, and it must terminate.
			if b&0x80 != 0 || (payload != 0 && payload != 0x7f) {
				return 0, 0, ErrOverflow
			}
			v |= uint64(payload&0x01) << 63
			n = MaxLen
			break
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b&0x80 == 0 {
			n = i + 1
			break
		}
	}
	x := signExtend(v, n)
	if !canonicalS(x, data[:n]) {
		return 0, 0, ErrNonCanonical
	}
	return x, n, nil
}

// signExtend treats v as an n-byte signed LEB128 payload and extends the
// highest decoded payload bit (bit 7*n-1, zero indexed) to fill the unused
// upper bits. For n payload bytes the lowest vacated position is bit 7*n.
func signExtend(v uint64, n int) int64 {
	if n >= 10 {
		// All 64 bits are populated; the raw value is already the two's
		// complement representation.
		return int64(v)
	}
	shift := uint(64 - 7*n)
	// The left shift must run in unsigned space (Go would reject shifting an
	// int64 into its sign bit); the right shift then runs in signed space so
	// it is an arithmetic, sign-extending shift.
	return int64(v<<shift) >> shift
}

// BatchUvarint decodes a concatenated stream of unsigned values. maxValues
// bounds both the accepted value count and the allocated result slice, which
// keeps memory usage a deterministic function of the cap rather than of the
// (potentially huge) input size. A negative maxValues removes the cap; use
// the streaming Reader for unbounded streams.
func BatchUvarint(data []byte, maxValues int) ([]uint64, error) {
	out := make([]uint64, 0, batchCap(maxValues))
	var offset int
	for offset < len(data) {
		if maxValues >= 0 && len(out) >= maxValues {
			return nil, &DecodeError{Offset: offset, Err: ErrTooManyValues}
		}
		v, n, err := DecodeUvarint(data[offset:])
		if err != nil {
			return nil, &DecodeError{Offset: offset, Err: err}
		}
		out = append(out, v)
		offset += n
	}
	return out, nil
}

// BatchVarint is the signed counterpart of BatchUvarint.
func BatchVarint(data []byte, maxValues int) ([]int64, error) {
	out := make([]int64, 0, batchCap(maxValues))
	var offset int
	for offset < len(data) {
		if maxValues >= 0 && len(out) >= maxValues {
			return nil, &DecodeError{Offset: offset, Err: ErrTooManyValues}
		}
		v, n, err := DecodeVarint(data[offset:])
		if err != nil {
			return nil, &DecodeError{Offset: offset, Err: err}
		}
		out = append(out, v)
		offset += n
	}
	return out, nil
}

func batchCap(maxValues int) int {
	if maxValues < 0 {
		return 0
	}
	return maxValues
}

// Reader streams canonical LEB128 values from an io.Reader using a small
// fixed buffer. It decodes arbitrarily long inputs without ever holding more
// than one MaxLen-byte value plus the read buffer in memory.
type Reader struct {
	r      io.ByteReader
	offset int64
}

// NewReader wraps r. If r already implements io.ByteReader it is used
// directly; otherwise a small buffered reader is attached.
func NewReader(r io.Reader) *Reader {
	if br, ok := r.(io.ByteReader); ok {
		return &Reader{r: br}
	}
	return &Reader{r: bufio.NewReaderSize(r, 4096)}
}

// Offset reports the number of input bytes consumed so far.
func (r *Reader) Offset() int64 { return r.offset }

func (r *Reader) readByte() (byte, error) {
	b, err := r.r.ReadByte()
	if err != nil {
		return 0, err
	}
	r.offset++
	return b, nil
}

// ReadUvarint reads one unsigned value. A clean end of stream is reported as
// io.EOF; every malformed value wraps one of the leb128 sentinel errors.
func (r *Reader) ReadUvarint() (uint64, error) {
	var raw [MaxLen]byte
	var v uint64
	n := 0
	for i := 0; i < MaxLen; i++ {
		b, err := r.readByte()
		if err != nil {
			if err == io.EOF && i == 0 {
				return 0, io.EOF
			}
			if err == io.EOF {
				return 0, r.fail(ErrTruncated)
			}
			return 0, err
		}
		raw[i] = b
		n = i + 1
		if i == MaxLen-1 {
			if b&0x80 != 0 || b&0x7e != 0 {
				return 0, r.fail(ErrOverflow)
			}
			v |= uint64(b&0x01) << 63
			break
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b&0x80 == 0 {
			break
		}
	}
	if !canonicalU(v, raw[:n]) {
		return 0, r.fail(ErrNonCanonical)
	}
	return v, nil
}

// ReadVarint reads one signed value with the same end-of-stream and error
// conventions as ReadUvarint.
func (r *Reader) ReadVarint() (int64, error) {
	var raw [MaxLen]byte
	var v uint64
	n := 0
	for i := 0; i < MaxLen; i++ {
		b, err := r.readByte()
		if err != nil {
			if err == io.EOF && i == 0 {
				return 0, io.EOF
			}
			if err == io.EOF {
				return 0, r.fail(ErrTruncated)
			}
			return 0, err
		}
		raw[i] = b
		n = i + 1
		if i == MaxLen-1 {
			payload := b & 0x7f
			if b&0x80 != 0 || (payload != 0 && payload != 0x7f) {
				return 0, r.fail(ErrOverflow)
			}
			v |= uint64(payload&0x01) << 63
			break
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b&0x80 == 0 {
			break
		}
	}
	x := signExtend(v, n)
	if !canonicalS(x, raw[:n]) {
		return 0, r.fail(ErrNonCanonical)
	}
	return x, nil
}

func (r *Reader) fail(err error) error {
	return &DecodeError{Offset: int(r.offset), Err: err}
}

func canonicalU(v uint64, raw []byte) bool {
	var buf [MaxLen]byte
	got := AppendUvarint(buf[:0], v)
	if len(got) != len(raw) {
		return false
	}
	for i := range got {
		if got[i] != raw[i] {
			return false
		}
	}
	return true
}

func canonicalS(v int64, raw []byte) bool {
	var buf [MaxLen]byte
	got := AppendVarint(buf[:0], v)
	if len(got) != len(raw) {
		return false
	}
	for i := range got {
		if got[i] != raw[i] {
			return false
		}
	}
	return true
}

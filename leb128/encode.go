package leb128

// MaxLen is the maximum legal length, in bytes, of a canonical 64-bit
// LEB128 value (signed or unsigned). Nine bytes carry 63 payload bits; the
// tenth byte carries the final bit plus the sign/termination information.
const MaxLen = 10

// AppendUvarint appends the canonical unsigned LEB128 encoding of v to dst.
// Zero is encoded as the single byte 0x00; no overlong form is ever emitted.
func AppendUvarint(dst []byte, v uint64) []byte {
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if v == 0 {
			return append(dst, b)
		}
		dst = append(dst, b|0x80)
	}
}

// AppendVarint appends the canonical signed LEB128 (zigzag-free, two's
// complement sign extension) encoding of v to dst.
func AppendVarint(dst []byte, v int64) []byte {
	more := true
	for more {
		b := byte(v & 0x7f)
		// The sign bit of the payload byte is bit 6.
		signBit := b & 0x40
		v >>= 7
		if (v == 0 && signBit == 0) || (v == -1 && signBit != 0) {
			more = false
		} else {
			b |= 0x80
		}
		dst = append(dst, b)
	}
	return dst
}

// UvarintLen returns the canonical encoded length of v without allocating.
func UvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// VarintLen returns the canonical encoded length of v without allocating.
func VarintLen(v int64) int {
	n := 1
	more := true
	for more {
		b := byte(v & 0x7f)
		signBit := b & 0x40
		v >>= 7
		if (v == 0 && signBit == 0) || (v == -1 && signBit != 0) {
			more = false
		} else {
			n++
		}
	}
	return n
}

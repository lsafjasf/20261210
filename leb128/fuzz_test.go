package leb128

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

// TestStdlibConsistency cross-checks every canonical encoding against the
// standard library. Where stdlib accepts an overlong input our strict decoder
// must reject it with ErrNonCanonical instead.
func TestStdlibConsistency(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 12))
	for range 100000 {
		v := rng.Uint64()
		enc := AppendUvarint(nil, v)
		sv, sn := binary.Uvarint(enc)
		gv, gn, gerr := DecodeUvarint(enc)
		if sn <= 0 || gerr != nil || sv != gv || sn != gn || gv != v {
			t.Fatalf("mismatch v=%d enc=%x std=(%d,%d) strict=(%d,%d,%v)",
				v, enc, sv, sn, gv, gn, gerr)
		}
	}

	// Known overlong forms: stdlib silently accepts, strict decoder rejects.
	overlong := [][]byte{
		{0x80, 0x00},
		{0xff, 0x00},
		{0x81, 0x80, 0x00},
		{0x80, 0x80, 0x00},
	}
	for _, b := range overlong {
		sv, sn := binary.Uvarint(b)
		if sn != len(b) || sn <= 0 {
			t.Fatalf("assumption broken for %x: std=(%d,%d)", b, sv, sn)
		}
		if _, _, err := DecodeUvarint(b); !errors.Is(err, ErrNonCanonical) {
			t.Fatalf("%x: want ErrNonCanonical, got %v", b, err)
		}
	}
}

func FuzzDecodeUvarint(f *testing.F) {
	seed := [][]byte{
		{}, {0x00}, {0x01}, {0x7f}, {0x80, 0x00}, {0xff, 0x01},
		AppendUvarint(nil, math.MaxUint64),
		AppendUvarint(nil, 1<<63),
		bytesRepeat(0x80, 12),
		{0x80}, {0xff, 0xff, 0xff},
	}
	for _, s := range seed {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		v, n, err := DecodeUvarint(in)
		switch {
		case err != nil:
			if !oneOf(err, ErrEmpty, ErrTruncated, ErrOverflow, ErrNonCanonical) {
				t.Fatalf("unclassified error: %v", err)
			}
			if n != 0 {
				t.Fatalf("rejected input must consume 0 bytes, n=%d", n)
			}
		default:
			if n <= 0 || n > MaxLen || n > len(in) {
				t.Fatalf("bad consume n=%d len=%d", n, len(in))
			}
			// Zero error: re-encoding the accepted value reproduces the
			// exact input bytes.
			if got := AppendUvarint(nil, v); !equalBytes(got, in[:n]) {
				t.Fatalf("not canonical: in=%x got=%x", in[:n], got)
			}
		}
	})
}

func FuzzDecodeVarint(f *testing.F) {
	seed := [][]byte{
		{}, {0x00}, {0x7f}, {0x40}, {0x80, 0x7f},
		AppendVarint(nil, math.MaxInt64),
		AppendVarint(nil, math.MinInt64),
		bytesRepeat(0xff, 12),
		{0xff}, {0x80, 0x80, 0x80},
	}
	for _, s := range seed {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		v, n, err := DecodeVarint(in)
		if err != nil {
			if !oneOf(err, ErrEmpty, ErrTruncated, ErrOverflow, ErrNonCanonical) {
				t.Fatalf("unclassified error: %v", err)
			}
			if n != 0 {
				t.Fatalf("rejected input must consume 0 bytes, n=%d", n)
			}
			return
		}
		if n <= 0 || n > MaxLen || n > len(in) {
			t.Fatalf("bad consume n=%d len=%d", n, len(in))
		}
		if got := AppendVarint(nil, v); !equalBytes(got, in[:n]) {
			t.Fatalf("not canonical: in=%x got=%x", in[:n], got)
		}
	})
}

// FuzzBitFlip mutates a known-good encoding with up to three random bit
// flips. Every mutation either still encodes an identical value (only when
// the changed bytes happen to re-form a canonical encoding of the same
// length) or is rejected with a classified error; no panic or silent
// truncation is allowed.
func FuzzBitFlip(f *testing.F) {
	f.Add(uint64(0), 0, 0, 0, 0, 0, 0)
	f.Fuzz(func(t *testing.T, seed uint64, p1, b1, p2, b2, p3, b3 int) {
		enc := AppendUvarint(nil, seed)
		flip := func(pos, bit int) {
			if len(enc) == 0 {
				return
			}
			pos = abs(pos) % len(enc)
			bit = abs(bit) % 8
			enc[pos] ^= 1 << bit
		}
		flip(p1, b1)
		flip(p2, b2)
		flip(p3, b3)
		v, n, err := DecodeUvarint(enc)
		if err != nil {
			if !oneOf(err, ErrEmpty, ErrTruncated, ErrOverflow, ErrNonCanonical) {
				t.Fatalf("unclassified: %v", err)
			}
			return
		}
		if n > len(enc) {
			t.Fatal("accepted flip overran input")
		}
		// Any accepted result must be an exact, canonical match for the
		// consumed prefix. A flipped termination bit can leave extra bytes,
		// which the streaming/batch layer would reject on the next value.
		if got := AppendUvarint(nil, v); !equalBytes(got, enc[:n]) {
			t.Fatalf("accepted inconsistent flip: got=%x in=%x n=%d", got, enc, n)
		}
	})
}

// FuzzBatch feeds random concatenated streams through the capped batch
// decoder and checks that acceptance implies a full, exact re-encoding.
func FuzzBatch(f *testing.F) {
	f.Add(make([]byte, 0), 4)
	f.Fuzz(func(t *testing.T, data []byte, capHint int) {
		if capHint < 0 {
			capHint = -capHint
		}
		capN := capHint%64 + 1
		out, err := BatchUvarint(data, capN)
		if err != nil {
			if !oneOf(err, ErrTruncated, ErrOverflow, ErrNonCanonical, ErrTooManyValues) {
				t.Fatalf("unclassified batch error: %v", err)
			}
			if cap(out) > capN {
				t.Fatalf("allocation exceeded cap: %d > %d", cap(out), capN)
			}
			return
		}
		var rebuilt []byte
		for _, v := range out {
			rebuilt = AppendUvarint(rebuilt, v)
		}
		if !equalBytes(rebuilt, data) {
			t.Fatalf("batch reconstruction mismatch")
		}
	})
}

func oneOf(err error, targets ...error) bool {
	for _, target := range targets {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func bytesRepeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

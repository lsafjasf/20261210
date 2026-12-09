package leb128

import (
	"bytes"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"testing"
)

var boundaryU = []uint64{
	0, 1, 63, 64, 127, 128, 255, 256,
	1 << 7, 1<<14 - 1, 1 << 14, 1<<21 - 1, 1 << 21,
	1<<28 - 1, 1 << 28, 1<<35 - 1, 1 << 35,
	1<<42 - 1, 1 << 42, 1<<49 - 1, 1 << 49,
	1<<56 - 1, 1 << 56, 1<<63 - 1, 1 << 63,
	math.MaxUint64, math.MaxUint64 - 1,
}

var boundaryS = []int64{
	0, 1, -1, 63, -63, 64, -64, 127, -127, 128, -128,
	1 << 13, -(1 << 13), 1<<14 - 1, -(1 << 14),
	1 << 20, -(1 << 20), 1 << 27, -(1 << 27),
	1 << 34, -(1 << 34), 1 << 41, -(1 << 41),
	1 << 48, -(1 << 48), 1 << 55, -(1 << 55),
	1 << 62, -(1 << 62), math.MaxInt64, math.MinInt64,
}

func TestRoundtripUvarint(t *testing.T) {
	seen := map[uint64]bool{}
	values := append([]uint64{}, boundaryU...)
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		values = append(values, rng.Uint64())
	}
	for _, v := range values {
		if seen[v] {
			continue
		}
		seen[v] = true
		enc := AppendUvarint(nil, v)
		if len(enc) != UvarintLen(v) {
			t.Fatalf("length mismatch for %d", v)
		}
		got, n, err := DecodeUvarint(enc)
		if err != nil || got != v || n != len(enc) {
			t.Fatalf("uvarint roundtrip %d: got %d n=%d err=%v enc=%x", v, got, n, err, enc)
		}
	}
}

func TestRoundtripVarint(t *testing.T) {
	seen := map[int64]bool{}
	values := append([]int64{}, boundaryS...)
	rng := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		values = append(values, int64(rng.Uint64()))
	}
	for _, v := range values {
		if seen[v] {
			continue
		}
		seen[v] = true
		enc := AppendVarint(nil, v)
		if len(enc) != VarintLen(v) {
			t.Fatalf("length mismatch for %d", v)
		}
		got, n, err := DecodeVarint(enc)
		if err != nil || got != v || n != len(enc) {
			t.Fatalf("varint roundtrip %d: got %d n=%d err=%v enc=%x", v, got, n, err, enc)
		}
	}
}

func TestIllegalClassification(t *testing.T) {
	type tc struct {
		name string
		data []byte
		want error
	}
	common := []tc{
		{"empty", nil, ErrEmpty},
		{"truncated one", []byte{0x80}, ErrTruncated},
		{"truncated many", []byte{0x80, 0x80, 0x80}, ErrTruncated},
		{"overlong zero", []byte{0x80, 0x00}, ErrNonCanonical},
		{"overlong one", []byte{0x81, 0x00}, ErrNonCanonical},
		{"eleven continuation bytes", bytes.Repeat([]byte{0x80}, 11), ErrOverflow},
		{"tenth byte continuation", bytes.Repeat([]byte{0x80}, 10), ErrOverflow},
		{"tenth byte garbage", append(bytes.Repeat([]byte{0x80}, 9), 0x02), ErrOverflow},
	}
	unsigned := []tc{
		{"overlong padded 127", []byte{0xff, 0x00}, ErrNonCanonical},
		{"max u64", AppendUvarint(nil, math.MaxUint64), nil},
		{"max i64", AppendUvarint(nil, math.MaxInt64), nil},
		{"min i64 bytes", AppendVarint(nil, math.MinInt64), ErrOverflow},
	}
	signed := []tc{
		{"overlong minus one", []byte{0xff, 0x7f}, ErrNonCanonical},
		{"max i64", AppendVarint(nil, math.MaxInt64), nil},
		{"min i64", AppendVarint(nil, math.MinInt64), nil},
		{"max u64 as signed", AppendUvarint(nil, math.MaxUint64), ErrOverflow},
		{"signed tenth byte garbage", append(bytes.Repeat([]byte{0x80}, 9), 0x40), ErrOverflow},
	}
	check := func(t *testing.T, signed bool, cases []tc) {
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				var err error
				if signed {
					_, _, err = DecodeVarint(tc.data)
				} else {
					_, _, err = DecodeUvarint(tc.data)
				}
				if tc.want == nil {
					if err != nil {
						t.Fatalf("expected accept, got %v", err)
					}
					return
				}
				if !errors.Is(err, tc.want) {
					t.Fatalf("want %v, got %v", tc.want, err)
				}
			})
		}
	}
	t.Run("unsigned", func(t *testing.T) {
		check(t, false, append(append([]tc{}, common...), unsigned...))
	})
	t.Run("signed", func(t *testing.T) {
		check(t, true, append(append([]tc{}, common...), signed...))
	})
}

func TestLegalityExhaustiveSmall(t *testing.T) {
	// Every byte sequence up to two bytes must either decode to a value whose
	// re-encoding is identical, or be rejected with a classified error.
	classified := func(err error) bool {
		return err == nil || errors.Is(err, ErrTruncated) ||
			errors.Is(err, ErrOverflow) || errors.Is(err, ErrNonCanonical)
	}
	for a := 0; a < 256; a++ {
		one := []byte{byte(a)}
		if uv, n, err := DecodeUvarint(one); !classified(err) {
			t.Fatalf("u one %x: %v", one, err)
		} else if err == nil && !equalBytes(AppendUvarint(nil, uv), one[:n]) {
			t.Fatalf("u one non-canonical %x", one)
		}
		if sv, n, err := DecodeVarint(one); !classified(err) {
			t.Fatalf("s one %x: %v", one, err)
		} else if err == nil && !equalBytes(AppendVarint(nil, sv), one[:n]) {
			t.Fatalf("s one non-canonical %x", one)
		}
		for b := 0; b < 256; b++ {
			two := []byte{byte(a), byte(b)}
			uv, n, uerr := DecodeUvarint(two)
			if !classified(uerr) {
				t.Fatalf("u two %x: %v", two, uerr)
			}
			if uerr == nil && !equalBytes(AppendUvarint(nil, uv), two[:n]) {
				t.Fatalf("u two non-canonical %x", two)
			}
			sv, sn, serr := DecodeVarint(two)
			if !classified(serr) {
				t.Fatalf("s two %x: %v", two, serr)
			}
			if serr == nil && !equalBytes(AppendVarint(nil, sv), two[:sn]) {
				t.Fatalf("s two non-canonical %x", two)
			}
		}
	}
}

func TestDecodeOffsetError(t *testing.T) {
	data := []byte{0x01, 0x80}
	_, err := BatchUvarint(data, 2)
	var de *DecodeError
	if !errors.As(err, &de) || de.Offset != 1 || !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %#v", err)
	}
}

func TestBatchAndCap(t *testing.T) {
	values := []uint64{0, 127, 128, 16384, math.MaxUint64, 42}
	var data []byte
	for _, v := range values {
		data = AppendUvarint(data, v)
	}
	got, err := BatchUvarint(data, len(values))
	if err != nil || len(got) != len(values) {
		t.Fatalf("batch: %v %v", got, err)
	}
	for i := range values {
		if got[i] != values[i] {
			t.Fatalf("index %d: %d != %d", i, got[i], values[i])
		}
	}
	if _, err := BatchUvarint(data, len(values)-1); !errors.Is(err, ErrTooManyValues) {
		t.Fatalf("cap: got %v", err)
	}
	// Trailing malformed value is classified with its stream offset.
	if _, err := BatchUvarint(append(data, 0x80), len(values)+1); !errors.Is(err, ErrTruncated) {
		t.Fatalf("trailing: got %v", err)
	}

	sValues := []int64{0, -1, 1, math.MinInt64, math.MaxInt64, -100}
	var sdata []byte
	for _, v := range sValues {
		sdata = AppendVarint(sdata, v)
	}
	sgot, err := BatchVarint(sdata, len(sValues))
	if err != nil || len(sgot) != len(sValues) {
		t.Fatalf("sbatch: %v %v", sgot, err)
	}
	for i := range sValues {
		if sgot[i] != sValues[i] {
			t.Fatalf("sindex %d: %d != %d", i, sgot[i], sValues[i])
		}
	}
}

func TestReader(t *testing.T) {
	var data []byte
	nValues := 500
	rng := rand.New(rand.NewPCG(9, 10))
	for range nValues {
		data = AppendUvarint(data, rng.Uint64())
	}
	r := NewReader(bytes.NewReader(data))
	count := 0
	for {
		_, err := r.ReadUvarint()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("value %d: %v", count, err)
		}
		count++
	}
	if count != nValues || r.Offset() != int64(len(data)) {
		t.Fatalf("count=%d offset=%d len=%d", count, r.Offset(), len(data))
	}

	// Malformed tail must surface a classified error, not EOF.
	bad := NewReader(bytes.NewReader([]byte{0x01, 0x80}))
	if _, err := bad.ReadUvarint(); err != nil {
		t.Fatal(err)
	}
	if _, err := bad.ReadUvarint(); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v", err)
	}
}

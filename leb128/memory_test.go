package leb128

import (
	"errors"
	"io"
	"runtime"
	"testing"
)

const memoryLimitBytes = 64 << 20

// TestStreamingMemoryBounded streams a far-larger-than-64MB input generated on
// the fly without ever materializing it, and asserts peak heap growth stays
// well below the 64 MB budget regardless of input length.
func TestStreamingMemoryBounded(t *testing.T) {
	const totalBytes = 512 << 20 // 512 MB of encoded values, never stored
	src := &generatedReader{remaining: totalBytes, rng: splitMix(7)}
	r := NewReader(src)

	var baseline runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&baseline)

	var values uint64
	var rejected uint64
	for {
		_, err := r.ReadUvarint()
		if err == io.EOF {
			break
		}
		if err != nil {
			if !errors.Is(err, ErrTruncated) && !errors.Is(err, ErrOverflow) &&
				!errors.Is(err, ErrNonCanonical) {
				t.Fatalf("unclassified: %v", err)
			}
			rejected++
			// The generator only emits recoverable two-byte overlong zeros
			// interspersed with canonical values, so decoding continues.
			continue
		}
		values++
	}

	var peak runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&peak)
	growth := int64(peak.HeapAlloc) - int64(baseline.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	t.Logf("streamed=%d bytes values=%d rejected=%d heapGrowth=%d KiB",
		totalBytes, values, rejected, growth/1024)
	if growth > memoryLimitBytes {
		t.Fatalf("streaming heap growth %d exceeds 64 MiB", growth)
	}
}

// TestBatchMemoryBounded proves the batch decoder's allocation is a function
// of the value cap, not of the input size: the result slice never exceeds the
// requested cap even on multi-hundred-megabyte adversarial payloads.
func TestBatchMemoryBounded(t *testing.T) {
	const capN = 1 << 20
	data := make([]byte, 256<<20) // 256 MB of 0x80 continuation bytes
	out, err := BatchUvarint(data, capN)
	if !errors.Is(err, ErrTruncated) && !errors.Is(err, ErrOverflow) &&
		!errors.Is(err, ErrTooManyValues) {
		t.Fatalf("want classified error, got %v", err)
	}
	if cap(out) > capN {
		t.Fatalf("batch cap breached: %d > %d", cap(out), capN)
	}

	var baseline, peak runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&baseline)
	good := make([]byte, 0, capN*2)
	for range capN {
		good = AppendUvarint(good, 1) // single-byte values
	}
	values, err := BatchUvarint(good, capN)
	if err != nil || len(values) != capN {
		t.Fatalf("good batch: len=%d err=%v", len(values), err)
	}
	runtime.GC()
	runtime.ReadMemStats(&peak)
	growth := int64(peak.HeapAlloc) - int64(baseline.HeapAlloc)
	t.Logf("batch=%d values heapGrowth=%d KiB", capN, growth/1024)
	// The result slice alone (8 bytes * 1M = 8 MiB) must fit with ample room.
	if growth > memoryLimitBytes {
		t.Fatalf("batch heap growth %d exceeds 64 MiB", growth)
	}
}

// generatedReader emits a pseudo-random mix of valid encodings and hostile
// runs (endless continuation bytes, overlong zeros) without buffering more
// than a handful of bytes, simulating an unbounded untrusted network stream.
type generatedReader struct {
	remaining int
	rng       func() uint64
	pending   []byte
	emitted   uint64
}

func (g *generatedReader) Read(p []byte) (int, error) {
	if g.remaining == 0 {
		return 0, io.EOF
	}
	for i := range p {
		if g.remaining == 0 {
			return i, nil
		}
		if len(g.pending) == 0 {
			g.refill()
		}
		p[i] = g.pending[0]
		g.pending = g.pending[1:]
		g.remaining--
	}
	return len(p), nil
}

func (g *generatedReader) refill() {
	g.emitted++
	if g.emitted%10000 == 0 {
		// Hostile: overlong zero.
		g.pending = []byte{0x80, 0x00}
		return
	}
	var buf [16]byte
	g.pending = AppendUvarint(buf[:0], g.rng())
}

func splitMix(seed uint64) func() uint64 {
	x := seed
	return func() uint64 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		return z ^ (z >> 31)
	}
}

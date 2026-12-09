package leb128

import (
	"bytes"
	"math"
	"testing"
)

func BenchmarkDecodeUvarint(b *testing.B) {
	enc := AppendUvarint(nil, 1<<40+12345)
	b.SetBytes(int64(len(enc)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		v, n, err := DecodeUvarint(enc)
		if err != nil || n != len(enc) || v == 0 {
			b.Fatal("bad decode")
		}
	}
}

func BenchmarkDecodeVarint(b *testing.B) {
	enc := AppendVarint(nil, math.MinInt64/2)
	b.SetBytes(int64(len(enc)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, n, err := DecodeVarint(enc)
		if err != nil || n != len(enc) {
			b.Fatal("bad decode")
		}
	}
}

func BenchmarkStreaming(b *testing.B) {
	var data []byte
	for range 10000 {
		data = AppendUvarint(data, 1<<32+7)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := NewReader(bytes.NewReader(data))
		var count int
		for {
			_, err := r.ReadUvarint()
			if err != nil {
				break
			}
			count++
		}
		if count != 10000 {
			b.Fatalf("count=%d", count)
		}
	}
}

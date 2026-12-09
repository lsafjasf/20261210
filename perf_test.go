package framedconn

import (
	"bytes"
	"io"
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"testing"
	"time"
)

// nibbleReader 每次最多吐出 n 个字节，模拟 TCP 任意分片到达。
type nibbleReader struct {
	data []byte
	n    int
	pos  int
}

// frameStreamReader 按需生成“好帧/坏帧”线路字节，避免为吞吐与内存
// 测试在堆上构造完整输入流。
type frameStreamReader struct {
	goodRaw  []byte
	badRaw   []byte
	total    int // 好帧数量
	badEvery int // 每 n 个好帧后插入一个坏帧；0 表示不插入

	seq int
	buf []byte
}

func newFrameStreamReader(t *testing.T, payload []byte, total, badEvery int) *frameStreamReader {
	t.Helper()
	raw := mustEncode(t, 0, payload)
	bad := corruptFrame(raw)
	return &frameStreamReader{goodRaw: raw, badRaw: bad, total: total, badEvery: badEvery}
}

func (r *frameStreamReader) Read(p []byte) (int, error) {
	if len(r.buf) == 0 {
		if r.seq >= r.total {
			return 0, io.EOF
		}
		r.buf = append(r.buf, r.goodRaw...)
		if r.badEvery > 0 && r.seq%r.badEvery == 0 {
			r.buf = append(r.buf, r.badRaw...)
		}
		r.seq++
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *nibbleReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := r.n
	if n > len(p) {
		n = len(p)
	}
	if n > len(r.data)-r.pos {
		n = len(r.data) - r.pos
	}
	copy(p, r.data[r.pos:r.pos+n])
	r.pos += n
	return n, nil
}

// TestShatteredDelivery 以 1~7 字节的随机分片喂入混合好/坏帧流，
// 要求坏帧零交付、好帧 100% 按序送达。
func TestShatteredDelivery(t *testing.T) {
	const total = 2000
	var stream bytes.Buffer
	rng := rand.New(rand.NewPCG(1, 2))
	bad := make(map[uint32]bool)
	for seq := uint32(1); seq <= total; seq++ {
		payload := make([]byte, 1+rng.IntN(200))
		for j := range payload {
			payload[j] = byte(seq) ^ byte(j)
		}
		raw := mustEncode(t, seq, payload)
		if rng.IntN(2) == 0 {
			raw = corruptFrame(raw)
			bad[seq] = true
		}
		stream.Write(raw)
	}

	c := NewFramedConn(&nibbleReader{data: stream.Bytes(), n: 1 + rng.IntN(7)})
	var wantSeq []uint32
	for seq := uint32(1); seq <= total; seq++ {
		if !bad[seq] {
			wantSeq = append(wantSeq, seq)
		}
	}
	delivered := 0
	for {
		f, err := c.ReadFrame()
		if err != nil {
			break
		}
		if delivered >= len(wantSeq) || f.Seq != wantSeq[delivered] {
			t.Fatalf("seq gap/leak at position %d: got %d", delivered, f.Seq)
		}
		if bad[f.Seq] {
			t.Fatalf("bad frame %d delivered to business", f.Seq)
		}
		delivered++
	}
	wantGood := len(wantSeq)
	if delivered != wantGood {
		t.Fatalf("delivered %d, want %d good frames (100%% required)", delivered, wantGood)
	}
	st := c.Stats()
	if st.GoodFrames != uint64(wantGood) {
		t.Fatalf("stats = %+v", st)
	}
	// 每个真实坏帧至少产生一个无效候选；载荷内伪 magic 可能多计，
	// 因此只要求下界等于真实坏帧数、上界不超过其两倍。
	if int(st.BadFrames) < len(bad) || int(st.BadFrames) > 2*len(bad) {
		t.Fatalf("bad frame candidates %d outside [%d, %d]", st.BadFrames, len(bad), 2*len(bad))
	}
}

// TestConsecutiveBadFramesLatency 构造大量连续坏帧后紧跟好帧，
// 要求从数据就绪到恢复交付的处理时间不超过 500 ms。
func TestConsecutiveBadFramesLatency(t *testing.T) {
	const badRun = 500
	var stream bytes.Buffer
	for i := range badRun {
		stream.Write(corruptFrame(mustEncode(t, uint32(i), bytes.Repeat([]byte("x"), 256))))
	}
	stream.Write(mustEncode(t, 9999, []byte("recovery")))

	c := NewFramedConn(bytes.NewReader(stream.Bytes()))
	start := time.Now()
	f, err := c.ReadFrame()
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("recovery frame: %v", err)
	}
	if f.Seq != 9999 || string(f.Payload) != "recovery" {
		t.Fatalf("unexpected frame %+v", f)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("recovery after bad run took %v, limit 500ms", elapsed)
	}
	t.Logf("recovered after %d consecutive bad frames in %v", badRun, elapsed)
	if st := c.Stats(); st.BadFrames != badRun || st.GoodFrames != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

// TestThroughputOverhead 实测 CRC 校验相对无校验同路径的吞吐损失，
// 预算为不超过 15%。
func TestThroughputOverhead(t *testing.T) {
	if testing.Short() {
		t.Skip("throughput test skipped in -short mode")
	}
	payload := make([]byte, 4096)
	for j := range payload {
		payload[j] = byte(j * 7)
	}
	raw := mustEncode(t, 1, payload)

	measure := func(name string, fn func()) testing.BenchmarkResult {
		return testing.Benchmark(func(b *testing.B) {
			b.SetBytes(int64(len(payload) * 4096))
			for range b.N {
				fn()
			}
		})
	}

	plain := measure("no_crc", func() {
		p := NewFramedConn(&repeatReader{raw: raw, count: 4096})
		for range 4096 {
			if _, err := p.readFrameBounded(false); err != nil {
				t.Fatal(err)
			}
		}
	})
	crc := measure("crc", func() {
		c := NewFramedConn(&repeatReader{raw: raw, count: 4096})
		for range 4096 {
			if _, err := c.ReadFrame(); err != nil {
				t.Fatal(err)
			}
		}
	})

	mbPerSec := func(r testing.BenchmarkResult) float64 {
		return float64(r.Bytes) / r.T.Seconds() / 1e6
	}
	base, checked := mbPerSec(plain), mbPerSec(crc)
	loss := (base - checked) / base
	t.Logf("no-crc %.1f MB/s, crc %.1f MB/s, throughput delta %.2f%% (negative = CRC path faster)",
		base, checked, loss*100)
	if loss > 0.15 {
		t.Fatalf("throughput loss %.2f%% exceeds 15%% budget", loss*100)
	}
}

// TestMemoryUnder4MB 跑满 1 MiB 大帧流量，断言单连接自身持有的
// 内存低于 4 MB。连接持有的确定性内存只有读缓冲（容量受
// maxBuffered 硬约束）；交付载荷的所有权移交业务，不计入连接占用。
func TestMemoryUnder4MB(t *testing.T) {
	const frames = 256
	payload := make([]byte, MaxPayloadSize)
	c := NewFramedConn(newFrameStreamReader(t, payload, frames, 3))

	got := 0
	for {
		f, err := c.ReadFrame()
		if err != nil {
			break
		}
		if len(f.Payload) != MaxPayloadSize {
			t.Fatalf("payload size %d", len(f.Payload))
		}
		got++
	}
	if got != frames {
		t.Fatalf("delivered %d of %d", got, frames)
	}

	st := c.Stats()
	// 最坏情况：满缓冲 + 一帧待交付的载荷临时拷贝 + 头部。
	ownedWorst := st.PeakBuffered + MaxPayloadSize + HeaderSize
	if ownedWorst > 4<<20 {
		t.Fatalf("connection-owned worst case %d B exceeds 4 MiB", ownedWorst)
	}
	if cap(c.buf) > maxBuffered || maxBuffered+MaxPayloadSize+HeaderSize > 4<<20 {
		t.Fatalf("buffer budget violated: cap=%d maxBuffered=%d", cap(c.buf), maxBuffered)
	}

	var ms0, ms1 runtime.MemStats
	debug.FreeOSMemory()
	runtime.ReadMemStats(&ms0)
	runtime.KeepAlive(c)
	debug.FreeOSMemory()
	runtime.ReadMemStats(&ms1)
	t.Logf("peak buffer = %d B, owned worst case = %d B, good = %d, bad candidates = %d, heap delta = %d B",
		st.PeakBuffered, ownedWorst, st.GoodFrames, st.BadFrames,
		int64(ms1.HeapAlloc)-int64(ms0.HeapAlloc))
}

// BenchmarkThroughput 对比“无 CRC 分帧”与“CRC 完整校验分帧”的吞吐，
// 两者缓冲与切分路径一致，差异即校验开销，预算为下降不超过 15%。
func BenchmarkThroughput(b *testing.B) {
	payload := make([]byte, 4096)
	for j := range payload {
		payload[j] = byte(j * 7)
	}
	raw, err := EncodeFrame(1, payload)
	if err != nil {
		b.Fatal(err)
	}
	framesPerRun := 4096

	b.Run("framed_no_crc", func(b *testing.B) {
		b.SetBytes(int64(len(payload) * framesPerRun))
		for range b.N {
			p := NewFramedConn(&repeatReader{raw: raw, count: framesPerRun})
			for range framesPerRun {
				if _, err := p.readFrameBounded(false); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("framed_crc", func(b *testing.B) {
		b.SetBytes(int64(len(payload) * framesPerRun))
		for range b.N {
			c := NewFramedConn(&repeatReader{raw: raw, count: framesPerRun})
			for range framesPerRun {
				if _, err := c.ReadFrame(); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

type repeatReader struct {
	raw   []byte
	count int
	pos   int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	if r.count == 0 {
		return 0, io.EOF
	}
	if r.pos >= len(r.raw) {
		r.pos = 0
		r.count--
		if r.count == 0 {
			return 0, io.EOF
		}
	}
	n := copy(p, r.raw[r.pos:])
	r.pos += n
	return n, nil
}

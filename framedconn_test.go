package framedconn

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

func mustEncode(t *testing.T, seq uint32, payload []byte) []byte {
	t.Helper()
	raw, err := EncodeFrame(seq, payload)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	return raw
}

// corruptFrame 在帧副本上翻转 payload 首字节，制造 CRC 不匹配的坏帧。
func corruptFrame(raw []byte) []byte {
	bad := append([]byte(nil), raw...)
	bad[HeaderSize] ^= 0xFF
	return bad
}

func readAllGood(t *testing.T, c *FramedConn, want int) []Frame {
	t.Helper()
	var got []Frame
	for range want {
		f, err := c.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame %d: %v", len(got), err)
		}
		got = append(got, f)
	}
	return got
}

func TestGoodFramesDeliveredInOrder(t *testing.T) {
	var stream bytes.Buffer
	want := make([][]byte, 50)
	for i := range want {
		p := bytes.Repeat([]byte{byte(i)}, i+1)
		want[i] = p
		stream.Write(mustEncode(t, uint32(i), p))
	}
	c := NewFramedConn(&stream)
	got := readAllGood(t, c, len(want))
	for i, f := range got {
		if f.Seq != uint32(i) || !bytes.Equal(f.Payload, want[i]) {
			t.Fatalf("frame %d mismatch: seq=%d", i, f.Seq)
		}
	}
	st := c.Stats()
	if st.GoodFrames != 50 || st.BadFrames != 0 {
		t.Fatalf("stats = %+v", st)
	}
	if _, err := c.ReadFrame(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestBadFramesSkippedZeroDelivery(t *testing.T) {
	var stream bytes.Buffer
	stream.Write(mustEncode(t, 1, []byte("good-1")))
	stream.Write(corruptFrame(mustEncode(t, 2, []byte("bad-2"))))
	stream.Write(mustEncode(t, 3, []byte("good-3")))
	stream.Write(corruptFrame(mustEncode(t, 4, []byte("bad-4"))))
	stream.Write(mustEncode(t, 5, []byte("good-5")))

	c := NewFramedConn(&stream)
	got := readAllGood(t, c, 3)
	wantSeq := []uint32{1, 3, 5}
	for i, f := range got {
		if f.Seq != wantSeq[i] {
			t.Fatalf("got seq %d, want %d", f.Seq, wantSeq[i])
		}
	}
	if _, err := c.ReadFrame(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
	st := c.Stats()
	if st.GoodFrames != 3 || st.BadFrames != 2 {
		t.Fatalf("stats = %+v", st)
	}
	for _, f := range got {
		if bytes.Contains(f.Payload, []byte("bad")) {
			t.Fatalf("corrupt frame leaked to business: %q", f.Payload)
		}
	}
}

func TestGarbageThenResync(t *testing.T) {
	var stream bytes.Buffer
	stream.Write([]byte{0x00, 0xA5, 0x5A, 0x01, 0x02}) // 乱码 + 半个 magic
	stream.Write(mustEncode(t, 7, []byte("after-garbage")))
	stream.Write([]byte{0xA5, 0x5A}) // 帧后噪声

	c := NewFramedConn(&stream)
	f, err := c.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if f.Seq != 7 || string(f.Payload) != "after-garbage" {
		t.Fatalf("frame = %+v", f)
	}
	if _, err := c.ReadFrame(); err != io.ErrUnexpectedEOF {
		t.Fatalf("want ErrUnexpectedEOF for dangling magic, got %v", err)
	}
	st := c.Stats()
	if st.GoodFrames != 1 || st.Resyncs < 1 || st.DiscardBytes < 5 {
		t.Fatalf("stats = %+v", st)
	}
	if st.BadFrames > 2 { // 乱码中的伪 magic 最多形成个别候选坏帧
		t.Fatalf("unexpected bad frame count: %+v", st)
	}
}

func TestCorruptLengthFieldResyncs(t *testing.T) {
	var stream bytes.Buffer
	good := mustEncode(t, 1, []byte("ok"))
	bad := mustEncode(t, 2, []byte("ok2"))
	binary.BigEndian.PutUint32(bad[2:6], MaxPayloadSize+1) // 长度字段被破坏
	stream.Write(bad)
	stream.Write(good)

	c := NewFramedConn(&stream)
	f, err := c.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if f.Seq != 1 {
		t.Fatalf("got seq %d", f.Seq)
	}
	if st := c.Stats(); st.BadFrames != 1 || st.GoodFrames != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestTruncatedFrameUnexpectedEOF(t *testing.T) {
	raw := mustEncode(t, 1, []byte("will-be-cut"))
	c := NewFramedConn(bytes.NewReader(raw[:len(raw)-3]))
	if _, err := c.ReadFrame(); err != io.ErrUnexpectedEOF {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
}

func TestOversizedPayloadRejected(t *testing.T) {
	big := make([]byte, MaxPayloadSize+1)
	if _, err := EncodeFrame(1, big); err != ErrPayloadTooLarge {
		t.Fatalf("want ErrPayloadTooLarge, got %v", err)
	}
}

// dataAndEOFReader 在第一次 Read 时同时返回全部数据与 EOF，
// 要求连接先交付缓冲内的完整帧，再返回流结束错误。
type dataAndEOFReader struct {
	data []byte
	done bool
}

func (r *dataAndEOFReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	n := copy(p, r.data)
	return n, io.EOF
}

func TestDataAndEOFDeliversBufferedFrames(t *testing.T) {
	var stream bytes.Buffer
	for seq := uint32(1); seq <= 10; seq++ {
		stream.Write(mustEncode(t, seq, []byte{byte(seq)}))
	}
	c := NewFramedConn(&dataAndEOFReader{data: stream.Bytes()})
	got := readAllGood(t, c, 10)
	if got[9].Seq != 10 {
		t.Fatalf("last seq = %d", got[9].Seq)
	}
	if _, err := c.ReadFrame(); err != io.EOF {
		t.Fatalf("want EOF after buffered frames, got %v", err)
	}
}

func TestDataAndEOFWithTrailingPartial(t *testing.T) {
	raw := mustEncode(t, 1, []byte("ok"))
	raw = append(raw, 0xA5) // 完整帧后带一个截断 magic
	c := NewFramedConn(&dataAndEOFReader{data: raw})
	if f, err := c.ReadFrame(); err != nil || f.Seq != 1 {
		t.Fatalf("frame = %+v, err = %v", f, err)
	}
	if _, err := c.ReadFrame(); err != io.ErrUnexpectedEOF {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
}

package framedconn

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// TestNetPipeEndToEnd 通过真实 net.Conn 验证：写端混合发送好帧与
// 坏帧，读端只交付完整帧，且坏帧之后的好帧 100% 可读。
func TestNetPipeEndToEnd(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	const frameCount = 300
	go func() {
		w := NewFrameWriter(client)
		for seq := 1; seq <= frameCount; seq++ {
			payload := bytes.Repeat([]byte{byte(seq)}, 1+(seq%128))
			if seq%5 == 0 {
				bad := corruptFrame(mustEncode(t, uint32(seq), payload))
				_, _ = client.Write(bad)
				continue
			}
			if _, err := w.WriteFrame(uint32(seq), payload); err != nil {
				return
			}
		}
		_ = client.Close()
	}()

	c := NewFramedConn(server)
	got := 0
	var lastSeq uint32
	for {
		f, err := c.ReadFrame()
		if err != nil {
			break
		}
		if f.Seq%5 == 0 {
			t.Fatalf("corrupt frame %d leaked to business", f.Seq)
		}
		if f.Seq <= lastSeq {
			t.Fatalf("out-of-order frame: %d after %d", f.Seq, lastSeq)
		}
		lastSeq = f.Seq
		got++
	}

	wantGood := frameCount - frameCount/5
	if got != wantGood {
		t.Fatalf("delivered %d good frames over network, want %d", got, wantGood)
	}
	if st := c.Stats(); st.GoodFrames != uint64(wantGood) || st.BadFrames == 0 {
		t.Fatalf("stats = %+v", st)
	}
}

// TestNetPipeLatencyAfterBadBurst 验证真实连接上连续坏帧突发后，
// 恢复交付的响应时间不超过 500 ms。
func TestNetPipeLatencyAfterBadBurst(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	go func() {
		for range 200 {
			_, _ = client.Write(corruptFrame(mustEncode(t, 1, []byte("bad"))))
		}
		_, _ = client.Write(mustEncode(t, 42, []byte("alive")))
	}()

	c := NewFramedConn(server)
	start := time.Now()
	f, err := c.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if f.Seq != 42 || string(f.Payload) != "alive" {
		t.Fatalf("unexpected frame %+v", f)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("recovery latency %v exceeds 500ms", d)
	}
}

// demo 构造一条含乱码、坏帧（载荷损坏、长度损坏）与好帧的字节流，
// 演示 FramedConn 只交付完整帧、跳过坏帧并恢复后续帧边界。
package main

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"framedconn"
)

func main() {
	var stream bytes.Buffer

	stream.Write([]byte{0x01, 0x02, 0xA5}) // 前导乱码 + 截断 magic
	raw, _ := framedconn.EncodeFrame(1, []byte("hello"))
	stream.Write(raw)

	bad, _ := framedconn.EncodeFrame(2, []byte("corrupted-payload"))
	bad[framedconn.HeaderSize] ^= 0xFF // 翻转载荷首字节，CRC 失效
	stream.Write(bad)

	raw, _ = framedconn.EncodeFrame(3, []byte("world"))
	stream.Write(raw)

	badLen, _ := framedconn.EncodeFrame(4, []byte("corrupted-length"))
	binary.BigEndian.PutUint32(badLen[2:6], framedconn.MaxPayloadSize+1)
	stream.Write(badLen)

	raw, _ = framedconn.EncodeFrame(5, []byte("recovered"))
	stream.Write(raw)

	c := framedconn.NewFramedConn(&stream)
	for {
		f, err := c.ReadFrame()
		if err != nil {
			fmt.Printf("stream ended: %v\n", err)
			break
		}
		fmt.Printf("delivered seq=%d payload=%q\n", f.Seq, f.Payload)
	}

	st := c.Stats()
	fmt.Printf("good=%d bad=%d resyncs=%d discardedBytes=%d peakBuffer=%d\n",
		st.GoodFrames, st.BadFrames, st.Resyncs, st.DiscardBytes, st.PeakBuffered)
}

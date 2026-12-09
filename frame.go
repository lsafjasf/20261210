package framedconn

import (
	"encoding/binary"
	"hash/crc32"
)

// 线路帧格式（大端）：
//
//	0..2   magic  = 0xA55A
//	2..6   length = 载荷字节数（uint32）
//	6..10  seq    = 业务帧序号（uint32）
//	10..14 crc32 = IEEE CRC，覆盖 length 字段、seq 字段与载荷
//	14..   payload
const (
	Magic          = 0xA55A
	HeaderSize     = 14
	MaxPayloadSize = 1 << 20 // 单帧载荷上限 1 MiB
)

var crcTable = crc32.IEEETable

// Frame 是一帧通过完整性校验后交付业务的数据。
type Frame struct {
	Seq     uint32
	Payload []byte
}

func magicBytes(buf []byte) bool {
	return len(buf) >= 2 && binary.BigEndian.Uint16(buf) == Magic
}

func payloadCRC(length, seq uint32, payload []byte) uint32 {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], length)
	crc := crc32.Update(0, crcTable, tmp[:])
	binary.BigEndian.PutUint32(tmp[:], seq)
	crc = crc32.Update(crc, crcTable, tmp[:])
	return crc32.Update(crc, crcTable, payload)
}

// EncodeFrame 把一帧编码为完整的线路字节，可直接写入连接。
func EncodeFrame(seq uint32, payload []byte) ([]byte, error) {
	if len(payload) > MaxPayloadSize {
		return nil, ErrPayloadTooLarge
	}
	out := make([]byte, HeaderSize+len(payload))
	binary.BigEndian.PutUint16(out[0:2], Magic)
	binary.BigEndian.PutUint32(out[2:6], uint32(len(payload)))
	binary.BigEndian.PutUint32(out[6:10], seq)
	crc := payloadCRC(uint32(len(payload)), seq, payload)
	binary.BigEndian.PutUint32(out[10:14], crc)
	copy(out[HeaderSize:], payload)
	return out, nil
}

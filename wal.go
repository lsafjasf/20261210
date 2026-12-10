package rangeconverge

import (
	"encoding/binary"
	"hash/crc32"
	"os"
)

const walMagic = "RGW1"

func encodeWALBatch(entries []Entry) []byte {
	size := 1 + 4
	for _, entry := range entries {
		size += 1 + 8 + 4 + 4 + len(entry.Key) + len(entry.Value)
	}
	payload := make([]byte, size)
	payload[0] = 1
	offset := 1
	binary.LittleEndian.PutUint32(payload[offset:], uint32(len(entries)))
	offset += 4
	for _, entry := range entries {
		flags := byte(0)
		if entry.Deleted {
			flags = 1
		}
		payload[offset] = flags
		offset++
		binary.LittleEndian.PutUint64(payload[offset:], entry.Seq)
		offset += 8
		binary.LittleEndian.PutUint32(payload[offset:], uint32(len(entry.Key)))
		offset += 4
		binary.LittleEndian.PutUint32(payload[offset:], uint32(len(entry.Value)))
		offset += 4
		copy(payload[offset:], entry.Key)
		offset += len(entry.Key)
		copy(payload[offset:], entry.Value)
		offset += len(entry.Value)
	}
	return payload
}

func decodeWALBatch(payload []byte) ([]Entry, error) {
	if len(payload) < 5 || payload[0] != 1 {
		return nil, ErrClosed
	}
	count := int(binary.LittleEndian.Uint32(payload[1:5]))
	offset := 5
	entries := make([]Entry, 0, count)
	for i := 0; i < count; i++ {
		if offset+1+8+4+4 > len(payload) {
			return nil, ErrClosed
		}
		flags := payload[offset]
		offset++
		seq := binary.LittleEndian.Uint64(payload[offset:])
		offset += 8
		keyLen := int(binary.LittleEndian.Uint32(payload[offset:]))
		offset += 4
		valueLen := int(binary.LittleEndian.Uint32(payload[offset:]))
		offset += 4
		if offset+keyLen+valueLen > len(payload) {
			return nil, ErrClosed
		}
		key := append([]byte(nil), payload[offset:offset+keyLen]...)
		offset += keyLen
		value := append([]byte(nil), payload[offset:offset+valueLen]...)
		offset += valueLen
		entries = append(entries, Entry{
			Key: key, Value: value, Seq: seq, Deleted: flags&1 == 1,
		})
	}
	return entries, nil
}

func writeWALBatch(file *os.File, entries []Entry) error {
	payload := encodeWALBatch(entries)
	frame := make([]byte, 12+len(payload))
	copy(frame[0:4], walMagic)
	binary.LittleEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	copy(frame[12:], payload)
	if _, err := file.Write(frame); err != nil {
		return err
	}
	return file.Sync()
}

// replayWAL replays the complete CRC-valid prefix. A torn final frame is
// ignored instead of preventing recovery.
func replayWAL(path string, apply func(Entry)) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	var maxSeq uint64
	offset := 0
	for offset+12 <= len(data) {
		if string(data[offset:offset+4]) != walMagic {
			break
		}
		payloadLen := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		checksum := binary.LittleEndian.Uint32(data[offset+8 : offset+12])
		end := offset + 12 + payloadLen
		if payloadLen < 0 || end > len(data) {
			break
		}
		payload := data[offset+12 : end]
		if crc32.ChecksumIEEE(payload) != checksum {
			break
		}
		entries, err := decodeWALBatch(payload)
		if err != nil {
			break
		}
		for _, entry := range entries {
			apply(entry)
			if entry.Seq > maxSeq {
				maxSeq = entry.Seq
			}
		}
		offset = end
	}
	return maxSeq, nil
}

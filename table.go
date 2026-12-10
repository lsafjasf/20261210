package rangeconverge

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

const tableMagic = "RCST"

type TableInfo struct {
	ID      uint64 `json:"id"`
	Path    string `json:"path"`
	Records int    `json:"records"`
	MinSeq  uint64 `json:"min_seq"`
	MaxSeq  uint64 `json:"max_seq"`
}

type Table struct {
	info TableInfo
	File *os.File
	Data []byte
	refs sync.WaitGroup
	once sync.Once
}

func (table *Table) Acquire()        { table.refs.Add(1) }
func (table *Table) Release()        { table.refs.Done() }
func (table *Table) ID() uint64      { return table.info.ID }
func (table *Table) Path() string    { return table.info.Path }
func (table *Table) Info() TableInfo { return table.info }

func encodeRecord(dst []byte, entry Entry) []byte {
	header := make([]byte, 21)
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(header[8:16], entry.Seq)
	if entry.Deleted {
		header[16] = 1
	}
	hash := crc32.NewIEEE()
	_, _ = hash.Write(header[:17])
	_, _ = hash.Write(entry.Key)
	_, _ = hash.Write(entry.Value)
	binary.LittleEndian.PutUint32(header[17:21], hash.Sum32())
	dst = append(dst, header...)
	dst = append(dst, entry.Key...)
	dst = append(dst, entry.Value...)
	return dst
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

// WriteTableFile writes sorted unique entries to a durable immutable SST.
func WriteTableFile(dir string, id uint64, entries []Entry) (*Table, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	finalName := filepath.Join(dir, "table-"+padID(id)+".sst")
	tempName := filepath.Join(dir, ".table-"+padID(id)+".tmp")
	file, err := os.OpenFile(tempName, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	buffer := make([]byte, 0, 64*1024)
	var minSeq, maxSeq uint64
	for _, entry := range entries {
		buffer = encodeRecord(buffer, entry)
		if len(buffer) >= 256*1024 {
			if _, err := file.Write(buffer); err != nil {
				_ = file.Close()
				return nil, err
			}
			buffer = buffer[:0]
		}
		if minSeq == 0 || entry.Seq < minSeq {
			minSeq = entry.Seq
		}
		if entry.Seq > maxSeq {
			maxSeq = entry.Seq
		}
	}
	if len(buffer) > 0 {
		if _, err := file.Write(buffer); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	if err := os.Rename(tempName, finalName); err != nil {
		return nil, err
	}
	if err := syncDirectory(dir); err != nil {
		return nil, err
	}
	return OpenTable(TableInfo{
		ID: id, Path: finalName, Records: len(entries), MinSeq: minSeq, MaxSeq: maxSeq,
	})
}

func padID(id uint64) string {
	const digits = "0123456789"
	var encoded [20]byte
	for i := len(encoded) - 1; i >= 0; i-- {
		encoded[i] = digits[id%10]
		id /= 10
	}
	return string(encoded[:])
}

func OpenTable(info TableInfo) (*Table, error) {
	file, err := os.Open(info.Path)
	if err != nil {
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	size := int(stat.Size())
	var data []byte
	if size > 0 {
		data, err = syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_PRIVATE)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	return &Table{info: info, File: file, Data: data}, nil
}

func (table *Table) Close() error {
	var closeErr error
	table.once.Do(func() {
		if table.Data != nil {
			if err := syscall.Munmap(table.Data); err != nil {
				closeErr = err
			}
			table.Data = nil
		}
		if table.File != nil {
			closeErr = table.File.Close()
		}
	})
	return closeErr
}

func (table *Table) Destroy() error {
	table.refs.Wait()
	path := table.info.Path
	if err := table.Close(); err != nil {
		return err
	}
	return os.Remove(path)
}

type tableCursor struct {
	table *Table
	off   int
	err   error
}

func newTableCursor(table *Table) *tableCursor {
	return &tableCursor{table: table}
}

func (cursor *tableCursor) Next() (Entry, bool) {
	data := cursor.table.Data
	if cursor.off >= len(data) {
		return Entry{}, false
	}
	if len(data)-cursor.off < 21 {
		cursor.err = ErrClosed
		return Entry{}, false
	}
	header := data[cursor.off : cursor.off+21]
	keyLen := int(binary.LittleEndian.Uint32(header[0:4]))
	valueLen := int(binary.LittleEndian.Uint32(header[4:8]))
	seq := binary.LittleEndian.Uint64(header[8:16])
	flags := header[16]
	checksum := binary.LittleEndian.Uint32(header[17:21])
	recordEnd := cursor.off + 21 + keyLen + valueLen
	if keyLen < 0 || valueLen < 0 || recordEnd > len(data) {
		cursor.err = ErrClosed
		return Entry{}, false
	}
	key := data[cursor.off+21 : cursor.off+21+keyLen]
	valueStart := cursor.off + 21 + keyLen
	value := data[valueStart:recordEnd]
	hash := crc32.NewIEEE()
	_, _ = hash.Write(header[:17])
	_, _ = hash.Write(key)
	_, _ = hash.Write(value)
	if hash.Sum32() != checksum {
		cursor.err = ErrClosed
		return Entry{}, false
	}
	cursor.off = recordEnd
	return Entry{Key: key, Value: value, Seq: seq, Deleted: flags&1 == 1}, true
}

func (cursor *tableCursor) Err() error { return cursor.err }

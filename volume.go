package volreplace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
)

// Volume is a fixed-size, randomly addressable byte store. Implementations must
// make Read, Write, and Sync safe for concurrent use. Read and Write return an
// error unless the complete requested range was transferred.
type Volume interface {
	Size() int64
	// UsedBytes reports allocated capacity. It is used to enforce the temporary
	// space budget for the replacement target.
	UsedBytes() int64
	Read(ctx context.Context, off int64, p []byte) (int, error)
	Write(ctx context.Context, off int64, p []byte) (int, error)
	Sync(ctx context.Context) error
	Close() error
}

var (
	ErrClosed     = errors.New("volume is closed")
	ErrOutOfRange = errors.New("volume range is out of bounds")
)

// MemoryVolume is a deterministic Volume for tests and local simulations.
type MemoryVolume struct {
	mu     sync.RWMutex
	data   []byte
	used   int64
	closed bool
}

func NewMemoryVolume(size, used int64) (*MemoryVolume, error) {
	if size < 0 || used < 0 || used > size {
		return nil, fmt.Errorf("%w: size=%d used=%d", ErrOutOfRange, size, used)
	}
	return &MemoryVolume{data: make([]byte, size), used: used}, nil
}

func (v *MemoryVolume) Size() int64 { return int64(len(v.data)) }

func (v *MemoryVolume) UsedBytes() int64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.used
}

func (v *MemoryVolume) Read(ctx context.Context, off int64, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return 0, ErrClosed
	}
	if err := checkRange(off, len(p), int64(len(v.data))); err != nil {
		return 0, err
	}
	copy(p, v.data[off:off+int64(len(p))])
	return len(p), nil
}

func (v *MemoryVolume) Write(ctx context.Context, off int64, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return 0, ErrClosed
	}
	if err := checkRange(off, len(p), int64(len(v.data))); err != nil {
		return 0, err
	}
	copy(v.data[off:off+int64(len(p))], p)
	return len(p), nil
}

func (v *MemoryVolume) Sync(context.Context) error { return nil }

func (v *MemoryVolume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	v.data = nil
	return nil
}

// Bytes returns a copy of the volume contents for inspection.
func (v *MemoryVolume) Bytes() ([]byte, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return nil, ErrClosed
	}
	out := make([]byte, len(v.data))
	copy(out, v.data)
	return out, nil
}

// FileVolume is a fixed-size file-backed Volume. It keeps the file descriptor
// open for the lifetime of the migration.
type FileVolume struct {
	mu     sync.RWMutex
	file   *os.File
	size   int64
	closed bool
}

func OpenFileVolume(path string, size int64, create bool) (*FileVolume, error) {
	if size < 0 {
		return nil, fmt.Errorf("%w: size=%d", ErrOutOfRange, size)
	}
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return nil, err
	}
	if create {
		if err := f.Truncate(size); err != nil {
			_ = f.Close()
			return nil, err
		}
	} else {
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		if info.Size() < size {
			_ = f.Close()
			return nil, fmt.Errorf("%w: file=%d requested=%d", ErrOutOfRange, info.Size(), size)
		}
	}
	return &FileVolume{file: f, size: size}, nil
}

func (v *FileVolume) Size() int64 { return v.size }

func (v *FileVolume) UsedBytes() int64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return 0
	}
	info, err := v.file.Stat()
	if err != nil {
		return 0
	}
	return info.Sys().(*syscall.Stat_t).Blocks * 512
}

func (v *FileVolume) Read(ctx context.Context, off int64, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return 0, ErrClosed
	}
	if err := checkRange(off, len(p), v.size); err != nil {
		return 0, err
	}
	n, err := v.file.ReadAt(p, off)
	if err == nil && n != len(p) {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (v *FileVolume) Write(ctx context.Context, off int64, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return 0, ErrClosed
	}
	if err := checkRange(off, len(p), v.size); err != nil {
		return 0, err
	}
	n, err := v.file.WriteAt(p, off)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

func (v *FileVolume) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return ErrClosed
	}
	return v.file.Sync()
}

func (v *FileVolume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	return v.file.Close()
}

func checkRange(off int64, length int, size int64) error {
	if off < 0 || length < 0 || off > size || int64(length) > size-off {
		return ErrOutOfRange
	}
	return nil
}

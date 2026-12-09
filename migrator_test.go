package volreplace

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingVolume struct {
	Volume
	reads       atomic.Int64
	writes      atomic.Int64
	syncs       atomic.Int64
	closeCalls  atomic.Int64
	failWriteAt atomic.Int64
}

func (v *countingVolume) Read(ctx context.Context, off int64, p []byte) (int, error) {
	v.reads.Add(1)
	return v.Volume.Read(ctx, off, p)
}

func (v *countingVolume) Write(ctx context.Context, off int64, p []byte) (int, error) {
	n := v.writes.Add(1)
	if at := v.failWriteAt.Load(); at > 0 && n >= at {
		return 0, errors.New("injected target write failure")
	}
	return v.Volume.Write(ctx, off, p)
}

func (v *countingVolume) Sync(ctx context.Context) error {
	v.syncs.Add(1)
	return v.Volume.Sync(ctx)
}

func (v *countingVolume) Close() error {
	v.closeCalls.Add(1)
	return v.Volume.Close()
}

func newPair(t *testing.T, size, used int64) (*MemoryVolume, *countingVolume) {
	t.Helper()
	source, err := NewMemoryVolume(size, used)
	if err != nil {
		t.Fatal(err)
	}
	base, err := NewMemoryVolume(size, used)
	if err != nil {
		t.Fatal(err)
	}
	return source, &countingVolume{Volume: base}
}

func fillSequential(t *testing.T, source *MemoryVolume, blockSize int64) {
	t.Helper()
	data := make([]byte, source.Size())
	for off := int64(0); off < source.Size(); off += blockSize {
		n := min(blockSize, source.Size()-off)
		pattern := byte((off/blockSize)%251 + 1)
		for i := int64(0); i < n; i++ {
			data[off+i] = pattern
		}
	}
	if _, err := source.Write(context.Background(), 0, data); err != nil {
		t.Fatal(err)
	}
}

func testConfig(mode Mode, blockSize int64) Config {
	return Config{
		Mode:           mode,
		BlockSize:      blockSize,
		Retention:      10 * time.Millisecond,
		CutoverTimeout: time.Second,
	}
}

func TestParallelPreservesConcurrentWritesAcrossCutover(t *testing.T) {
	const (
		size      = 64 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)

	cfg := testConfig(ModeParallel, blockSize)
	cfg.CopyBytesPerSecond = 64 << 10
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	var (
		stop     atomic.Bool
		wg       sync.WaitGroup
		readErrs atomic.Int64
	)
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			for i := 0; !stop.Load(); i++ {
				block := int64(rng.Intn(size / blockSize))
				buf := bytes.Repeat([]byte{byte(i%251 + 1)}, blockSize)
				if _, err := m.Write(context.Background(), block*blockSize, buf); err != nil {
					t.Errorf("write failed: %v", err)
					return
				}
			}
		}(worker)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, blockSize)
		for !stop.Load() {
			off := int64(rand.Intn(size/blockSize)) * blockSize
			if _, err := m.Read(context.Background(), off, buf); err != nil {
				readErrs.Add(1)
			}
		}
	}()

	time.Sleep(80 * time.Millisecond)
	before := m.Snapshot()
	if before.WriteCount == 0 {
		t.Fatal("application writes did not continue during migration")
	}
	stop.Store(true)
	wg.Wait()
	if readErrs.Load() != 0 {
		t.Fatalf("observed %d read failures", readErrs.Load())
	}
	if err := m.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Cutover(context.Background()); err != nil {
		t.Fatal(err)
	}

	sourceData, err := source.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	memoryTarget := target.Volume.(*MemoryVolume)
	targetData, err := memoryTarget.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(sourceData, targetData) {
		t.Fatal("source and target diverged before cutover")
	}

	postWrite := bytes.Repeat([]byte{0xfe}, blockSize)
	if _, err := m.Write(context.Background(), 0, postWrite); err != nil {
		t.Fatal(err)
	}
	afterSource, _ := source.Bytes()
	afterTarget, _ := memoryTarget.Bytes()
	if bytes.Equal(afterSource[:blockSize], afterTarget[:blockSize]) {
		t.Fatal("post-cutover write was unexpectedly mirrored to old volume")
	}
	if !bytes.Equal(afterTarget[:blockSize], postWrite) {
		t.Fatal("acknowledged post-cutover write is missing from target")
	}
}

func TestProgressiveReadPromotesBlockAndReadsTarget(t *testing.T) {
	const (
		size      = 32 << 10
		blockSize = 4 << 10
		lastBlock = size/blockSize - 1
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)

	cfg := testConfig(ModeProgressive, blockSize)
	cfg.CopyBytesPerSecond = 8 << 10
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, blockSize)
	if _, err := m.Read(context.Background(), lastBlock*blockSize, buf); err != nil {
		t.Fatal(err)
	}
	if target.reads.Load() != 1 {
		t.Fatalf("progressive read served from old volume; target reads=%d", target.reads.Load())
	}
	snap := m.Snapshot()
	if snap.BytesCopied >= snap.BytesTotal {
		t.Fatal("test did not preserve a partially migrated state")
	}
	if snap.TempBytes > snap.TempLimit {
		t.Fatalf("temporary bytes %d exceed limit %d", snap.TempBytes, snap.TempLimit)
	}
}

func TestParallelReadWaitsForCutoverBeforeUsingTarget(t *testing.T) {
	const (
		size      = 16 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)
	cfg := testConfig(ModeParallel, blockSize)
	cfg.CopyBytesPerSecond = 8 << 10
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, blockSize)
	if _, err := m.Read(context.Background(), 0, buf); err != nil {
		t.Fatal(err)
	}
	if target.reads.Load() != 0 {
		t.Fatal("parallel mode must read the old volume during migration")
	}
}

func TestCutoverRejectsIncompleteCopy(t *testing.T) {
	const (
		size      = 16 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	cfg := testConfig(ModeParallel, blockSize)
	cfg.CopyBytesPerSecond = 4 << 10
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Cutover(context.Background()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("expected ErrNotReady, got %v", err)
	}
	if m.State() != StateMigrating {
		t.Fatalf("early cutover changed state to %s", m.State())
	}
}

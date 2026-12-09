package volreplace

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func migrateAndCutover(t *testing.T, m *Migrator) {
	t.Helper()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Cutover(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRetentionBlocksCleanupAndThenRoutesOnlyToTarget(t *testing.T) {
	const (
		size      = 16 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)
	cfg := testConfig(ModeParallel, blockSize)
	cfg.Retention = 20 * time.Millisecond
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	migrateAndCutover(t, m)

	snap := m.Snapshot()
	if snap.RetainedUntil.Sub(snap.SwitchedAt) < cfg.Retention {
		t.Fatalf("retention window is too short: %s", snap.RetainedUntil.Sub(snap.SwitchedAt))
	}
	if err := m.Cleanup(context.Background()); !errors.Is(err, ErrRetentionActive) {
		t.Fatalf("expected retention guard, got %v", err)
	}
	time.Sleep(cfg.Retention + 10*time.Millisecond)
	if err := m.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m.State() != StateRetired {
		t.Fatalf("expected retired state, got %s", m.State())
	}
	if target.closeCalls.Load() != 0 {
		t.Fatal("cleanup closed the new volume")
	}
	if _, err := source.Bytes(); !errors.Is(err, ErrClosed) {
		t.Fatalf("old volume is still readable after cleanup: %v", err)
	}
	buf := make([]byte, blockSize)
	if _, err := m.Read(context.Background(), 0, buf); err != nil {
		t.Fatalf("read after old-volume cleanup failed: %v", err)
	}
}

func TestDefaultRetentionIsTwoHours(t *testing.T) {
	source, target := newPair(t, 8<<10, 8<<10)
	cfg := testConfig(ModeParallel, 4<<10)
	cfg.Retention = 0
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	migrateAndCutover(t, m)
	snap := m.Snapshot()
	window := snap.RetainedUntil.Sub(snap.SwitchedAt)
	if window < 2*time.Hour || window > 2*time.Hour+time.Second {
		t.Fatalf("default retention = %s", window)
	}
}

func TestTargetFailurePreventsCutoverAndPreservesSource(t *testing.T) {
	const (
		size      = 16 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)
	before, err := source.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	target.failWriteAt.Store(2)
	m, err := NewMigrator(source, target, testConfig(ModeProgressive, blockSize))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(context.Background()); !errors.Is(err, ErrMigrationFailed) {
		t.Fatalf("expected migration failure, got %v", err)
	}
	if m.State() != StateFailed {
		t.Fatalf("expected failed state, got %s", m.State())
	}
	if err := m.Cutover(context.Background()); err == nil {
		t.Fatal("cutover succeeded after target failure")
	}
	after, err := source.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("source data changed after failed copy")
	}
}

func TestNewVolumeSmallerThanSourceIsRejected(t *testing.T) {
	source, _ := newPair(t, 16<<10, 16<<10)
	small, _ := NewMemoryVolume(8<<10, 8<<10)
	_, err := NewMigrator(source, small, testConfig(ModeParallel, 4<<10))
	if !errors.Is(err, ErrTargetTooSmall) {
		t.Fatalf("expected ErrTargetTooSmall, got %v", err)
	}
}

func TestCopyRateCannotConsumeMoreThanThirtyPercent(t *testing.T) {
	source, target := newPair(t, 8<<10, 8<<10)
	cfg := testConfig(ModeParallel, 4<<10)
	cfg.BaselineBytesPerSecond = 1000
	cfg.CopyBytesPerSecond = 301
	if _, err := NewMigrator(source, target, cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected invalid config, got %v", err)
	}
	cfg.CopyBytesPerSecond = 300
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Close()
	if got := m.Snapshot().CopyBytesPerSecond; got != 300 {
		t.Fatalf("copy rate = %d, want 300", got)
	}
}

func TestTemporarySpaceBudgetIsTwentyPercentOfTargetUsed(t *testing.T) {
	const used = 10 << 20
	source, target := newPair(t, used, used)
	m, err := NewMigrator(source, target, testConfig(ModeParallel, 64<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	snap := m.Snapshot()
	want := int64(float64(used) * MaxTempRatio)
	if snap.TempLimit != want {
		t.Fatalf("temp limit = %d, want %d", snap.TempLimit, want)
	}
	if snap.TempBytes > want {
		t.Fatalf("temp bytes = %d, limit %d", snap.TempBytes, want)
	}
}

func TestConcurrentCutoverNeverLosesAcknowledgedWrites(t *testing.T) {
	const (
		size      = 64 << 10
		blockSize = 4 << 10
	)
	source, target := newPair(t, size, size)
	fillSequential(t, source, blockSize)
	cfg := testConfig(ModeProgressive, blockSize)
	cfg.CopyBytesPerSecond = 128 << 10
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	var (
		acknowledged atomic.Int64
		stop         atomic.Bool
		expected     [16]byte
		wg           sync.WaitGroup
	)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for n := 0; !stop.Load(); n++ {
				block := id*4 + n%4
				off := int64(block) * blockSize
				value := byte(n%251 + 1)
				if _, err := m.Write(context.Background(), off, []byte{value}); err == nil {
					acknowledged.Add(1)
					expected[block] = value
				}
			}
		}(i)
	}
	for n := 0; n < 1000; n++ {
		if m.Snapshot().Ready() {
			break
		}
		time.Sleep(100 * time.Microsecond)
	}
	if err := m.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Cutover(context.Background()); err != nil {
		t.Fatal(err)
	}
	stop.Store(true)
	wg.Wait()

	if acknowledged.Load() == 0 {
		t.Fatal("no writes were acknowledged")
	}
	if m.Snapshot().CutoverDuration > cfg.CutoverTimeout {
		t.Fatal("cutover exceeded its deadline")
	}
	targetData, err := target.Volume.(*MemoryVolume).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	for block, want := range expected {
		if got := targetData[int64(block)*blockSize]; got != want {
			t.Fatalf("block %d lost acknowledged value: got %d want %d", block, got, want)
		}
	}
}

type blockingTarget struct {
	*countingVolume
	blockAt atomic.Int64
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (v *blockingTarget) Write(ctx context.Context, off int64, p []byte) (int, error) {
	n := v.writes.Add(1)
	if at := v.blockAt.Load(); at > 0 && n >= at {
		v.once.Do(func() { close(v.started) })
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-v.release:
		}
	}
	return v.Volume.Write(ctx, off, p)
}

func TestCutoverHonorsDeadlineWhileWriteIsInFlight(t *testing.T) {
	const blockSize = 4 << 10
	source, targetBase := newPair(t, blockSize, blockSize)
	fillSequential(t, source, blockSize)
	target := &blockingTarget{
		countingVolume: targetBase,
		started:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	target.blockAt.Store(2)

	cfg := testConfig(ModeParallel, blockSize)
	cfg.CutoverTimeout = 30 * time.Millisecond
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	writeDone := make(chan error, 1)
	go func() {
		_, err := m.Write(context.Background(), 0, []byte{0xaa})
		writeDone <- err
	}()
	select {
	case <-target.started:
	case <-time.After(time.Second):
		t.Fatal("write did not reach the target")
	}
	if err := m.Cutover(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected cutover deadline, got %v", err)
	}
	if m.State() != StateMigrating {
		t.Fatalf("timed-out cutover changed state to %s", m.State())
	}
	close(target.release)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if err := m.Cutover(context.Background()); err != nil {
		t.Fatal(err)
	}
}

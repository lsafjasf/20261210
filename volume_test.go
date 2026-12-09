package volreplace

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestFileVolumeMigratesEndToEnd(t *testing.T) {
	const size = 64 << 10
	dir := t.TempDir()
	source, err := OpenFileVolume(filepath.Join(dir, "old.vol"), size, true)
	if err != nil {
		t.Fatal(err)
	}
	target, err := OpenFileVolume(filepath.Join(dir, "new.vol"), size, true)
	if err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	defer source.Close()
	defer target.Close()

	want := bytes.Repeat([]byte{0x5a}, size)
	if _, err := source.Write(context.Background(), 0, want); err != nil {
		t.Fatal(err)
	}

	cfg := testConfig(ModeProgressive, 4<<10)
	cfg.Retention = 20 * time.Millisecond
	m, err := NewMigrator(source, target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	migrateAndCutover(t, m)

	got := make([]byte, size)
	if _, err := target.Read(context.Background(), 0, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("file-backed migration produced incorrect target data")
	}
}

func TestVolumeRangeValidation(t *testing.T) {
	volume, err := NewMemoryVolume(8, 8)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := volume.Read(context.Background(), 6, buf); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("expected range error, got %v", err)
	}
}

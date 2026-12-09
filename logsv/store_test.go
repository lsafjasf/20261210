package logsv

import (
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"
)

func testStore(t *testing.T, opts *Options) *Store {
	t.Helper()
	dir := t.TempDir()
	if opts == nil {
		opts = &Options{}
	}
	opts.GCInterval = 50 * time.Millisecond
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestBasicPutGetDelete(t *testing.T) {
	s := testStore(t, nil)
	val := bytes.Repeat([]byte("v"), 10000)
	if err := s.Put("k1", val, nil); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("k1")
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("get: err=%v match=%v", err, bytes.Equal(got, val))
	}
	if err := s.Delete("k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("k1"); err != ErrNotFound {
		t.Fatalf("after delete: %v", err)
	}
	if _, err := s.Get("missing"); err != ErrNotFound {
		t.Fatalf("missing: %v", err)
	}
}

func TestOverwriteKeepsLatest(t *testing.T) {
	s := testStore(t, nil)
	for i := 0; i < 50; i++ {
		v := bytes.Repeat([]byte{byte(i)}, 8192)
		if err := s.Put("hot", v, nil); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Get("hot")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte{49}, 8192)) {
		t.Fatal("stale value returned")
	}
}

func TestTTLExpiry(t *testing.T) {
	s := testStore(t, nil)
	if err := s.Put("temp", make([]byte, 8192), &PutOptions{TTL: 60 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("temp"); err != nil {
		t.Fatalf("should be alive: %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	if _, err := s.Get("temp"); err != ErrNotFound {
		t.Fatalf("should be expired: %v", err)
	}
}

func TestReopenPersists(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{GCInterval: time.Hour}
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	val := bytes.Repeat([]byte("x"), 20000)
	for i := 0; i < 20; i++ {
		if err := s.Put(fmt.Sprintf("k%02d", i), val, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Delete("k00"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for i := 1; i < 20; i++ {
		got, err := s2.Get(fmt.Sprintf("k%02d", i))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("k%02d: err=%v", i, err)
		}
	}
	if _, err := s2.Get("k00"); err != ErrNotFound {
		t.Fatalf("deleted key resurrected: %v", err)
	}
}

func TestGCReclaimsAndPromotes(t *testing.T) {
	opts := &Options{
		SegmentMaxBytes:   256 << 10,
		YoungGarbageRatio: 0.05,
	}
	s := testStore(t, opts)
	val := make([]byte, 32768)
	// Interleave stable keys with churn keys, then churn repeatedly so
	// segments mix live and garbage records.
	for i := 0; i < 20; i++ {
		s.Put(fmt.Sprintf("g%d", i), val, nil)
		s.Put(fmt.Sprintf("c%d", i), val, nil)
	}
	for round := 0; round < 8; round++ {
		for i := 0; i < 20; i++ {
			if err := s.Put(fmt.Sprintf("c%d", i), val, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	before := s.Stats()
	s.collectOnce(true)
	after := s.Stats()
	if after.Reclaimed == 0 {
		t.Fatal("GC reclaimed nothing")
	}
	if after.SegmentBytes >= before.SegmentBytes {
		t.Fatalf("segment bytes did not shrink: before=%d after=%d",
			before.SegmentBytes, after.SegmentBytes)
	}
	// All live keys still readable after collection.
	for i := 0; i < 20; i++ {
		if _, err := s.Get(fmt.Sprintf("g%d", i)); err != nil {
			t.Fatalf("live key lost after GC: %v", err)
		}
	}
	// Live data should have been promoted to an old-generation segment.
	foundOld := false
	s.mu.Lock()
	for _, seg := range s.segments {
		if seg.gen == GenOld && seg.liveBytes.Load() > 0 {
			foundOld = true
		}
	}
	s.mu.Unlock()
	if !foundOld {
		t.Fatal("no old-generation segment with live data after GC")
	}
}

func TestGCExpiresAndFrees(t *testing.T) {
	opts := &Options{SegmentMaxBytes: 128 << 10}
	s := testStore(t, opts)
	val := make([]byte, 16384)
	for i := 0; i < 40; i++ {
		if err := s.Put(fmt.Sprintf("e%d", i), val, &PutOptions{TTL: 80 * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	s.collectOnce(true)
	snap := s.Stats()
	if snap.GarbageTotal == 0 || snap.Reclaimed == 0 {
		t.Fatalf("expired data not reclaimed: %+v", snap)
	}
}

func TestDeleteTombstoneSurvivesGCAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{SegmentMaxBytes: 128 << 10, GCInterval: time.Hour}
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	val := make([]byte, 16384)
	for i := 0; i < 30; i++ {
		s.Put(fmt.Sprintf("d%d", i), val, nil)
	}
	for i := 0; i < 30; i++ {
		s.Delete(fmt.Sprintf("d%d", i))
	}
	s.collectOnce(true)
	s.Close()

	s2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for i := 0; i < 30; i++ {
		if _, err := s2.Get(fmt.Sprintf("d%d", i)); err != ErrNotFound {
			t.Fatalf("d%d resurrected", i)
		}
	}
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}

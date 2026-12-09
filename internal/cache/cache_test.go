package cache

import (
	"testing"
	"time"
)

func TestPutGetDelete(t *testing.T) {
	c := New(8, 100)
	if c.Put("a", []byte("hello")) {
		t.Fatal("new key must not evict")
	}
	if got, ok := c.Get("a"); !ok || string(got) != "hello" {
		t.Fatalf("get = %q,%v want hello,true", got, ok)
	}
	if _, ok := c.Get("missing"); ok {
		t.Fatal("missing key should not be found")
	}
	if !c.Delete("a") {
		t.Fatal("delete should report true")
	}
	if _, ok := c.Get("a"); ok {
		t.Fatal("key must be gone after delete")
	}
}

func TestValueIsolation(t *testing.T) {
	c := New(4, 100)
	v := []byte("orig")
	c.Put("k", v)
	v[0] = 'X' // mutate caller buffer
	got, _ := c.Get("k")
	if string(got) != "orig" {
		t.Fatalf("stored value leaked caller mutation: %q", got)
	}
	got[0] = 'Y' // mutate returned buffer
	again, _ := c.Get("k")
	if string(again) != "orig" {
		t.Fatalf("returned buffer aliases stored value: %q", again)
	}
}

func TestHardCapEvictsLRU(t *testing.T) {
	c := New(1, 3) // single shard, cap 3
	c.Put("k1", []byte("v"))
	c.Put("k2", []byte("v"))
	c.Put("k3", []byte("v"))
	evicted := c.Put("k4", []byte("v"))
	if !evicted {
		t.Fatal("insert past cap must evict")
	}
	if _, ok := c.Get("k1"); ok {
		t.Fatal("LRU tail k1 should have been evicted")
	}
	for _, k := range []string{"k2", "k3", "k4"} {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("key %s should remain", k)
		}
	}
	if st := c.Snapshot(); st.Entries != 3 {
		t.Fatalf("entries=%d want 3", st.Entries)
	}
}

func TestSweepColdOnly(t *testing.T) {
	c := New(2, 1000)
	for i := 0; i < 100; i++ {
		c.Put(key(i), []byte("value"))
	}
	// Touch half the keys so they stay hot.
	for i := 0; i < 50; i++ {
		c.Get(key(i))
	}
	time.Sleep(20 * time.Millisecond)
	// Re-touch the hot set after aging so only the other half is cold.
	for i := 0; i < 50; i++ {
		c.Get(key(i))
	}

	var removed int64
	for i := 0; i < c.ShardCount(); i++ {
		res := c.SweepShard(i, 10*time.Millisecond, 0.0)
		removed += res.Removed
	}
	if removed == 0 {
		t.Fatal("sweep removed nothing; cold entries expected")
	}
	st := c.Snapshot()
	if st.Entries != 100-removed {
		t.Fatalf("entries=%d want %d", st.Entries, 100-removed)
	}
	// Hot keys must survive regardless of which shard they live in.
	hotFound := 0
	for i := 0; i < 50; i++ {
		if _, ok := c.Get(key(i)); ok {
			hotFound++
		}
	}
	if hotFound != 50 {
		t.Fatalf("hot keys preserved=%d want 50", hotFound)
	}
}

func TestSweepCompaction(t *testing.T) {
	c := New(1, 1000)
	for i := 0; i < 100; i++ {
		c.Put(key(i), []byte("v"))
	}
	time.Sleep(5 * time.Millisecond)
	res := c.SweepShard(0, time.Millisecond, 0.5)
	if !res.Compacted || res.Removed < 50 {
		t.Fatalf("expected compaction, got removed=%d compacted=%v", res.Removed, res.Compacted)
	}
}

func key(i int) string {
	return "key-" + itoa(i)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}

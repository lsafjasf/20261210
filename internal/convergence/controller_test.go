package convergence

import (
	"testing"
	"time"

	"worksetcache/internal/cache"
)

func TestControllerReclaimsColdEntries(t *testing.T) {
	c := cache.New(4, 10000)
	for i := 0; i < 400; i++ {
		c.Put(testKey(i), make([]byte, 128))
	}

	cfg := DefaultConfig()
	cfg.Mode = ModeOn
	cfg.RetainFor = 20 * time.Millisecond
	cfg.TickInterval = 5 * time.Millisecond
	cfg.ShardsPerTick = 2
	cfg.ReleaseMinGap = time.Hour // do not FreeOSMemory in unit tests
	ctl := New(c, cfg)
	ctl.Start()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && c.Snapshot().Entries > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	ctl.Stop()

	if got := c.Snapshot().Entries; got != 0 {
		t.Fatalf("entries after convergence=%d want 0", got)
	}
	if ctl.Counters().Removed.Load() == 0 {
		t.Fatal("controller recorded no removals")
	}
}

func TestControllerOffDoesNothing(t *testing.T) {
	c := cache.New(4, 10000)
	for i := 0; i < 100; i++ {
		c.Put(testKey(i), make([]byte, 64))
	}
	cfg := DefaultConfig()
	cfg.Mode = ModeOff
	cfg.TickInterval = 5 * time.Millisecond
	ctl := New(c, cfg)
	ctl.Start()
	time.Sleep(100 * time.Millisecond)
	ctl.Stop()

	if got := c.Snapshot().Entries; got != 100 {
		t.Fatalf("off-mode convergence removed entries: %d", got)
	}
	if ctl.Counters().Sweeps.Load() != 0 {
		t.Fatalf("off-mode ran sweeps: %d", ctl.Counters().Sweeps.Load())
	}
}

func TestLiveConfigSwap(t *testing.T) {
	c := cache.New(4, 10000)
	cfg := DefaultConfig()
	cfg.Mode = ModeOff
	ctl := New(c, cfg)
	if ctl.Config().Mode != ModeOff {
		t.Fatal("initial mode wrong")
	}
	cfg.Mode = ModeAuto
	cfg.RetainFor = time.Second
	ctl.Replace(cfg)
	got := ctl.Config()
	if got.Mode != ModeAuto || got.RetainFor != time.Second {
		t.Fatalf("live swap failed: %+v", got)
	}
}

func testKey(i int) string {
	return "k-" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + "-" + itoa(i)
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

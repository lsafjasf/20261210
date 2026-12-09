// Package convergence runs the background working-set reclamation loop.
package convergence

import (
	"runtime/debug"
	"sync/atomic"
	"time"

	"worksetcache/internal/cache"
)

// Mode controls the background loop.
const (
	ModeOff  = "off"  // loop idle: no background reclamation at all
	ModeOn   = "on"   // fixed-cadence budgeted sweeps
	ModeAuto = "auto" // cadence adapts to how much cold data exists
)

// Config is a replaceable, atomically swapped controller configuration.
type Config struct {
	Mode             string
	RetainFor        time.Duration
	TickInterval     time.Duration
	ShardsPerTick    int
	CompactFraction  float64
	ReleaseThreshold int64         // bytes freed between OS memory releases
	ReleaseMinGap    time.Duration // minimum gap between FreeOSMemory calls
	AutoIdleTick     time.Duration // tick used by auto mode when nothing is cold
}

func DefaultConfig() Config {
	return Config{
		Mode:             ModeOn,
		RetainFor:        30 * time.Second,
		TickInterval:     25 * time.Millisecond,
		ShardsPerTick:    4,
		CompactFraction:  0.25,
		ReleaseThreshold: 16 << 20,
		ReleaseMinGap:    5 * time.Second,
		AutoIdleTick:     500 * time.Millisecond,
	}
}

// Counters are cumulative background-activity counters.
type Counters struct {
	Sweeps        atomic.Int64
	Removed       atomic.Int64
	BytesFreed    atomic.Int64
	Compactions   atomic.Int64
	OSReleases    atomic.Int64
	LastSweepUnix atomic.Int64
}

// Controller owns the background goroutine lifecycle.
type Controller struct {
	cache *cache.Cache
	cfg   atomic.Pointer[Config]
	c     Counters

	freedSinceRelease atomic.Int64
	lastRelease       atomic.Int64

	stopCh chan struct{}
	doneCh chan struct{}
}

func New(c *cache.Cache, cfg Config) *Controller {
	ctl := &Controller{
		cache:  c,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	ctl.cfg.Store(&cfg)
	return ctl
}

func (c *Controller) Config() Config { return *c.cfg.Load() }

// Replace swaps configuration live; the next tick picks it up.
func (c *Controller) Replace(cfg Config) { c.cfg.Store(&cfg) }

func (c *Controller) Counters() *Counters { return &c.c }

func (c *Controller) Start() { go c.loop() }

func (c *Controller) Stop() {
	close(c.stopCh)
	<-c.doneCh
}

func (c *Controller) loop() {
	defer close(c.doneCh)
	var nextShard int
	autoDelay := time.Duration(0)

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-timer.C:
		}

		cfg := c.Config()
		delay := cfg.TickInterval

		if cfg.Mode != ModeOff {
			reclaimed := c.tick(nextShard, cfg)
			nextShard = (nextShard + cfg.ShardsPerTick) % c.cache.ShardCount()

			if cfg.Mode == ModeAuto {
				if reclaimed == 0 {
					autoDelay = min(cfg.AutoIdleTick, max(autoDelay, cfg.TickInterval)*2)
				} else {
					autoDelay = 0
				}
				delay = cfg.TickInterval + autoDelay
			}
		}
		timer.Reset(delay)
	}
}

// tick sweeps one budgeted batch of shards and maybe returns memory to the OS.
func (c *Controller) tick(start int, cfg Config) int64 {
	n := c.cache.ShardCount()
	batch := max(1, cfg.ShardsPerTick)
	var reclaimed int64
	var bytesReclaimed int64

	for i := 0; i < batch && i < n; i++ {
		idx := (start + i) % n
		res := c.cache.SweepShard(idx, cfg.RetainFor, cfg.CompactFraction)
		c.c.Sweeps.Add(1)
		c.c.Removed.Add(res.Removed)
		c.c.BytesFreed.Add(res.BytesFreed)
		bytesReclaimed += res.BytesFreed
		if res.Compacted {
			c.c.Compactions.Add(1)
		}
		reclaimed += res.Removed
	}
	c.c.LastSweepUnix.Store(time.Now().Unix())

	if c.freedSinceRelease.Add(bytesReclaimed) > 0 {
		c.maybeRelease(cfg)
	}
	return reclaimed
}

func (c *Controller) maybeRelease(cfg Config) {
	now := time.Now()
	last := time.Unix(0, c.lastRelease.Load())
	if now.Sub(last) < cfg.ReleaseMinGap {
		return
	}
	if c.freedSinceRelease.Load() < cfg.ReleaseThreshold {
		return
	}
	// Only one releaser at a time; compare-and-swap the last-release stamp.
	if !c.lastRelease.CompareAndSwap(last.UnixNano(), now.UnixNano()) {
		return
	}
	c.freedSinceRelease.Store(0)
	debug.FreeOSMemory()
	c.c.OSReleases.Add(1)
}

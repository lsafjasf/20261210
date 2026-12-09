package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"lineageengine/pkg/engine"
)

// ownerPool maintains a rotating set of registered ownership scopes.
type ownerPool struct {
	e       *engine.Engine
	mu      sync.Mutex
	ids     []string
	counter int
	live    int
}

func newOwnerPool(e *engine.Engine, n, livePerOwner int) *ownerPool {
	p := &ownerPool{e: e, live: livePerOwner}
	for i := 0; i < n; i++ {
		p.add()
	}
	return p
}

func (p *ownerPool) add() string {
	p.counter++
	id := fmt.Sprintf("owner-%05d", p.counter)
	if err := p.e.RegisterOwner(id); err != nil {
		panic(err)
	}
	for i := 0; i < p.live; i++ {
		if _, err := p.e.Submit(context.Background(),
			engine.SubmitOptions{OwnerID: id, Name: "resident", Kind: engine.UnitKindResident}, residentWork, false); err != nil {
			panic(err)
		}
	}
	p.mu.Lock()
	p.ids = append(p.ids, id)
	p.mu.Unlock()
	return id
}

func (p *ownerPool) pick() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ids[len(p.ids)-1]
}

// retireOne retires the oldest owner and registers a replacement so the
// active ownership set stays constant while orphans are continuously created.
func (p *ownerPool) retireOne() string {
	p.mu.Lock()
	if len(p.ids) < 2 {
		p.mu.Unlock()
		return p.add()
	}
	id := p.ids[0]
	p.ids = p.ids[1:]
	p.mu.Unlock()
	if err := p.e.RetireOwner(id); err != nil {
		panic(err)
	}
	return p.add()
}

// runPhase drives a fixed-rate request load alongside periodic owner
// retirement for the full pressure window.
func runPhase(e *engine.Engine, duration time.Duration, ownerCount, rps int, retireEvery time.Duration, livePerOwner int) {
	pool := newOwnerPool(e, ownerCount, livePerOwner)
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var rejected atomic.Int64
	var wg sync.WaitGroup

	// Fixed-rate request generator: one tick per request interval, with
	// fan-out workers consuming request tokens so a slow tick never blocks.
	tokens := make(chan struct{}, 1024)
	producers := 8
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range tokens {
				owner := pool.pick()
				_, err := e.Submit(ctx, engine.SubmitOptions{OwnerID: owner, Name: "request"}, workItem, false)
				if err != nil {
					rejected.Add(1)
				}
			}
		}()
	}

	interval := time.Second / time.Duration(rps)
	if interval <= 0 {
		interval = time.Microsecond
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	retire := time.NewTicker(retireEvery)
	defer retire.Stop()

	var retired int64
	for {
		select {
		case <-ctx.Done():
			close(tokens)
			wg.Wait()
			fmt.Printf("pressure_phase_done retired_owners=%d rejected=%d\n",
				atomic.LoadInt64(&retired), rejected.Load())
			return
		case <-retire.C:
			pool.retireOne()
			atomic.AddInt64(&retired, 1)
		case <-tick.C:
			select {
			case tokens <- struct{}{}:
			default: // token ring saturated; producers keep up under sizing
			}
		}
	}
}

// settle retires every remaining owner and waits for the reaper to drain all
// outstanding orphans, bounded by the 30s reclamation contract.
func settle(e *engine.Engine) {
	lin := e.LineageSnapshot()
	for _, ov := range lin.Owners {
		if !ov.Retired {
			_ = e.RetireOwner(ov.OwnerID)
		}
	}
	deadline := time.Now().Add(31 * time.Second)
	for time.Now().Before(deadline) {
		s := e.Snapshot()
		if s.OutstandingOrphans == 0 && s.Running == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

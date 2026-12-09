package resolver

import (
	"time"
)

// Source provides the latest resolution generation from the upstream
// naming system.
type Source interface {
	// Fetch returns the newest generation; changed is false when the
	// upstream result is unchanged since lastFetch.
	Fetch(lastFetch time.Time) (gen *Generation, changed bool)
}

// Refresher polls the Source and publishes new generations into the
// Resolver.
//
// Refresh-frequency reduction: the effective poll interval is
// baseline/0.7, i.e. the refresh frequency is 30% lower than the
// baseline. Correctness does not depend on refresh cadence — stale
// addresses are evicted by the HealthChecker within its own (much
// shorter) interval — so the slower cadence only trades a bounded
// amount of result freshness for upstream load.
type Refresher struct {
	resolver *Resolver
	source   Source
	interval time.Duration

	stopCh  chan struct{}
	stopped chan struct{}
}

// BaselineIntervalFor converts a baseline refresh interval to the
// reduced-frequency interval (frequency * 0.7).
func BaselineIntervalFor(baseline time.Duration) time.Duration {
	return time.Duration(float64(baseline) / 0.7)
}

// NewRefresher starts the refresh loop with the reduced frequency.
func NewRefresher(r *Resolver, src Source, baselineInterval time.Duration) *Refresher {
	f := &Refresher{
		resolver: r,
		source:   src,
		interval: BaselineIntervalFor(baselineInterval),
		stopCh:   make(chan struct{}),
		stopped:  make(chan struct{}),
	}
	go f.loop()
	return f
}

// Interval exposes the effective (reduced-frequency) poll interval.
func (f *Refresher) Interval() time.Duration { return f.interval }

func (f *Refresher) loop() {
	defer close(f.stopped)
	t := time.NewTicker(f.interval)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-f.stopCh:
			return
		case now := <-t.C:
			gen, changed := f.source.Fetch(last)
			last = now
			if !changed || gen == nil {
				// Unchanged generations cost no downstream work:
				// this is where the saved 30% goes.
				f.resolver.metrics.refreshSkipped.Add(1)
				continue
			}
			f.resolver.metrics.refreshes.Add(1)
			f.resolver.Publish(gen)
		}
	}
}

// Close stops the refresher.
func (f *Refresher) Close() {
	close(f.stopCh)
	<-f.stopped
}

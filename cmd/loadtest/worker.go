package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"time"
)

// worker issues requests until ctx is canceled. The rate ticker, when set,
// gates the whole pool so the aggregate RPS stays near the configured cap.
func (d *driver) worker(ctx context.Context, rate <-chan struct{}, wg *sync.WaitGroup, seed uint64) {
	defer wg.Done()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	val := make([]byte, d.cfg.ValueBytes)
	for i := range val {
		val[i] = byte(rng.IntN(256))
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if d.stopping.Load() {
			return
		}
		if rate != nil {
			select {
			case <-ctx.Done():
				return
			case <-rate:
			}
		}
		if d.stopping.Load() {
			return
		}

		if rng.Float64() < d.cfg.GetRatio {
			d.retryOnTransportError(func() bool { return d.doGet(ctx, rng) })
		} else {
			d.retryOnTransportError(func() bool { return d.doPut(ctx, rng, val) })
		}
	}
}

// retryOnTransportError gives a transient connection failure one immediate
// retry before it is counted against the success-rate SLO.
func (d *driver) retryOnTransportError(fn func() bool) {
	for attempt := 0; attempt < 3; attempt++ {
		if fn() {
			return
		}
		d.retries.Add(1)
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}
}

func (d *driver) key(rng *rand.Rand, bound int64) string {
	return fmt.Sprintf("k-%08d", rng.Int64N(bound))
}

func (d *driver) doGet(ctx context.Context, rng *rand.Rand) bool {
	k := d.key(rng, d.keyRange.Load())
	url := d.cfg.BaseURL + "/get?k=" + k
	start := time.Now()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := d.client.Do(req)
	if err != nil {
		d.recordError(err)
		d.recordFailure(start)
		return false
	}
	n, _ := io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// 200 and 404 are valid application responses; only transport/5xx count as failure.
	if resp.StatusCode >= 500 {
		d.recordFailure(start)
		return false
	}
	d.bytesRx.Add(n)
	d.recordSuccess(start)
	return true
}

func (d *driver) doPut(ctx context.Context, rng *rand.Rand, val []byte) bool {
	k := d.key(rng, d.putRange.Load())
	url := d.cfg.BaseURL + "/put?k=" + k
	start := time.Now()

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytesReader(val))
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := d.client.Do(req)
	if err != nil {
		d.recordError(err)
		d.recordFailure(start)
		return false
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 500 {
		d.recordFailure(start)
		return false
	}
	d.recordSuccess(start)
	return true
}

func (d *driver) recordSuccess(start time.Time) {
	d.latency.Observe(time.Since(start))
	d.ok.Add(1)
}

func (d *driver) recordFailure(start time.Time) {
	d.latency.Observe(time.Since(start))
	d.failed.Add(1)
}

func (d *driver) recordError(err error) {
	kind := classifyError(err)
	d.errMu.Lock()
	d.errKinds[kind]++
	d.errMu.Unlock()
}

func (d *driver) errorSummary() map[string]int {
	d.errMu.Lock()
	defer d.errMu.Unlock()
	out := make(map[string]int, len(d.errKinds))
	for k, v := range d.errKinds {
		out[k] = v
	}
	return out
}

func classifyError(err error) string {
	switch {
	case errors.Is(err, syscall.ECONNRESET):
		return "conn_reset"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "conn_refused"
	case errors.Is(err, syscall.EPIPE):
		return "broken_pipe"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case strings.Contains(err.Error(), "EOF"):
		return "eof"
	default:
		return "other:" + err.Error()
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }

// RSSSample is one polled observation of the service's stats endpoint.
type RSSSample struct {
	At        time.Time `json:"at"`
	Phase     string    `json:"phase"`
	RSSBytes  int64     `json:"rss_bytes"`
	Entries   int64     `json:"entries"`
	LiveBytes int64     `json:"live_bytes"`
	Requests  int64     `json:"requests"`
	P99Ms     float64   `json:"p99_ms"`
	Mode      string    `json:"mode"`
}

type statsJSON struct {
	RSSBytes int64 `json:"rss_bytes"`
	Cache    struct {
		Entries   int64 `json:"entries"`
		LiveBytes int64 `json:"live_bytes"`
	} `json:"cache"`
	Requests struct {
		Total int64 `json:"total"`
	} `json:"requests"`
	Latency struct {
		P99Ms float64 `json:"p99_ms"`
	} `json:"latency"`
	Convergence struct {
		Mode string `json:"mode"`
	} `json:"convergence"`
}

type sampler struct {
	client  *http.Client
	baseURL string
	period  time.Duration

	mu     sync.Mutex
	sample []RSSSample
	phase  string
}

func newSampler(client *http.Client, baseURL string) *sampler {
	return &sampler{client: client, baseURL: baseURL, period: 250 * time.Millisecond}
}

func (s *sampler) tagPhase(name string) {
	s.mu.Lock()
	s.phase = name
	s.mu.Unlock()
}

func (s *sampler) start(ctx context.Context) {
	go func() {
		t := time.NewTicker(s.period)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				s.poll(ctx)
			}
		}
	}()
}

func (s *sampler) stop() { /* goroutine exits with context */ }

func (s *sampler) poll(ctx context.Context) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/admin/stats", nil)
	resp, err := s.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	var st statsJSON
	if json.NewDecoder(resp.Body).Decode(&st) != nil {
		return
	}
	s.mu.Lock()
	s.sample = append(s.sample, RSSSample{
		At: time.Now(), Phase: s.phase, RSSBytes: st.RSSBytes,
		Entries: st.Cache.Entries, LiveBytes: st.Cache.LiveBytes,
		Requests: st.Requests.Total, P99Ms: st.Latency.P99Ms,
		Mode: st.Convergence.Mode,
	})
	s.mu.Unlock()
}

func (s *sampler) samples() []RSSSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RSSSample, len(s.sample))
	copy(out, s.sample)
	return out
}

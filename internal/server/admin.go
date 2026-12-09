package server

import (
	"encoding/json"
	"net/http"
	"time"

	"worksetcache/internal/convergence"
	"worksetcache/internal/metrics"
)

type statsResponse struct {
	Timestamp     string          `json:"timestamp"`
	UptimeSeconds float64         `json:"uptime_seconds"`
	RSSBytes      int64           `json:"rss_bytes"`
	Cache         cacheSnapshot   `json:"cache"`
	Requests      requestCounters `json:"requests"`
	Latency       latencyView     `json:"latency"`
	Convergence   convergenceView `json:"convergence"`
	Goroutines    int             `json:"goroutines"`
	Rejections    int64           `json:"rejections"`
}

type cacheSnapshot struct {
	Shards      int   `json:"shards"`
	Entries     int64 `json:"entries"`
	LiveBytes   int64 `json:"live_bytes"`
	PerShardCap int64 `json:"per_shard_cap"`
}

type requestCounters struct {
	Total  int64 `json:"total"`
	Hits   int64 `json:"hits"`
	Misses int64 `json:"misses"`
	Puts   int64 `json:"puts"`
}

type latencyView struct {
	Count  uint64  `json:"count"`
	P50Ms  float64 `json:"p50_ms"`
	P95Ms  float64 `json:"p95_ms"`
	P99Ms  float64 `json:"p99_ms"`
	P999Ms float64 `json:"p999_ms"`
	MeanMs float64 `json:"mean_ms"`
	MaxMs  float64 `json:"max_ms"`
}

type convergenceView struct {
	Mode            string  `json:"mode"`
	RetainForMs     int64   `json:"retain_for_ms"`
	TickIntervalMs  int64   `json:"tick_interval_ms"`
	ShardsPerTick   int     `json:"shards_per_tick"`
	CompactFraction float64 `json:"compact_fraction"`
	Sweeps          int64   `json:"sweeps"`
	Removed         int64   `json:"removed"`
	BytesFreed      int64   `json:"bytes_freed"`
	Compactions     int64   `json:"compactions"`
	OSReleases      int64   `json:"os_releases"`
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	cfg := s.ctl.Config()
	ctr := s.ctl.Counters()
	cs := s.cache.Snapshot()
	lat := s.hist.Snapshot()
	var m runtimeStats
	readRuntimeStats(&m)

	resp := statsResponse{
		Timestamp:     time.Now().Format(time.RFC3339Nano),
		UptimeSeconds: time.Since(s.startedAt).Seconds(),
		RSSBytes:      metrics.RSSBytes(),
		Cache: cacheSnapshot{
			Shards: cs.Shards, Entries: cs.Entries,
			LiveBytes: cs.LiveBytes, PerShardCap: cs.PerShardCap,
		},
		Requests: requestCounters{
			Total: s.requests.Load(), Hits: s.okHits.Load(),
			Misses: s.misses.Load(), Puts: s.puts.Load(),
		},
		Latency: latencyView{
			Count: lat.Count, P50Ms: ms(lat.P50), P95Ms: ms(lat.P95),
			P99Ms: ms(lat.P99), P999Ms: ms(lat.P999),
			MeanMs: ms(lat.Mean), MaxMs: ms(lat.Max),
		},
		Convergence: convergenceView{
			Mode: cfg.Mode, RetainForMs: cfg.RetainFor.Milliseconds(),
			TickIntervalMs:  cfg.TickInterval.Milliseconds(),
			ShardsPerTick:   cfg.ShardsPerTick,
			CompactFraction: cfg.CompactFraction,
			Sweeps:          ctr.Sweeps.Load(), Removed: ctr.Removed.Load(),
			BytesFreed:  ctr.BytesFreed.Load(),
			Compactions: ctr.Compactions.Load(),
			OSReleases:  ctr.OSReleases.Load(),
		},
		Goroutines: m.goroutines,
		Rejections: s.rejected.Load(),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleGetConvergence(w http.ResponseWriter, _ *http.Request) {
	cfg := s.ctl.Config()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(configView(cfg))
}

func (s *Server) handleSetConvergence(w http.ResponseWriter, r *http.Request) {
	var patch map[string]any
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	cfg := s.ctl.Config()
	if v, ok := patch["mode"].(string); ok {
		if v != convergence.ModeOff && v != convergence.ModeOn && v != convergence.ModeAuto {
			http.Error(w, "mode must be off|on|auto", http.StatusBadRequest)
			return
		}
		cfg.Mode = v
	}
	if v, ok := patch["retain_for_ms"].(float64); ok && v > 0 {
		cfg.RetainFor = time.Duration(v) * time.Millisecond
	}
	if v, ok := patch["tick_interval_ms"].(float64); ok && v > 0 {
		cfg.TickInterval = time.Duration(v) * time.Millisecond
	}
	if v, ok := patch["shards_per_tick"].(float64); ok && v > 0 {
		cfg.ShardsPerTick = int(v)
	}
	if v, ok := patch["compact_fraction"].(float64); ok && v > 0 && v <= 1 {
		cfg.CompactFraction = v
	}
	s.ctl.Replace(cfg)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(configView(cfg))
}

func configView(cfg convergence.Config) map[string]any {
	return map[string]any{
		"mode":             cfg.Mode,
		"retain_for_ms":    cfg.RetainFor.Milliseconds(),
		"tick_interval_ms": cfg.TickInterval.Milliseconds(),
		"shards_per_tick":  cfg.ShardsPerTick,
		"compact_fraction": cfg.CompactFraction,
	}
}

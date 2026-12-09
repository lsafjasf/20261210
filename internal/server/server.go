// Package server exposes the cache over HTTP with live convergence controls.
package server

import (
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"worksetcache/internal/cache"
	"worksetcache/internal/convergence"
	"worksetcache/internal/metrics"
)

type Server struct {
	cache *cache.Cache
	ctl   *convergence.Controller
	hist  *metrics.Histogram

	requests  atomic.Int64
	okHits    atomic.Int64
	misses    atomic.Int64
	puts      atomic.Int64
	rejected  atomic.Int64 // must stay zero: convergence never rejects requests
	startedAt time.Time
}

func New(c *cache.Cache, ctl *convergence.Controller) *Server {
	return &Server{
		cache:     c,
		ctl:       ctl,
		hist:      metrics.NewLatencyHistogram(),
		startedAt: time.Now(),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /get", s.handleGet)
	mux.HandleFunc("POST /put", s.handlePut)
	mux.HandleFunc("POST /delete", s.handleDelete)
	mux.HandleFunc("GET /admin/stats", s.handleStats)
	mux.HandleFunc("GET /admin/convergence", s.handleGetConvergence)
	mux.HandleFunc("POST /admin/convergence", s.handleSetConvergence)
	return mux
}

func (s *Server) observe(start time.Time) {
	s.hist.Observe(time.Since(start))
	s.requests.Add(1)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	defer s.observe(time.Now())
	key := r.URL.Query().Get("k")
	if key == "" {
		http.Error(w, "missing k", http.StatusBadRequest)
		return
	}
	v, ok := s.cache.Get(key)
	if !ok {
		s.misses.Add(1)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	s.okHits.Add(1)
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(v)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	defer s.observe(time.Now())
	key := r.URL.Query().Get("k")
	if key == "" {
		http.Error(w, "missing k", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	s.cache.Put(key, body)
	s.puts.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	defer s.observe(time.Now())
	key := r.URL.Query().Get("k")
	if key == "" {
		http.Error(w, "missing k", http.StatusBadRequest)
		return
	}
	if s.cache.Delete(key) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

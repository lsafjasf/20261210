package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"snapstore/store"
)

const maxValueBytes = 8 << 20

type Server struct {
	db      *store.DB
	handler http.Handler
}

type recordResponse struct {
	Key         string `json:"key"`
	ValueBase64 string `json:"value_base64"`
	Sequence    uint64 `json:"sequence"`
	Deleted     bool   `json:"deleted,omitempty"`
}

type scanResponse struct {
	SnapshotID string           `json:"snapshot_id"`
	Sequence   uint64           `json:"sequence"`
	Count      int              `json:"count"`
	Records    []recordResponse `json:"records"`
	Start      string           `json:"start,omitempty"`
	End        string           `json:"end,omitempty"`
	Prefix     string           `json:"prefix,omitempty"`
	Limit      int              `json:"limit"`
	Truncated  bool             `json:"truncated"`
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func New(db *store.DB) *Server {
	server := &Server{db: db}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", server.health)
	mux.HandleFunc("GET /v1/stats", server.stats)
	mux.HandleFunc("POST /v1/compact", server.compact)
	mux.HandleFunc("PUT /v1/key/{key}", server.putKey)
	mux.HandleFunc("GET /v1/key/{key}", server.getKey)
	mux.HandleFunc("DELETE /v1/key/{key}", server.deleteKey)
	mux.HandleFunc("POST /v1/snapshots", server.createSnapshot)
	mux.HandleFunc("GET /v1/snapshots/{id}", server.getSnapshot)
	mux.HandleFunc("POST /v1/snapshots/{id}/close", server.closeSnapshot)
	mux.HandleFunc("POST /v1/snapshots/{id}/expire", server.expireSnapshot)
	mux.HandleFunc("GET /v1/snapshots/{id}/scan", server.scanSnapshot)
	mux.HandleFunc("GET /v1/snapshots/{id}/key/{key}", server.getSnapshotKey)
	server.handler = recoverer(mux)
	return server
}

func (server *Server) Handler() http.Handler { return server.handler }

func recordDTO(record store.Record) recordResponse {
	return recordResponse{
		Key:         record.Key,
		ValueBase64: base64.StdEncoding.EncodeToString(record.Value),
		Sequence:    record.Sequence,
		Deleted:     record.Deleted,
	}
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeError(writer http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "internal_error"
	switch {
	case errors.Is(err, store.ErrKeyNotFound), errors.Is(err, store.ErrSnapshotMissing), errors.Is(err, store.ErrSnapshotExpired):
		status = http.StatusNotFound
		code = "not_found"
	case errors.Is(err, store.ErrInvalidKey), errors.Is(err, store.ErrInvalidRange), errors.Is(err, store.ErrScanLimit):
		status = http.StatusBadRequest
		code = "invalid_request"
	case errors.Is(err, store.ErrMemoryLimit):
		status = http.StatusInsufficientStorage
		code = "memory_limit"
	case errors.Is(err, store.ErrClosed):
		status = http.StatusServiceUnavailable
		code = "closed"
	}
	writeJSON(writer, status, errorResponse{Error: code, Message: err.Error()})
}

func readValue(request *http.Request) ([]byte, error) {
	defer request.Body.Close()
	value, err := io.ReadAll(io.LimitReader(request.Body, maxValueBytes+1))
	if err != nil {
		return nil, err
	}
	if len(value) > maxValueBytes {
		return nil, errors.New("value is too large")
	}
	return value, nil
}

func parseTTL(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	ttl, err := time.ParseDuration(raw)
	if err == nil {
		if ttl < 0 {
			return 0, errors.New("ttl must be non-negative")
		}
		if ttl > store.MaxSnapshotTTL {
			ttl = store.MaxSnapshotTTL
		}
		return ttl, nil
	}
	if seconds, parseErr := strconv.ParseFloat(raw, 64); parseErr == nil {
		ttl = time.Duration(seconds * float64(time.Second))
		if ttl > store.MaxSnapshotTTL {
			ttl = store.MaxSnapshotTTL
		}
		return ttl, nil
	}
	return 0, err
}

func recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.Printf("snapstore: recovered panic: %v\n%s", recovered, debug.Stack())
				writeJSON(writer, http.StatusInternalServerError, errorResponse{
					Error:   "internal_error",
					Message: "internal server error",
				})
			}
		}()
		next.ServeHTTP(writer, request)
	})
}

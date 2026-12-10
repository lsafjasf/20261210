package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"snapstore/api"
	"snapstore/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	memoryLimit := flag.Int64("memory", int64(store.DefaultMemoryLimit), "maximum tracked version memory in bytes")
	shards := flag.Int("shards", store.DefaultShards, "number of key-index shards")
	snapshotTTL := flag.Duration("snapshot-ttl", store.MaxSnapshotTTL, "default snapshot lifetime; values above 30s are capped")
	flag.Parse()

	db := store.Open(store.Config{
		Shards:      *shards,
		MemoryLimit: uint64(*memoryLimit),
		SnapshotTTL: *snapshotTTL,
	})
	defer db.Close()

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("snapstore: listen %s: %v", *addr, err)
	}

	httpServer := &http.Server{
		Handler:           api.New(db).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		log.Printf("snapstore listening on %s", listener.Addr())
		serverErrors <- httpServer.Serve(listener)
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErrors:
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("snapstore: HTTP server: %v", err)
		}
	case <-signals:
		log.Printf("shutdown signal received")
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownContext); err != nil {
			log.Printf("snapstore: graceful shutdown: %v", err)
		}
	}
}

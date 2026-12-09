// Command wsserver runs the working-set convergent in-memory KV service.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"worksetcache/internal/cache"
	"worksetcache/internal/convergence"
	"worksetcache/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	shards := flag.Int("shards", 64, "number of cache shards (pow2)")
	perShardCap := flag.Int("per-shard-cap", 200000, "hard entry cap per shard")
	memLimit := flag.Int64("memlimit-bytes", 2<<30, "GOMEMLIMIT soft cap in bytes")
	mode := flag.String("mode", "on", "convergence mode: off|on|auto")
	retain := flag.Duration("retain", 30*time.Second, "working-set retention window")
	tick := flag.Duration("tick", 25*time.Millisecond, "background tick interval")
	perTick := flag.Int("shards-per-tick", 4, "shards swept per tick")
	flag.Parse()

	debug.SetMemoryLimit(*memLimit)

	c := cache.New(*shards, *perShardCap)
	cfg := convergence.DefaultConfig()
	cfg.Mode = *mode
	cfg.RetainFor = *retain
	cfg.TickInterval = *tick
	cfg.ShardsPerTick = *perTick
	ctl := convergence.New(c, cfg)
	ctl.Start()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           server.New(c, ctl).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("wsserver listening on %s (shards=%d, mode=%s, retain=%s)",
			*addr, c.ShardCount(), cfg.Mode, cfg.RetainFor)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Printf("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	ctl.Stop()
	log.Printf("stopped")
}

// Command gateway-sim runs the 100k-concurrency lease reclamation
// verification workload and prints the SLO report.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lsafjasf/20261210/internal/sim"
)

func main() {
	scale := flag.String("scale", "full", "workload scale: full (100k) or small (2k)")
	timeout := flag.Duration("timeout", 60*time.Second, "overall run timeout")
	flag.Parse()

	opt := sim.DefaultOptions()
	if *scale == "small" {
		opt = sim.SmallOptions()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	report, err := sim.Run(ctx, opt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "simulation failed: %v\n", err)
		os.Exit(2)
	}
	fmt.Print(report.String())
	if !report.Pass {
		os.Exit(1)
	}
}

// Command rpath samples marker-free runtime call paths from a binary process.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"rpath/internal/rpath/metric"
	"rpath/internal/rpath/profile"
	"rpath/internal/rpath/tracer"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "rpath: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("rpath", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	exe := fs.String("exe", "", "target binary path (required unless --pid is set)")
	pid := fs.Int("pid", 0, "attach to an existing process ID instead of launching --exe")
	argsText := fs.String("args", "", "space-separated target arguments; use -- to pass raw args instead")
	duration := fs.Duration("duration", 10*time.Second, "sampling duration; 0 means until target exits")
	outDir := fs.String("out", "artifacts/rpath", "output directory")
	jsonOut := fs.String("json", "", "optional profile.json path override")
	foldedOut := fs.String("folded", "", "optional profile.folded path override")
	summaryOut := fs.String("summary", "", "optional summary.txt path override")
	metricsOut := fs.String("metrics", "", "optional run-metrics.json path override")
	maxFrames := fs.Int("max-frames", 32, "maximum frames per path")
	reportInterval := fs.Duration("report-interval", time.Second, "incremental readable path interval")
	allSyscalls := fs.Bool("all-syscalls", false, "record every syscall instead of external-call set")
	scanStack := fs.Bool("scan-stack", false, "enable bounded stack scan when frame pointers break")
	verbose := fs.Bool("verbose", false, "write tracer diagnostics to stderr")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *exe == "" && *pid == 0 {
		return errors.New("one of -exe or -pid is required")
	}
	if *reportInterval <= 0 {
		*reportInterval = time.Second
	}

	jsonPath := valueOr(*jsonOut, filepath.Join(*outDir, "profile.json"))
	foldedPath := valueOr(*foldedOut, filepath.Join(*outDir, "profile.folded"))
	summaryPath := valueOr(*summaryOut, filepath.Join(*outDir, "summary.txt"))
	metricsPath := valueOr(*metricsOut, filepath.Join(*outDir, "run-metrics.json"))

	targetArgs := strings.Fields(*argsText)
	targetArgs = append(targetArgs, fs.Args()...)
	cfg := tracer.Config{
		PID:         *pid,
		Exe:         *exe,
		Args:        targetArgs,
		AllSyscalls: *allSyscalls,
		MaxFrames:   *maxFrames,
		ScanStack:   *scanStack,
		Verbose:     *verbose,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	var stopReason atomic.Value
	stopReason.Store("final")
	go func() {
		select {
		case <-sigCh:
			stopReason.Store("signal")
			cancel()
		case <-ctx.Done():
		}
	}()
	if *duration > 0 {
		go func() {
			timer := time.NewTimer(*duration)
			defer timer.Stop()
			select {
			case <-timer.C:
				stopReason.Store("timeout")
				cancel()
			case <-ctx.Done():
			}
		}()
	}

	var tr *tracer.Tracer
	var err error
	if *pid > 0 {
		tr, err = tracer.Attach(cfg, *pid)
	} else {
		tr, err = tracer.Launch(cfg)
	}
	if err != nil {
		cancel()
		return err
	}
	defer func() { _ = tr.Close() }()

	store := profile.NewStore()
	sampler := metric.NewSampler()
	startRSS := metric.RSSMB(tr.TargetPID())

	var reportMu sync.Mutex
	writeReport := func(reason string) {
		reportMu.Lock()
		defer reportMu.Unlock()
		if err := store.WriteReports(jsonPath, foldedPath, summaryPath); err != nil {
			fmt.Fprintf(os.Stderr, "rpath: write reports: %v\n", err)
		}
		targetRSS := metric.RSSMB(tr.TargetPID())
		report := metric.Report{
			Reason:            reason,
			At:                time.Now(),
			ElapsedMS:         sampler.ElapsedMS(),
			Events:            store.Events(),
			TargetPID:         tr.TargetPID(),
			TargetThreads:     tr.ThreadCount(),
			TargetRSSMB:       targetRSS,
			TargetRSSDeltaMB:  targetRSS - startRSS,
			SamplerCPUPercent: sampler.CPUPercent(),
			SamplerRSSMB:      metric.SelfRSSMB(),
			TracedThreads:     tr.ThreadCount(),
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			data = append(data, '\n')
			if err := profile.WriteAtomic(metricsPath, data, 0o644); err != nil {
				fmt.Fprintf(os.Stderr, "rpath: write metrics: %v\n", err)
			}
		}
	}

	var reportWG sync.WaitGroup
	reportWG.Add(1)
	go func() {
		defer reportWG.Done()
		ticker := time.NewTicker(*reportInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				writeReport("running")
			case <-ctx.Done():
				return
			}
		}
	}()

	result := tr.Run(ctx, store)
	cancel()
	reportWG.Wait()

	reason := stopReason.Load().(string)
	if reason == "final" {
		reason = result.Reason
	}
	writeReport(reason)
	if err := tr.Close(); err != nil && *verbose {
		fmt.Fprintf(os.Stderr, "rpath: detach: %v\n", err)
	}
	return nil
}

func valueOr(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// Command loadtest drives the KV service through traffic shifts and verifies
// the working-set convergence SLOs without any request being rejected.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
)

type Config struct {
	BaseURL       string
	Workers       int
	RPS           int // 0 = unbounded
	WarmKeys      int
	ActiveKeys    int
	ValueBytes    int
	GetRatio      float64
	PhaseFill     time.Duration
	PhaseBaseline time.Duration
	PhaseShrink   time.Duration
	PhaseStable   time.Duration
	RetainFor     time.Duration
	RSSGrowthPct  float64
	MinP99Ms      float64
	MinSuccess    float64
	MinTputRatio  float64
	ReportPath    string
	NoToggle      bool
}

func parseFlags() Config {
	var c Config
	flag.StringVar(&c.BaseURL, "url", "http://127.0.0.1:8080", "service base URL")
	flag.IntVar(&c.Workers, "workers", 16, "concurrent workers")
	flag.IntVar(&c.RPS, "rps", 0, "cap total requests/sec (0 = max)")
	flag.IntVar(&c.WarmKeys, "warm-keys", 200000, "large working set size")
	flag.IntVar(&c.ActiveKeys, "active-keys", 20000, "small active set after shift")
	flag.IntVar(&c.ValueBytes, "value-bytes", 256, "value size")
	flag.Float64Var(&c.GetRatio, "get-ratio", 0.9, "fraction of GETs vs PUTs")
	flag.DurationVar(&c.PhaseFill, "fill", 20*time.Second, "fill phase duration")
	flag.DurationVar(&c.PhaseBaseline, "baseline", 15*time.Second, "baseline throughput window")
	flag.DurationVar(&c.PhaseShrink, "shrink", 20*time.Second, "traffic shift + convergence window")
	flag.DurationVar(&c.PhaseStable, "stable", 30*time.Second, "post-convergence steady window")
	flag.DurationVar(&c.RetainFor, "retain", 3*time.Second, "retention window pushed to server")
	flag.Float64Var(&c.RSSGrowthPct, "max-rss-growth", 10.0, "max RSS growth %% in stable window")
	flag.Float64Var(&c.MinP99Ms, "max-p99-ms", 150.0, "p99 ceiling (ms)")
	flag.Float64Var(&c.MinSuccess, "min-success", 99.99, "minimum success rate %%")
	flag.Float64Var(&c.MinTputRatio, "min-tput-ratio", 0.70, "min compaction/baseline throughput ratio")
	flag.StringVar(&c.ReportPath, "report", "artifacts/loadtest-report.json", "report output path")
	flag.BoolVar(&c.NoToggle, "no-toggle", false, "skip live convergence off->on toggle test")
	flag.Parse()
	return c
}

func main() {
	cfg := parseFlags()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		MaxIdleConns:        cfg.Workers * 4,
		MaxIdleConnsPerHost: cfg.Workers * 4,
		MaxConnsPerHost:     cfg.Workers * 4,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   false,
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d := newDriver(cfg, client)
	if err := d.waitHealthy(ctx); err != nil {
		log.Fatalf("service unreachable: %v", err)
	}
	report, err := d.run(ctx)
	if err != nil {
		log.Fatalf("loadtest: %v", err)
	}

	if err := writeReport(cfg.ReportPath, report); err != nil {
		log.Printf("write report: %v", err)
	}
	fmt.Println(verdictText(report))
	if !report.Pass {
		os.Exit(1)
	}
}

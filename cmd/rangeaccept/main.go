package main

import (
	"flag"
	"fmt"
	"os"

	"rangeconverge/internal/acceptance"
)

func main() {
	quick := flag.Bool("quick", false, "run the reduced smoke acceptance")
	dataDir := flag.String("data-dir", ".acceptance-run", "directory for acceptance data")
	output := flag.String(
		"output",
		"artifacts/range-delete-acceptance.json",
		"JSON report output path",
	)
	flag.Parse()

	cfg := acceptance.ParametersForMode(*quick, *dataDir)
	report, err := acceptance.Run(cfg, *output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "acceptance error: %v\n", err)
		os.Exit(1)
	}
	if !report.Passed {
		os.Exit(1)
	}
}

// validate-baseline checks a simulated daily baseline against independent expected values.
//
//	validate-baseline --allocation allocation.json --assets assets.json --summary summary.json \
//	    --metrics metrics.txt --csv export.csv --anchor 2026-12-16T00:00:00Z \
//	    --pod-uid U --node-uid U --container NAME [--fixture baseline.json] [--source prometheus|collector]
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/opencost/opencost/tools/regression/internal/replay"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

const defaultFixture = "tools/regression/baseline.json"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("validate-baseline", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var req validate.BaselineRequest
	flags.StringVar(&req.Allocation, "allocation", "", "allocation response")
	flags.StringVar(&req.Assets, "assets", "", "assets response")
	flags.StringVar(&req.Summary, "summary", "", "summary response")
	flags.StringVar(&req.Metrics, "metrics", "", "emitted metrics")
	flags.StringVar(&req.CSV, "csv", "", "native CSV")
	anchor := flags.String("anchor", "", "captured UTC midnight")
	flags.StringVar(&req.PodUID, "pod-uid", "", "pod UID")
	flags.StringVar(&req.NodeUID, "node-uid", "", "node UID")
	flags.StringVar(&req.Container, "container", "", "container name")
	flags.StringVar(&req.Fixture, "fixture", defaultFixture, "baseline fixture")
	flags.StringVar(&req.Source, "source", "prometheus", "prometheus or collector")
	labels := flags.Bool("csv-labels", false, "check both label modes")
	csvMode := flags.String("csv-mode", "", "none, all, list, or both")
	flags.BoolVar(&req.CSVDisabled, "csv-disabled", false, "export is disabled")
	flags.StringVar(&req.QueryDir, "query-dir", "", "namespace and filter query artifacts")
	defects := flags.String("known-defects", "", "append narrowly matched expected failures")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	modeSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "csv-mode" {
			modeSet = true
		}
	})
	for _, required := range []struct{ name, value string }{
		{"allocation", req.Allocation}, {"assets", req.Assets}, {"summary", req.Summary},
		{"metrics", req.Metrics}, {"csv", req.CSV}, {"anchor", *anchor},
		{"pod-uid", req.PodUID}, {"node-uid", req.NodeUID}, {"container", req.Container},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "validate-baseline: --%s is required\n", required.name)
			return 2
		}
	}
	var err error
	if req.CSVMode, err = validate.ResolveCSVMode(*labels, *csvMode, modeSet); err != nil {
		fmt.Fprintf(stderr, "validate-baseline: %v\n", err)
		return 2
	}
	req.CSVLabels = *labels
	if req.Source != "prometheus" && req.Source != "collector" {
		fmt.Fprintf(stderr, "validate-baseline: invalid --source %q\n", req.Source)
		return 2
	}
	if req.Anchor, err = replay.ParseAnchor(*anchor); err != nil {
		fmt.Fprintf(stderr, "validate-baseline: %v\n", err)
		return 2
	}
	message, err := validate.ValidateBaseline(req, validate.RecordDefect(*defects))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, message)
	return 0
}

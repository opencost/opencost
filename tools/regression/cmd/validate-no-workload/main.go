// validate-no-workload checks that a day with a node and no running workload reports no allocation.
//
//	validate-no-workload --query-dir DIR --assets assets.json --metrics metrics.txt \
//	    --fixture pending-pod.json --node-uid U --anchor 2026-12-16T00:00:00Z [--csv export.csv]
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/opencost/opencost/tools/regression/internal/replay"
	"github.com/opencost/opencost/tools/regression/internal/validate"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("validate-no-workload", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var req validate.NoWorkloadRequest
	flags.StringVar(&req.QueryDir, "query-dir", "", "query artifacts")
	flags.StringVar(&req.Assets, "assets", "", "assets response")
	flags.StringVar(&req.Metrics, "metrics", "", "emitted metrics")
	flags.StringVar(&req.Fixture, "fixture", "", "scenario fixture")
	flags.StringVar(&req.NodeUID, "node-uid", "", "node UID")
	anchor := flags.String("anchor", "", "captured UTC midnight")
	flags.StringVar(&req.CSV, "csv", "", "native CSV, when the agent wrote one")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	csvSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "csv" {
			csvSet = true
		}
	})
	req.HasCSV = csvSet
	for _, required := range []struct{ name, value string }{
		{"query-dir", req.QueryDir}, {"assets", req.Assets}, {"metrics", req.Metrics},
		{"fixture", req.Fixture}, {"node-uid", req.NodeUID}, {"anchor", *anchor},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "validate-no-workload: --%s is required\n", required.name)
			return 2
		}
	}
	var err error
	if req.Anchor, err = replay.ParseAnchor(*anchor); err != nil {
		fmt.Fprintf(stderr, "validate-no-workload: %v\n", err)
		return 2
	}
	message, err := validate.ValidateNoWorkload(req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, message)
	return 0
}

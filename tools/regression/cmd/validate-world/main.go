// validate-world checks a multi-object world's allocation results against costs worked out from its inputs.
//
//	validate-world --world world.json --fixture world-lifecycle.json --result-dir DIR \
//	    --anchor 2026-12-17T00:00:00Z --source prometheus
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
	flags := flag.NewFlagSet("validate-world", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var req validate.WorldRequest
	flags.StringVar(&req.World, "world", "", "resolved world")
	flags.StringVar(&req.Fixture, "fixture", "", "world fixture")
	flags.StringVar(&req.ResultDir, "result-dir", "", "scenario result directory")
	anchorText := flags.String("anchor", "", "captured UTC midnight")
	flags.StringVar(&req.Source, "source", "", "prometheus or collector")
	flags.StringVar(&req.KnownDefects, "known-defects", "", "append narrowly matched expected failures")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{
		{"world", req.World}, {"fixture", req.Fixture}, {"result-dir", req.ResultDir},
		{"anchor", *anchorText}, {"source", req.Source},
	} {
		if required.value == "" {
			fmt.Fprintf(stderr, "validate-world: --%s is required\n", required.name)
			return 2
		}
	}
	if req.Source != "prometheus" && req.Source != "collector" {
		fmt.Fprintf(stderr, "validate-world: invalid --source %q\n", req.Source)
		return 2
	}
	var err error
	if req.Anchor, err = replay.ParseAnchor(*anchorText); err != nil {
		fmt.Fprintf(stderr, "validate-world: %v\n", err)
		return 2
	}
	message, err := validate.ValidateWorld(req, validate.RecordDefect(req.KnownDefects))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, message)
	return 0
}

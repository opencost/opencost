// validate-time-windows checks hour-sized and day-sized allocation windows against the daily baseline.
//
//	validate-time-windows --query-dir DIR --anchor 2026-12-16T00:00:00Z --fixture baseline.json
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
	flags := flag.NewFlagSet("validate-time-windows", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dir := flags.String("query-dir", "", "query artifacts")
	anchorText := flags.String("anchor", "", "captured UTC midnight")
	fixture := flags.String("fixture", "", "scenario fixture")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{{"query-dir", *dir}, {"anchor", *anchorText}, {"fixture", *fixture}} {
		if required.value == "" {
			fmt.Fprintf(stderr, "validate-time-windows: --%s is required\n", required.name)
			return 2
		}
	}
	anchor, err := replay.ParseAnchor(*anchorText)
	if err != nil {
		fmt.Fprintf(stderr, "validate-time-windows: %v\n", err)
		return 2
	}
	expected, err := validate.FixtureExpected(*fixture)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if err := validate.CheckTimeWindows(*dir, anchor, expected); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintln(stdout, "Hourly steps, a one-hour window and a day step match independent expectations")
	return 0
}

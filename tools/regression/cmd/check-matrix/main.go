// check-matrix derives scenario results from cluster check outcomes, gates a run on them
// and writes the JUnit report.
//
//	check-matrix gate   --results matrix-results.json [--matrix matrix.json] [--implemented-only]
//	check-matrix derive --checks checks.json --output matrix-results.json [--matrix matrix.json]
//	check-matrix junit  --checks checks.json --output junit.xml [--matrix matrix.json]
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
)

const defaultMatrix = "tools/regression/matrix.json"

type usageError struct{ error }

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	err := dispatch(args, stdout)
	if err == nil {
		return 0
	}
	fmt.Fprintln(stderr, err)
	var usage usageError
	if errors.As(err, &usage) {
		return 2
	}
	return 1
}

func dispatch(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return usageError{errors.New("usage: check-matrix gate|derive|junit [flags]")}
	}
	if !slices.Contains([]string{"gate", "derive", "junit"}, args[0]) {
		return usageError{fmt.Errorf("unknown command %q", args[0])}
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	matrixPath := fs.String("matrix", defaultMatrix, "required scenario matrix")
	results := fs.String("results", "", "matrix results file (gate)")
	checks := fs.String("checks", "", "checks file (derive, junit)")
	output := fs.String("output", "", "file to write (derive, junit)")
	implementedOnly := fs.Bool("implemented-only", false, "report uncovered cases without treating them as passed")
	if err := fs.Parse(args[1:]); err != nil {
		return usageError{err}
	}
	m, err := matrix.Load(*matrixPath)
	if err != nil {
		return err
	}
	switch args[0] {
	case "gate":
		if *results == "" {
			return usageError{errors.New("gate requires --results")}
		}
		report, err := matrix.ReadReport(*results)
		if err != nil {
			return err
		}
		return matrix.Gate(stdout, m, report, *implementedOnly)
	case "derive":
		list, err := readChecks(*checks, *output)
		if err != nil {
			return err
		}
		report, err := matrix.Derive(m, list)
		if err != nil {
			return err
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(*output, append(data, '\n'), 0o644)
	case "junit":
		list, err := readChecks(*checks, *output)
		if err != nil {
			return err
		}
		uncovered, mandatory, unsupported := m.Gaps()
		var buf bytes.Buffer
		if err := matrix.WriteJUnit(&buf, list, uncovered, mandatory, unsupported); err != nil {
			return err
		}
		return os.WriteFile(*output, buf.Bytes(), 0o644)
	}
	panic("unreachable")
}

func readChecks(checks, output string) ([]matrix.Check, error) {
	if checks == "" || output == "" {
		return nil, usageError{errors.New("--checks and --output are required")}
	}
	return matrix.ReadChecks(checks)
}

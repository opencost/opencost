// prometheus-baseline writes simulated baseline telemetry as an OpenMetrics file for
// historical Prometheus replay.
//
//	prometheus-baseline --anchor 2026-12-13T00:00:00Z --node-uid U --pod-uid U --namespace-uid U \
//	    --container NAME --fixture baseline.json --output replay.om [--cluster-uid U] [--pv-uid U --pvc-uid U]
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/opencost/opencost/tools/regression/internal/replay"
)

const defaultFixture = "tools/regression/baseline.json"

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("prometheus-baseline", flag.ContinueOnError)
	flags.SetOutput(stderr)
	anchor := flags.String("anchor", "", "captured UTC midnight in RFC3339 (required)")
	fixturePath := flags.String("fixture", defaultFixture, "baseline fixture")
	output := flags.String("output", "", "OpenMetrics file to write (required)")
	var params replay.BaselineParams
	flags.StringVar(&params.NodeUID, "node-uid", "", "node UID (required)")
	flags.StringVar(&params.PodUID, "pod-uid", "", "pod UID (required)")
	flags.StringVar(&params.NamespaceUID, "namespace-uid", "", "namespace UID (required)")
	flags.StringVar(&params.ClusterUID, "cluster-uid", "", "cluster UID; adds the full-model identity series")
	flags.StringVar(&params.PVUID, "pv-uid", "", "PersistentVolume UID, required by a volume fixture")
	flags.StringVar(&params.PVCUID, "pvc-uid", "", "PersistentVolumeClaim UID, required by a volume fixture")
	flags.StringVar(&params.Container, "container", "", "container name (required)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	for _, required := range []struct{ name, value string }{{"anchor", *anchor}, {"node-uid", params.NodeUID}, {"pod-uid", params.PodUID}, {"namespace-uid", params.NamespaceUID}, {"container", params.Container}, {"output", *output}} {
		if required.value == "" {
			fmt.Fprintf(stderr, "prometheus-baseline: --%s is required\n", required.name)
			return 2
		}
	}
	var err error
	if params.Anchor, err = replay.ParseAnchor(*anchor); err != nil {
		fmt.Fprintf(stderr, "prometheus-baseline: %v\n", err)
		return 2
	}
	fixture, err := replay.LoadFixture(*fixturePath)
	if err != nil {
		fmt.Fprintf(stderr, "prometheus-baseline: %v\n", err)
		return 1
	}
	var replayed bytes.Buffer
	if err := replay.GenerateBaseline(&replayed, fixture, params); err != nil {
		fmt.Fprintf(stderr, "prometheus-baseline: %v\n", err)
		if errors.Is(err, replay.ErrAnchor) {
			return 2
		}
		return 1
	}
	if err := os.WriteFile(*output, replayed.Bytes(), 0o644); err != nil {
		fmt.Fprintf(stderr, "prometheus-baseline: %v\n", err)
		return 1
	}
	return 0
}

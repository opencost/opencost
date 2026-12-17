package runner

import (
	"slices"

	"github.com/opencost/opencost/tools/regression/internal/matrix"
)

// NegativeCPUError is what a validator prints when the CPU usage the negative controls
// remove is missing; a control passes only when its run fails with this text.
const NegativeCPUError = "expected 0.25000 within 1e-06, got 0.0"

// clusterCheck is one offline cluster probe run. Workspace, anchor and the binaries every run
// needs are filled in when it starts.
type clusterCheck struct {
	name, source, scenario string
	bingenExport           bool
	bingenInspect          bool
	nativeReplay           bool
	omitCPUUsage           bool
	zeroCollectorCPU       bool
	expectedError          string
	// concurrent checks start in the background and overlap the rest of the plan; only the
	// two baselines do, so their native completed-hour waits do not hold up the others.
	concurrent bool
}

// clusterPlan lists the cluster checks in the order they start. The checks of one inner
// slice share one replay anchor: a negative control and its restored run must see the same
// day.
func clusterPlan() [][]clusterCheck {
	var plan [][]clusterCheck
	for _, scenario := range matrix.LoopedScenarios() {
		for _, source := range []string{matrix.SourcePrometheus, matrix.SourceCollector} {
			if source != matrix.SourcePrometheus && slices.Contains(matrix.PrometheusOnlyWorldScenarios, scenario) {
				continue
			}
			c := clusterCheck{name: matrix.ScenarioCheckName(source, scenario), source: source, scenario: scenario}
			if scenario == "baseline" || scenario == "network-cost" {
				c.bingenExport, c.bingenInspect = true, true
			}
			if scenario == "baseline" {
				c.nativeReplay, c.concurrent = true, true
			}
			plan = append(plan, []clusterCheck{c})
		}
	}
	plan = append(plan,
		[]clusterCheck{{name: "cluster-prometheus-backend-error", source: matrix.SourcePrometheus, scenario: "prometheus-backend-error"}},
		[]clusterCheck{{name: "cluster-collector-collector-acquisition", source: matrix.SourceCollector, scenario: "collector-acquisition", bingenInspect: true}},
	)
	for _, source := range []string{matrix.SourcePrometheus, matrix.SourceCollector} {
		negative := clusterCheck{name: "cluster-" + source + "-negative-cpu", source: source, scenario: "baseline", expectedError: NegativeCPUError}
		if source == matrix.SourcePrometheus {
			negative.omitCPUUsage = true
		} else {
			negative.zeroCollectorCPU = true
		}
		plan = append(plan, []clusterCheck{negative, {name: "cluster-" + source + "-restored-cpu", source: source, scenario: "baseline"}})
	}
	return plan
}

// unitBinaries are the Linux builds of the offline unit probe that the cluster checks use.
var unitBinaries = []string{"opencost", "opencost-native-replay", "collector-fixture", "bingen-export", "bingen-inspect", "probe-cluster"}

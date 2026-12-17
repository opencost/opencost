package matrix

// BaselineFixtureScenarios run the baseline fixture and add their own extra checks.
var BaselineFixtureScenarios = []string{
	"csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price",
	"csv-provider", "csv-gpu", "pricing-fallback", "pricing-reload", "time-windows",
}

// OwnFixtureScenarios have their own fixture file, named <scenario>.json.
var OwnFixtureScenarios = []string{
	"usage-equal", "usage-above", "zero-request", "partial-lifetime", "namespace-labels", "node-labels",
	"missing-labels", "network-traffic", "network-reset", "network-interfaces", "network-cost", "pv-bound",
	"gpu-dedicated", "gpu-shared", "resolution-1m", "empty-input", "pending-pod", "missing-request",
}

// WorldScenarios are multi-object scenarios (several pods, workloads, volumes or clusters)
// described in world-<name>.json.
var WorldScenarios = []string{
	"world-lifecycle", "world-metadata", "world-storage", "world-gpu-labels",
	"world-tenancy-colliding", "world-tenancy-custom-label", "world-csv-new-day",
}

// PrometheusOnlyWorldScenarios need a Prometheus-only feature and so run for that source alone.
var PrometheusOnlyWorldScenarios = []string{"world-tenancy-colliding", "world-tenancy-custom-label"}

// SingleSourceScenarios are started outside the per-source loop.
var SingleSourceScenarios = []string{"collector-acquisition", "prometheus-backend-error"}

// LoopedScenarios run once per source.
func LoopedScenarios() []string {
	return concat([]string{"baseline"}, OwnFixtureScenarios, BaselineFixtureScenarios, WorldScenarios)
}

// AllScenarios is every scenario name the runner and probes accept.
func AllScenarios() []string {
	return concat(LoopedScenarios(), SingleSourceScenarios)
}

func concat(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

"""Cluster scenario names shared by the runner and the probes."""

# Scenarios that run the baseline fixture and add their own extra checks.
BASELINE_FIXTURE_SCENARIOS = (
    "csv-disabled", "csv-none", "csv-all", "csv-list", "csv-label-negative", "price-double", "spot-price",
    "csv-provider", "csv-gpu", "pricing-fallback", "pricing-reload", "time-windows",
)
# Scenarios with their own fixture file, named <scenario>.json.
OWN_FIXTURE_SCENARIOS = (
    "usage-equal", "usage-above", "zero-request", "partial-lifetime", "namespace-labels", "node-labels",
    "missing-labels", "network-traffic", "network-reset", "network-interfaces", "network-cost", "pv-bound",
    "gpu-dedicated", "gpu-shared", "resolution-1m", "empty-input", "pending-pod", "missing-request",
)
# Multi-object scenarios: several pods, workloads, volumes or clusters described in world-<name>.json.
WORLD_SCENARIOS = (
    "world-lifecycle", "world-metadata", "world-storage", "world-gpu-labels",
    "world-tenancy-colliding", "world-tenancy-custom-label", "world-csv-new-day",
)
# World scenarios that need a Prometheus-only feature and so run for that source alone.
PROMETHEUS_ONLY_WORLD_SCENARIOS = ("world-tenancy-colliding", "world-tenancy-custom-label")
# Scenarios the runner starts outside the per-source loop.
SINGLE_SOURCE_SCENARIOS = ("collector-acquisition", "prometheus-backend-error")
LOOPED_SCENARIOS = ("baseline",) + OWN_FIXTURE_SCENARIOS + BASELINE_FIXTURE_SCENARIOS + WORLD_SCENARIOS
ALL_SCENARIOS = LOOPED_SCENARIOS + SINGLE_SOURCE_SCENARIOS

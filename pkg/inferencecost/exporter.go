package inferencecost

import (
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/prometheus/client_golang/prometheus"
)

const costStatusJoinFailed = "join_failed"

// Exporter registers and emits the llm_* Prometheus metrics.
type Exporter struct {
	totalCost            *prometheus.GaugeVec
	costPerMillionTokens *prometheus.GaugeVec
	cacheSavingsFraction *prometheus.GaugeVec
	costStatus           *prometheus.GaugeVec
}

// NewExporter creates an Exporter with all gauge vectors initialised.
func NewExporter() *Exporter {
	return &Exporter{
		totalCost: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_total_hourly_cost",
				Help: "Hourly infrastructure cost attributed to an LLM model. " +
					"cost_basis=allocation reconciles to the infrastructure bill (includes idle and shared infra costs). " +
					"cost_basis=usage reflects active compute only; idle and shared infra costs are excluded and it does NOT reconcile to the bill.",
			},
			[]string{"model_name", "model_version", "namespace", "cost_basis", "workload_type"},
		),
		costPerMillionTokens: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_cost_per_million_tokens",
				Help: "Infrastructure cost per 1M tokens. " +
					"Without phase label: blended cost (input + output combined). " +
					"phase=prompt: cost per 1M delivered input tokens (promptTokens denominator; see llm_cache_savings_fraction for KV cache utilization). " +
					"phase=generation: cost per 1M output tokens. " +
					"cost_basis=allocation includes idle and shared infra; reconciles to bill. " +
					"cost_basis=usage reflects active compute only; idle and shared infra costs excluded; does NOT reconcile to bill. " +
					"allocation_method=compute_time: split proportionally by vLLM prefill/decode time; KV cache savings in llm_cache_savings_fraction. " +
					"allocation_method=prefix_caching_off: same time-based split; prefix caching explicitly disabled on vLLM instance. " +
					"allocation_method=multiplier: fixed output/input ratio used (timing metrics unavailable).",
			},
			[]string{"model_name", "model_version", "namespace", "cost_basis", "phase", "allocation_method", "workload_type"},
		),
		cacheSavingsFraction: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_cache_savings_fraction",
				Help: "Fraction of prompt tokens served from the KV cache (range 0–1). " +
					"A value of 0.9 means 90% of prompt tokens were cache hits. " +
					"Zero when prefix caching is disabled (allocation_method=prefix_caching_off) or when no cache hits occurred in the window.",
			},
			[]string{"model_name", "model_version", "namespace", "workload_type"},
		),
		costStatus: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_inference_cost_status",
				Help: "Set to 1 when inference cost could not be resolved for the given reason. " +
					"reason=join_failed means the allocation join failed (model label missing or different from vLLM model_name), so cost is unknown rather than $0.",
			},
			[]string{"model_name", "model_version", "namespace", "workload_type", "reason"},
		),
	}
}

// Register registers all gauge vectors with the default Prometheus registry.
// Returns an error if any registration fails (e.g. called twice).
func (e *Exporter) Register() error {
	for _, c := range []prometheus.Collector{
		e.totalCost,
		e.costPerMillionTokens,
		e.cacheSavingsFraction,
		e.costStatus,
	} {
		if err := prometheus.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// Export sets gauge values for all metrics derived from the given InferenceCost slice.
// Gauges are reset before each export so decommissioned models do not persist.
func (e *Exporter) Export(metrics []*InferenceCost) {
	e.totalCost.Reset()
	e.costPerMillionTokens.Reset()
	e.cacheSavingsFraction.Reset()
	e.costStatus.Reset()

	for _, m := range metrics {
		version := m.Properties.ModelVersion
		if version == "" {
			version = "unknown"
		}
		method := string(m.AllocationMethod)
		workloadType := m.Properties.WorkloadType
		if workloadType == "" {
			workloadType = "unknown"
		}

		// Calculate window duration in hours for normalization to hourly rate
		windowDuration := m.Window.End.Sub(m.Window.Start)
		windowHours := windowDuration.Hours()
		if windowHours <= 0 {
			// Avoid division by zero; skip this metric if window is invalid
			log.Warnf("InferenceCost: skipping export for model=%s ns=%s (invalid window duration: %v)",
				m.Properties.ModelName, m.Properties.Namespace, windowDuration)
			continue
		}

		if !m.AllocationJoined {
			// Cost is unknown when the allocation join failed. Exporting $0 would
			// make the model look free and prevent cost alerts from firing.
			log.Warnf("InferenceCost: allocation join failed for model=%s ns=%s; omitting cost metrics (cost is unknown, not $0)",
				m.Properties.ModelName, m.Properties.Namespace)
			e.costStatus.WithLabelValues(
				m.Properties.ModelName, version, m.Properties.Namespace, workloadType, costStatusJoinFailed,
			).Set(1)
		} else {
			for _, basis := range []CostBasis{CostBasisUsage, CostBasisAllocation} {
				basisStr := string(basis)

				// Normalize total cost to hourly rate: totalCost / windowHours
				hourlyCost := totalCostForBasis(m, basis) / windowHours
				e.totalCost.WithLabelValues(
					m.Properties.ModelName, version, m.Properties.Namespace, basisStr, workloadType,
				).Set(hourlyCost)

				// Blended cost (no phase label)
				e.costPerMillionTokens.WithLabelValues(
					m.Properties.ModelName, version, m.Properties.Namespace, basisStr, "", "", workloadType,
				).Set(m.CostPerMillionTokens[basis])

				// Input cost (phase=prompt)
				e.costPerMillionTokens.WithLabelValues(
					m.Properties.ModelName, version, m.Properties.Namespace, basisStr, "prompt", method, workloadType,
				).Set(m.InputCostPerMillionTokens[basis])

				// Output cost (phase=generation)
				e.costPerMillionTokens.WithLabelValues(
					m.Properties.ModelName, version, m.Properties.Namespace, basisStr, "generation", method, workloadType,
				).Set(m.OutputCostPerMillionTokens[basis])
			}
		}

		e.cacheSavingsFraction.WithLabelValues(
			m.Properties.ModelName, version, m.Properties.Namespace, workloadType,
		).Set(m.CacheSavingsFraction)

		if m.AllocationJoined {
			log.Debugf("InferenceCost: exported model=%s ns=%s alloc_total=$%.4f usage_total=$%.4f method=%s workload_type=%s",
				m.Properties.ModelName, m.Properties.Namespace,
				m.AllocationTotalCost, m.UsageTotalCost, method, workloadType)
		}
	}
}

func totalCostForBasis(m *InferenceCost, basis CostBasis) float64 {
	if basis == CostBasisUsage {
		return m.UsageTotalCost
	}
	return m.AllocationTotalCost
}

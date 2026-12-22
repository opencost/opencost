package inferencecost

import (
	"math"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/prometheus/client_golang/prometheus"
)

// Exporter registers and emits the llm_* Prometheus metrics.
type Exporter struct {
	totalCost            *prometheus.GaugeVec
	costPerMillionTokens *prometheus.GaugeVec
	cacheSavingsFraction *prometheus.GaugeVec
	dimensionCost        *prometheus.GaugeVec
	unmatchedKeys        *prometheus.GaugeVec
	tokenCoverage        *prometheus.GaugeVec
	identityCoverage     *prometheus.GaugeVec
	estimatedTokenShare  *prometheus.GaugeVec
}

// NewExporter creates an Exporter with all gauge vectors initialised.
func NewExporter() *Exporter {
	return &Exporter{
		totalCost: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_total_hourly_cost",
				Help: "Hourly infrastructure cost attributed to an LLM model. " +
					"cost_basis=allocation reconciles to the infrastructure bill (includes idle and shared infra costs). " +
					"cost_basis=usage reflects active compute only; idle and shared infra costs are excluded, except persistent costs " +
					"without an activity signal (PV storage, reserved GPUs without utilisation metrics), which are included. " +
					"It does NOT reconcile to the bill.",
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
		dimensionCost: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_dimension_hourly_cost",
				Help: "Hourly infrastructure cost attributed to an inference request dimension (tenant, workload, user). " +
					"user_id is empty unless INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED is set: /metrics is unauthenticated, " +
					"so per-user cost is collapsed across users (totals preserved) unless the operator opted in.",
			},
			[]string{"model_name", "namespace", "cost_basis", "tenant_id", "workload_id", "user_id"},
		),
		unmatchedKeys: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_dimension_unmatched_keys",
				Help: "Attributed token series that could not be joined to a model entry, per producer mapping.",
			},
			[]string{"producer"},
		),
		tokenCoverage: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_dimension_token_coverage",
				Help: "Attributed tokens divided by the engine's reference tokens, input and output, per model and namespace.",
			},
			[]string{"model_name", "namespace", "direction"},
		),
		identityCoverage: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_dimension_identity_coverage",
				Help: "Share of attributed tokens carrying a real tenant_id and workload_id (non-empty, not a missing-identity sentinel), per model and namespace.",
			},
			[]string{"model_name", "namespace"},
		),
		estimatedTokenShare: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "llm_dimension_estimated_token_share",
				Help: "Estimated tokens divided by attributed tokens, per model and namespace.",
			},
			[]string{"model_name", "namespace"},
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
		e.dimensionCost,
		e.unmatchedKeys,
		e.tokenCoverage,
		e.identityCoverage,
		e.estimatedTokenShare,
	} {
		if err := prometheus.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// ExportUnmatchedKeys sets gauge values for unmatched keys per producer.
func (e *Exporter) ExportUnmatchedKeys(unmatched map[string]float64) {
	e.unmatchedKeys.Reset()
	for prod, val := range unmatched {
		e.unmatchedKeys.WithLabelValues(prod).Set(val)
	}
}

// Export sets gauge values for all metrics derived from model and dimension costs.
// Gauges are reset before each export so decommissioned models do not persist.
func (e *Exporter) Export(metrics []*InferenceCost, dimMetrics ...[]*InferenceCost) {
	e.totalCost.Reset()
	e.costPerMillionTokens.Reset()
	e.cacheSavingsFraction.Reset()
	e.dimensionCost.Reset()
	e.tokenCoverage.Reset()
	e.identityCoverage.Reset()
	e.estimatedTokenShare.Reset()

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

		e.cacheSavingsFraction.WithLabelValues(
			m.Properties.ModelName, version, m.Properties.Namespace, workloadType,
		).Set(m.CacheSavingsFraction)

		log.Debugf("InferenceCost: exported model=%s ns=%s alloc_total=$%.4f usage_total=$%.4f method=%s workload_type=%s",
			m.Properties.ModelName, m.Properties.Namespace,
			m.AllocationTotalCost, m.UsageTotalCost, method, workloadType)
	}

	if len(dimMetrics) == 0 || len(dimMetrics[0]) == 0 {
		return
	}

	dims := dimMetrics[0]

	// /metrics is unauthenticated, so per-user cost may only be published when
	// the operator opted in via INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED
	// — the same flag (plus admin auth) that gates user_id aggregation in the
	// API. When disabled, rows are collapsed across users exactly like the
	// API's non-admin mergeAcrossUsers: totals are preserved, user identities
	// are not exposed, and per-user series cardinality is bounded.
	if !isInferenceAttributionUserAggregationEnabled() {
		dims = collapseUsers(dims)
	}

	for _, dm := range dims {
		windowDuration := dm.Window.End.Sub(dm.Window.Start)
		windowHours := windowDuration.Hours()
		if windowHours <= 0 {
			continue
		}

		for _, basis := range []CostBasis{CostBasisUsage, CostBasisAllocation} {
			basisStr := string(basis)
			hourlyCost := totalCostForBasis(dm, basis) / windowHours
			// Add, not Set: dimension rows are Reset() at the start of each
			// export, and rows sharing a label set must accumulate rather
			// than overwrite each other (the collector normalizes
			// producer-supplied reserved identities, but the exporter should
			// not silently drop cost if a collision ever recurs).
			e.dimensionCost.WithLabelValues(
				dm.Properties.ModelName,
				dm.Properties.Namespace,
				basisStr,
				dm.Properties.TenantID,
				dm.Properties.WorkloadID,
				dm.Properties.UserID,
			).Add(hourlyCost)
		}
	}

	// Calculate and set coverage and estimated share gauges per model and namespace
	for _, m := range metrics {
		var sumPrompt, sumComp, sumEstPrompt, sumEstComp, realTokens, allAttributed float64
		for _, dm := range dims {
			if dm.Properties.ModelName == m.Properties.ModelName && dm.Properties.Namespace == m.Properties.Namespace {
				if dm.Properties.TenantID != "__unmetered__" {
					sumPrompt += dm.PromptTokens
					sumComp += dm.GenerationTokens
					sumEstPrompt += dm.EstimatedPromptTokens
					sumEstComp += dm.EstimatedCompletionTokens
					tot := dm.PromptTokens + dm.GenerationTokens
					allAttributed += tot
					if isRealIdentity(dm.Properties.TenantID) && isRealWorkloadIdentity(dm.Properties.WorkloadID) {
						realTokens += tot
					}
				}
			}
		}

		if m.PromptTokens > 0 {
			e.tokenCoverage.WithLabelValues(m.Properties.ModelName, m.Properties.Namespace, "input").Set(sumPrompt / m.PromptTokens)
		}
		if m.GenerationTokens > 0 {
			e.tokenCoverage.WithLabelValues(m.Properties.ModelName, m.Properties.Namespace, "output").Set(sumComp / m.GenerationTokens)
		}
		if allAttributed > 0 {
			e.identityCoverage.WithLabelValues(m.Properties.ModelName, m.Properties.Namespace).Set(realTokens / allAttributed)
			e.estimatedTokenShare.WithLabelValues(m.Properties.ModelName, m.Properties.Namespace).Set((sumEstPrompt + sumEstComp) / allAttributed)
		}
	}
}

// isRealIdentity reports whether id is a genuine identity (non-empty and not
// a missing-identity or synthetic sentinel).
func isRealIdentity(id string) bool {
	return id != "" && id != "__unidentified__" && id != "__unmetered__" && id != idleTenantSentinel
}

// isRealWorkloadIdentity reports whether id is a genuine workload identity or
// disabled (empty). When workload grouping is disabled, WorkloadID is empty and
// is considered identified; when configured but missing, it is normalized to
// "__unidentified__".
func isRealWorkloadIdentity(id string) bool {
	return id != "__unidentified__" && id != "__unmetered__" && id != idleTenantSentinel
}

func totalCostForBasis(m *InferenceCost, basis CostBasis) float64 {
	if basis == CostBasisUsage {
		return m.UsageTotalCost
	}
	return m.AllocationTotalCost
}

// collapseUsers merges dimension rows that differ only by user, clearing the
// user identity and summing costs and tokens. It mirrors
// InferenceCostSet.mergeAcrossUsers for the exporter's []*InferenceCost
// input, so /metrics carries the same user-collapsed totals a non-admin API
// consumer sees. Rows without a user identity are returned unchanged.
func collapseUsers(rows []*InferenceCost) []*InferenceCost {
	hasUsers := false
	for _, r := range rows {
		if r.Properties.UserID != "" {
			hasUsers = true
			break
		}
	}
	if !hasUsers {
		return rows
	}

	type rowKey struct {
		model, namespace, tenant, workload string
	}
	merged := make(map[rowKey]*InferenceCost)
	out := make([]*InferenceCost, 0, len(rows))
	for _, r := range rows {
		k := rowKey{
			model:     r.Properties.ModelName,
			namespace: r.Properties.Namespace,
			tenant:    r.Properties.TenantID,
			workload:  r.Properties.WorkloadID,
		}
		if existing, ok := merged[k]; ok {
			mergeInferenceCost(existing, r)
			continue
		}
		clone := cloneInferenceCost(r)
		clone.Properties.UserID = ""
		merged[k] = clone
		out = append(out, clone)
	}
	return out
}

func copyCostMap(src map[CostBasis]float64) map[CostBasis]float64 {
	if src == nil {
		return nil
	}
	dst := make(map[CostBasis]float64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// cloneInferenceCost returns a deep copy of src, copying all cost maps so that
// subsequent modifications do not corrupt the original record.
func cloneInferenceCost(src *InferenceCost) *InferenceCost {
	if src == nil {
		return nil
	}
	clone := *src
	clone.InputCost = copyCostMap(src.InputCost)
	clone.OutputCost = copyCostMap(src.OutputCost)
	clone.CostPerMillionTokens = copyCostMap(src.CostPerMillionTokens)
	clone.InputCostPerMillionTokens = copyCostMap(src.InputCostPerMillionTokens)
	clone.OutputCostPerMillionTokens = copyCostMap(src.OutputCostPerMillionTokens)
	clone.ClampDeficitIn = copyCostMap(src.ClampDeficitIn)
	clone.ClampDeficitOut = copyCostMap(src.ClampDeficitOut)
	return &clone
}

// mergeInferenceCost sums src's additive fields into dst and recomputes derived
// per-million rates and cache savings fraction from the summed totals.
func mergeInferenceCost(dst, src *InferenceCost) {
	dst.AllocationTotalCost += src.AllocationTotalCost
	dst.UsageTotalCost += src.UsageTotalCost
	dst.PromptTokens += src.PromptTokens
	dst.GenerationTokens += src.GenerationTokens
	dst.TotalTokens += src.TotalTokens
	dst.PromptTokenOverage += src.PromptTokenOverage
	dst.GenerationTokenOverage += src.GenerationTokenOverage
	dst.EstimatedPromptTokens += src.EstimatedPromptTokens
	dst.EstimatedCompletionTokens += src.EstimatedCompletionTokens

	// the clamp deficit is additive like the cost maps: a merged row carries
	// every sub-window's deficit (mirrors addResponse on the API side)
	if dst.ClampDeficitIn == nil {
		dst.ClampDeficitIn = make(map[CostBasis]float64)
	}
	if dst.ClampDeficitOut == nil {
		dst.ClampDeficitOut = make(map[CostBasis]float64)
	}
	for _, basis := range []CostBasis{CostBasisAllocation, CostBasisUsage} {
		dst.ClampDeficitIn[basis] += src.ClampDeficitIn[basis]
		dst.ClampDeficitOut[basis] += src.ClampDeficitOut[basis]
	}

	// Mirror the API's addResponse: a merged row spanning sub-windows with
	// different allocation methods is not purely any one of them — exporting
	// the first sub-window's method would label the combined rates entirely
	// compute_time or multiplier.
	if dst.AllocationMethod != src.AllocationMethod {
		dst.AllocationMethod = ""
	}

	for _, basis := range []CostBasis{CostBasisAllocation, CostBasisUsage} {
		if dst.InputCost == nil {
			dst.InputCost = make(map[CostBasis]float64)
		}
		if dst.OutputCost == nil {
			dst.OutputCost = make(map[CostBasis]float64)
		}
		dst.InputCost[basis] += src.InputCost[basis]
		dst.OutputCost[basis] += src.OutputCost[basis]
	}

	if dst.TotalTokens > 0 {
		if dst.CostPerMillionTokens == nil {
			dst.CostPerMillionTokens = make(map[CostBasis]float64)
		}
		dst.CostPerMillionTokens[CostBasisAllocation] = dst.AllocationTotalCost / dst.TotalTokens * 1_000_000
		dst.CostPerMillionTokens[CostBasisUsage] = dst.UsageTotalCost / dst.TotalTokens * 1_000_000
	} else if dst.CostPerMillionTokens != nil {
		dst.CostPerMillionTokens[CostBasisAllocation] = 0
		dst.CostPerMillionTokens[CostBasisUsage] = 0
	}

	if dst.PromptTokens > 0 {
		if dst.InputCostPerMillionTokens == nil {
			dst.InputCostPerMillionTokens = make(map[CostBasis]float64)
		}
		dst.InputCostPerMillionTokens[CostBasisAllocation] = dst.InputCost[CostBasisAllocation] / dst.PromptTokens * 1_000_000
		dst.InputCostPerMillionTokens[CostBasisUsage] = dst.InputCost[CostBasisUsage] / dst.PromptTokens * 1_000_000
	} else if dst.InputCostPerMillionTokens != nil {
		dst.InputCostPerMillionTokens[CostBasisAllocation] = 0
		dst.InputCostPerMillionTokens[CostBasisUsage] = 0
	}

	if dst.GenerationTokens > 0 {
		if dst.OutputCostPerMillionTokens == nil {
			dst.OutputCostPerMillionTokens = make(map[CostBasis]float64)
		}
		dst.OutputCostPerMillionTokens[CostBasisAllocation] = dst.OutputCost[CostBasisAllocation] / dst.GenerationTokens * 1_000_000
		dst.OutputCostPerMillionTokens[CostBasisUsage] = dst.OutputCost[CostBasisUsage] / dst.GenerationTokens * 1_000_000
	} else if dst.OutputCostPerMillionTokens != nil {
		dst.OutputCostPerMillionTokens[CostBasisAllocation] = 0
		dst.OutputCostPerMillionTokens[CostBasisUsage] = 0
	}

	dst.CachedTokens += src.CachedTokens
	dst.EffectiveInputTokens += src.EffectiveInputTokens
	if dst.PromptTokens > 0 {
		dst.CacheSavingsFraction = math.Min(1.0, math.Max(0.0, dst.CachedTokens/dst.PromptTokens))
	} else {
		dst.CacheSavingsFraction = 0
	}

	dst.ActiveTime += src.ActiveTime
	dst.ActiveTimeKnown = dst.ActiveTimeKnown || src.ActiveTimeKnown
	dst.InputProcessingTime += src.InputProcessingTime
	dst.OutputProcessingTime += src.OutputProcessingTime
	dst.PrefixCachingEnabled = dst.PrefixCachingEnabled || src.PrefixCachingEnabled
	dst.CacheConfigKnown = dst.CacheConfigKnown || src.CacheConfigKnown

	dst.Approximate = dst.Approximate || src.Approximate
}

// mergeDimensionRow is an alias for mergeInferenceCost.
func mergeDimensionRow(dst, src *InferenceCost) {
	mergeInferenceCost(dst, src)
}

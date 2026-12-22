package inferencecost

import (
	"context"
	"math"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
)

// Runner periodically drives the collect → calculate → export pipeline.
type Runner struct {
	collector  *Collector
	calculator *Calculator
	exporter   *Exporter
	interval   time.Duration
}

// NewRunner creates a Runner. The exporter must already be registered with
// Prometheus (call exporter.Register() before NewRunner).
func NewRunner(collector *Collector, calculator *Calculator, exporter *Exporter, interval time.Duration) *Runner {
	return &Runner{
		collector:  collector,
		calculator: calculator,
		exporter:   exporter,
		interval:   interval,
	}
}

// Start runs the collection loop until ctx is cancelled.
func (r *Runner) Start(ctx context.Context) {
	log.Infof("InferenceCost: starting collection loop (interval=%s)", r.interval)
	r.runOnce(ctx)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Infof("InferenceCost: collection loop stopped")
			return
		case <-ticker.C:
			r.runOnce(ctx)
		}
	}
}

func (r *Runner) attributionSubStep(stepDur time.Duration) time.Duration {
	var maxStep time.Duration
	if r.collector != nil && r.collector.config != nil {
		maxStep = r.collector.config.MaxAttributionStep
	}
	return attributionSubStep(stepDur, maxStep)
}

func (r *Runner) runOnce(ctx context.Context) {
	end := time.Now()
	start := end.Add(-r.interval)

	sub := r.attributionSubStep(r.interval)
	if r.collector == nil || r.collector.config == nil || !r.collector.config.AttributionEnabled || r.interval <= sub {
		r.runSingleStep(ctx, start, end)
		return
	}

	// Sub-step over grid-aligned boundaries matching QueryService.computeStepWindow
	type modelKey struct {
		model, namespace string
	}
	type dimKey struct {
		model, namespace, tenant, workload, user string
	}

	mergedModelCosts := make(map[modelKey]*InferenceCost)
	mergedDimCosts := make(map[dimKey]*InferenceCost)
	mergedUnmatched := make(map[string]float64)

	for _, w := range planSubWindows(start, end, sub) {
		if err := ctx.Err(); err != nil {
			log.Warnf("InferenceCost: collection loop cancelled: %v", err)
			return
		}

		subStart, subEnd := w[0], w[1]

		stepModelCosts, stepDimTokens, err := r.collector.CollectMetrics(ctx, subStart, subEnd)
		if err != nil {
			log.Errorf("InferenceCost: collection failed for sub-window [%s, %s]: %v", subStart, subEnd, err)
			return
		}
		r.calculator.CalculateCosts(stepModelCosts)

		stepDimCosts, stepUnmatched := r.collector.BuildDimensionCosts(stepModelCosts, stepDimTokens)

		for _, mc := range stepModelCosts {
			k := modelKey{model: mc.Properties.ModelName, namespace: mc.Properties.Namespace}
			if existing, ok := mergedModelCosts[k]; ok {
				mergeInferenceCost(existing, mc)
			} else {
				clone := cloneInferenceCost(mc)
				mergedModelCosts[k] = clone
			}
		}

		for _, dc := range stepDimCosts {
			k := dimKey{
				model:     dc.Properties.ModelName,
				namespace: dc.Properties.Namespace,
				tenant:    dc.Properties.TenantID,
				workload:  dc.Properties.WorkloadID,
				user:      dc.Properties.UserID,
			}
			if existing, ok := mergedDimCosts[k]; ok {
				mergeInferenceCost(existing, dc)
			} else {
				clone := cloneInferenceCost(dc)
				mergedDimCosts[k] = clone
			}
		}

		for producer, count := range stepUnmatched {
			mergedUnmatched[producer] += count
		}

		subStart = subEnd
	}

	modelCosts := make([]*InferenceCost, 0, len(mergedModelCosts))
	for _, mc := range mergedModelCosts {
		mc.Window.Start = start
		mc.Window.End = end
		modelCosts = append(modelCosts, mc)
	}

	dimCosts := make([]*InferenceCost, 0, len(mergedDimCosts))
	for _, dc := range mergedDimCosts {
		dc.Window.Start = start
		dc.Window.End = end
		// The token half of the query service's overage net (see
		// applyTokenOverageNet): the per-sub-window __unmetered__ remainders
		// must not keep tokens that another sub-window attributed. The cost
		// half — moving the cancelled tokens' cost onto the attributed rows —
		// is deliberately API-path only: the per-cycle gauges export each
		// 60s window's own decomposition, and the API remains the
		// authoritative reconciled view.
		if dc.PromptTokenOverage > 0 || dc.GenerationTokenOverage > 0 {
			dc.PromptTokens = math.Max(0, dc.PromptTokens-dc.PromptTokenOverage)
			dc.GenerationTokens = math.Max(0, dc.GenerationTokens-dc.GenerationTokenOverage)
			dc.TotalTokens = dc.PromptTokens + dc.GenerationTokens
			dc.PromptTokenOverage, dc.GenerationTokenOverage = 0, 0
			recomputeInferenceCostRates(dc)
		}
		dimCosts = append(dimCosts, dc)
	}

	r.exporter.Export(modelCosts, dimCosts)
	r.exporter.ExportUnmatchedKeys(mergedUnmatched)
	log.Debugf("InferenceCost: exported sub-stepped metrics for %d models and %d dimension entries", len(modelCosts), len(dimCosts))
}

func (r *Runner) runSingleStep(ctx context.Context, start, end time.Time) {
	modelCosts, dimTokens, err := r.collector.CollectMetrics(ctx, start, end)
	if err != nil {
		log.Errorf("InferenceCost: collection failed: %v", err)
		return
	}
	r.calculator.CalculateCosts(modelCosts)

	var dimCosts []*InferenceCost
	unmatched := map[string]float64{}
	if r.collector.config.AttributionEnabled {
		dimCosts, unmatched = r.collector.BuildDimensionCosts(modelCosts, dimTokens)
	}

	r.exporter.Export(modelCosts, dimCosts)
	r.exporter.ExportUnmatchedKeys(unmatched)
	log.Debugf("InferenceCost: exported metrics for %d models and %d dimension entries", len(modelCosts), len(dimCosts))
}

// recomputeInferenceCostRates derives the per-million rates from an
// InferenceCost's current token counts and cost totals, mirroring
// recomputePerTokenRates on the API response type (the two live on different
// types, so the math is spelled out twice; keep them in sync).
func recomputeInferenceCostRates(ic *InferenceCost) {
	if ic.CostPerMillionTokens == nil {
		ic.CostPerMillionTokens = make(map[CostBasis]float64)
	}
	if ic.InputCostPerMillionTokens == nil {
		ic.InputCostPerMillionTokens = make(map[CostBasis]float64)
	}
	if ic.OutputCostPerMillionTokens == nil {
		ic.OutputCostPerMillionTokens = make(map[CostBasis]float64)
	}
	for _, basis := range []CostBasis{CostBasisAllocation, CostBasisUsage} {
		total, in, out := totalCostForBasis(ic, basis), ic.InputCost[basis], ic.OutputCost[basis]
		if ic.TotalTokens > 0 {
			ic.CostPerMillionTokens[basis] = total / ic.TotalTokens * 1_000_000
		} else {
			ic.CostPerMillionTokens[basis] = 0
		}
		if ic.PromptTokens > 0 {
			ic.InputCostPerMillionTokens[basis] = in / ic.PromptTokens * 1_000_000
		} else {
			ic.InputCostPerMillionTokens[basis] = 0
		}
		if ic.GenerationTokens > 0 {
			ic.OutputCostPerMillionTokens[basis] = out / ic.GenerationTokens * 1_000_000
		} else {
			ic.OutputCostPerMillionTokens[basis] = 0
		}
	}
	if ic.PromptTokens > 0 {
		ic.CacheSavingsFraction = min(ic.CachedTokens/ic.PromptTokens, 1.0)
	} else {
		ic.CacheSavingsFraction = 0
	}
}

// planSubWindows divides [start, end] into grid-aligned sub-windows of at
// most `sub`, with the sub-second slivers at both ends dropped: the cycle's
// start and end are wall-clock times, so a cycle beginning a fraction of a
// second before a grid boundary would otherwise open with a sub-second
// sub-window, and one ending a fraction past a boundary would close with one.
// The allocation layer rejects sub-second durations and panics — in the
// runner goroutine that panic terminates the process. Under a second of a
// cycle that runs at least a minute is noise next to that.
func planSubWindows(start, end time.Time, sub time.Duration) [][2]time.Time {
	var out [][2]time.Time
	subStart := start
	for subStart.Before(end) {
		subEnd := nextSubStepBoundary(subStart, sub)
		if subEnd.Sub(subStart) < time.Second {
			// leading (or degenerate) sliver: skip to the boundary
			subStart = subEnd
			continue
		}
		if subEnd.After(end) {
			if end.Sub(subStart) < time.Second {
				// trailing sliver: drop it
				break
			}
			subEnd = end
		}
		out = append(out, [2]time.Time{subStart, subEnd})
		subStart = subEnd
	}
	return out
}

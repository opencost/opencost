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

	subStart := start
	for subStart.Before(end) {
		if err := ctx.Err(); err != nil {
			log.Warnf("InferenceCost: collection loop cancelled: %v", err)
			return
		}

		subEnd := nextSubStepBoundary(subStart, sub)
		if subEnd.After(end) {
			subEnd = end
		}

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
		// Same cancellation the query service applies to merged sub-windows
		// (see applyTokenOverageNet): the per-sub-window __unmetered__
		// remainders must not keep tokens that another sub-window attributed.
		if dc.PromptTokenOverage > 0 || dc.GenerationTokenOverage > 0 {
			dc.PromptTokens = math.Max(0, dc.PromptTokens-dc.PromptTokenOverage)
			dc.GenerationTokens = math.Max(0, dc.GenerationTokens-dc.GenerationTokenOverage)
			dc.TotalTokens = dc.PromptTokens + dc.GenerationTokens
			dc.PromptTokenOverage, dc.GenerationTokenOverage = 0, 0
			if dc.TotalTokens > 0 {
				dc.CostPerMillionTokens[CostBasisAllocation] = dc.AllocationTotalCost / dc.TotalTokens * 1_000_000
				dc.CostPerMillionTokens[CostBasisUsage] = dc.UsageTotalCost / dc.TotalTokens * 1_000_000
			} else {
				dc.CostPerMillionTokens[CostBasisAllocation] = 0
				dc.CostPerMillionTokens[CostBasisUsage] = 0
			}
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

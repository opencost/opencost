package inferencecost

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// newTestExporter creates a fresh Exporter registered on an isolated Prometheus
// registry so tests don't conflict with each other or the default registry.
func newTestExporter(t *testing.T) (*Exporter, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	e := NewExporter()
	for _, c := range []prometheus.Collector{
		e.totalCost,
		e.costPerMillionTokens,
		e.cacheSavingsFraction,
		e.costStatus,
	} {
		if err := reg.Register(c); err != nil {
			t.Fatalf("failed to register collector: %v", err)
		}
	}
	return e, reg
}

func sampleMetric(method AllocationMethod) *InferenceCost {
	now := time.Now()
	ic := &InferenceCost{
		Properties: InferenceCostProperties{
			ModelName:    "meta-llama/Llama-3.1-8B",
			ModelVersion: "v1",
			Namespace:    "llm-prod",
		},
		AllocationTotalCost:  4.0,
		UsageTotalCost:       1.0,
		AllocationJoined:     true,
		TotalTokens:          1_000_000,
		EffectiveInputTokens: 800_000,
		GenerationTokens:     200_000,
		AllocationMethod:     method,
		CostPerMillionTokens: map[CostBasis]float64{
			CostBasisAllocation: 4.0,
			CostBasisUsage:      1.0,
		},
		InputCostPerMillionTokens: map[CostBasis]float64{
			CostBasisAllocation: 3.5,
			CostBasisUsage:      0.875,
		},
		OutputCostPerMillionTokens: map[CostBasis]float64{
			CostBasisAllocation: 7.0,
			CostBasisUsage:      1.75,
		},
		Timestamp: now,
	}
	// Set a 1-hour window so costs are already normalized (4.0 for 1 hour = 4.0/hour)
	ic.Window.Start = now.Add(-1 * time.Hour)
	ic.Window.End = now
	return ic
}

// TestExporter_MetricNames verifies that exported metric names are llm_* not opencost_inference_*.
func TestExporter_MetricNames(t *testing.T) {
	e, reg := newTestExporter(t)
	e.Export([]*InferenceCost{sampleMetric(AllocationMethodComputeTime)})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	names := make([]string, 0, len(mfs))
	for _, mf := range mfs {
		names = append(names, mf.GetName())
	}

	required := []string{
		"llm_total_hourly_cost",
		"llm_cost_per_million_tokens",
		"llm_cache_savings_fraction",
	}
	for _, want := range required {
		found := false
		for _, got := range names {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("metric %q not found; registered names: %v", want, names)
		}
	}

	for _, name := range names {
		if strings.HasPrefix(name, "opencost_inference") {
			t.Errorf("found deprecated metric name %q — should be llm_*", name)
		}
	}
}

// TestExporter_TwoCostBasisSeriesPerModel verifies that llm_total_hourly_cost produces
// two series (usage + allocation) and llm_cost_per_million_tokens produces
// six series (2 cost bases × 3 phase values: blended/"", prompt, generation).
func TestExporter_TwoCostBasisSeriesPerModel(t *testing.T) {
	e, reg := newTestExporter(t)
	e.Export([]*InferenceCost{sampleMetric(AllocationMethodComputeTime)})

	// llm_total_hourly_cost should have 2 series (usage + allocation)
	count := testutil.CollectAndCount(e.totalCost)
	if count != 2 {
		t.Errorf("llm_total_hourly_cost: expected 2 series (usage+allocation), got %d", count)
	}

	// llm_cost_per_million_tokens should have 6 series:
	// 2 cost bases × 3 phases (blended/"", prompt, generation)
	count = testutil.CollectAndCount(e.costPerMillionTokens)
	if count != 6 {
		t.Errorf("llm_cost_per_million_tokens: expected 6 series (2 bases × 3 phases), got %d", count)
	}

	// Verify both cost_basis values are present for llm_total_hourly_cost.
	mfs, _ := reg.Gather()
	for _, mf := range mfs {
		if mf.GetName() != "llm_total_hourly_cost" {
			continue
		}
		bases := make(map[string]bool)
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "cost_basis" {
					bases[lp.GetValue()] = true
				}
			}
		}
		if !bases["usage"] {
			t.Error("llm_total_hourly_cost missing cost_basis=usage series")
		}
		if !bases["allocation"] {
			t.Error("llm_total_hourly_cost missing cost_basis=allocation series")
		}
	}
}

// TestExporter_PhaseLabelsAndAllocationMethod verifies that
// llm_cost_per_million_tokens has the correct phase labels and allocation_method.
func TestExporter_PhaseLabelsAndAllocationMethod(t *testing.T) {
	for _, method := range []AllocationMethod{
		AllocationMethodComputeTime,
		AllocationMethodPrefixCachingOff,
		AllocationMethodMultiplier,
	} {
		e, reg := newTestExporter(t)
		e.Export([]*InferenceCost{sampleMetric(method)})

		mfs, _ := reg.Gather()
		for _, mf := range mfs {
			name := mf.GetName()
			if name != "llm_cost_per_million_tokens" {
				continue
			}
			bases := make(map[string]bool)
			phases := make(map[string]bool)
			methods := make(map[string]bool)
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					switch lp.GetName() {
					case "cost_basis":
						bases[lp.GetValue()] = true
					case "phase":
						phases[lp.GetValue()] = true
					case "allocation_method":
						methods[lp.GetValue()] = true
					}
				}
			}
			if !bases["usage"] || !bases["allocation"] {
				t.Errorf("%s method=%s: missing cost_basis label values, got %v", name, method, bases)
			}
			// Should have 3 phase values: "" (blended), "prompt", "generation"
			if !phases[""] || !phases["prompt"] || !phases["generation"] {
				t.Errorf("%s method=%s: expected phases [\"\", \"prompt\", \"generation\"], got %v", name, method, phases)
			}
			// allocation_method should be present (for phase=prompt and phase=generation)
			// and empty (for blended phase="")
			if !methods[string(method)] || !methods[""] {
				t.Errorf("%s: expected allocation_method values [%s, \"\"], got %v", name, method, methods)
			}
		}
	}
}

// TestExporter_HelpStringsContainReconciliationNote verifies that usage-basis
// metrics document that they do not reconcile to the bill.
func TestExporter_HelpStringsContainReconciliationNote(t *testing.T) {
	e, reg := newTestExporter(t)
	e.Export([]*InferenceCost{sampleMetric(AllocationMethodComputeTime)})

	mfs, _ := reg.Gather()
	reconciliationKeyword := "does NOT reconcile"

	for _, mf := range mfs {
		name := mf.GetName()
		if name != "llm_total_hourly_cost" && name != "llm_cost_per_million_tokens" {
			continue
		}
		help := mf.GetHelp()
		if !strings.Contains(help, reconciliationKeyword) {
			t.Errorf("%s Help string should mention reconciliation, got: %q", name, help)
		}
	}
}

// TestExporter_CacheSavingsFraction verifies that llm_cache_savings_fraction is exported correctly.
func TestExporter_CacheSavingsFraction(t *testing.T) {
	e, reg := newTestExporter(t)
	ic := sampleMetric(AllocationMethodComputeTime)
	ic.CacheSavingsFraction = 0.4
	e.Export([]*InferenceCost{ic})

	mfs, _ := reg.Gather()
	for _, mf := range mfs {
		if mf.GetName() != "llm_cache_savings_fraction" {
			continue
		}
		if len(mf.GetMetric()) != 1 {
			t.Fatalf("expected 1 series for llm_cache_savings_fraction, got %d", len(mf.GetMetric()))
		}
		val := mf.GetMetric()[0].GetGauge().GetValue()
		if !floatEq(val, 0.4) {
			t.Errorf("llm_cache_savings_fraction want 0.4 got %f", val)
		}
		return
	}
	t.Error("llm_cache_savings_fraction metric not found")
}

// TestExporter_OmitsCostSeriesWhenAllocationJoinFailed verifies that a model
// whose allocation join failed is not exported as $0. Dashboards and the
// documented high-cost alert cannot treat an unknown cost as free.
func TestExporter_OmitsCostSeriesWhenAllocationJoinFailed(t *testing.T) {
	e, reg := newTestExporter(t)
	ic := sampleMetric("")
	ic.AllocationTotalCost = 0
	ic.UsageTotalCost = 0
	ic.AllocationMethod = ""
	ic.CostPerMillionTokens[CostBasisAllocation] = 0
	ic.CostPerMillionTokens[CostBasisUsage] = 0
	ic.InputCostPerMillionTokens[CostBasisAllocation] = 0
	ic.InputCostPerMillionTokens[CostBasisUsage] = 0
	ic.OutputCostPerMillionTokens[CostBasisAllocation] = 0
	ic.OutputCostPerMillionTokens[CostBasisUsage] = 0
	ic.CacheSavingsFraction = 0.25
	ic.AllocationJoined = false
	e.Export([]*InferenceCost{ic})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	var sawCache, sawStatus bool
	for _, mf := range mfs {
		switch mf.GetName() {
		case "llm_total_hourly_cost", "llm_cost_per_million_tokens":
			if n := len(mf.GetMetric()); n > 0 {
				t.Errorf("%s: expected no series when allocation join failed, got %d", mf.GetName(), n)
				for _, m := range mf.GetMetric() {
					t.Errorf("%s exported value %f", mf.GetName(), m.GetGauge().GetValue())
				}
			}
		case "llm_cache_savings_fraction":
			sawCache = true
			if len(mf.GetMetric()) != 1 {
				t.Fatalf("llm_cache_savings_fraction: expected 1 series, got %d", len(mf.GetMetric()))
			}
			if !floatEq(mf.GetMetric()[0].GetGauge().GetValue(), 0.25) {
				t.Errorf("llm_cache_savings_fraction want 0.25 got %f", mf.GetMetric()[0].GetGauge().GetValue())
			}
		case "llm_inference_cost_status":
			sawStatus = true
			if len(mf.GetMetric()) != 1 {
				t.Fatalf("llm_inference_cost_status: expected 1 series, got %d", len(mf.GetMetric()))
			}
			metric := mf.GetMetric()[0]
			if !floatEq(metric.GetGauge().GetValue(), 1) {
				t.Errorf("llm_inference_cost_status want 1 got %f", metric.GetGauge().GetValue())
			}
			var reason string
			for _, lp := range metric.GetLabel() {
				if lp.GetName() == "reason" {
					reason = lp.GetValue()
				}
			}
			if reason != costStatusJoinFailed {
				t.Errorf("llm_inference_cost_status reason want %q got %q", costStatusJoinFailed, reason)
			}
		}
	}
	if !sawCache {
		t.Error("llm_cache_savings_fraction should still be exported when the allocation join fails")
	}
	if !sawStatus {
		t.Error("llm_inference_cost_status should be exported when the allocation join fails")
	}
}

// TestExporter_JoinedZeroCostStillExported verifies that a successful join with
// a measured $0 cost still exports cost series. Unknown join failures must not
// be confused with a resolved zero.
func TestExporter_JoinedZeroCostStillExported(t *testing.T) {
	e, reg := newTestExporter(t)
	ic := sampleMetric(AllocationMethodMultiplier)
	ic.AllocationTotalCost = 0
	ic.UsageTotalCost = 0
	ic.CostPerMillionTokens[CostBasisAllocation] = 0
	ic.CostPerMillionTokens[CostBasisUsage] = 0
	ic.InputCostPerMillionTokens[CostBasisAllocation] = 0
	ic.InputCostPerMillionTokens[CostBasisUsage] = 0
	ic.OutputCostPerMillionTokens[CostBasisAllocation] = 0
	ic.OutputCostPerMillionTokens[CostBasisUsage] = 0
	e.Export([]*InferenceCost{ic})

	if got := testutil.CollectAndCount(e.totalCost); got != 2 {
		t.Errorf("llm_total_hourly_cost: expected 2 series for a joined $0 model, got %d", got)
	}
	if got := testutil.CollectAndCount(e.costPerMillionTokens); got != 6 {
		t.Errorf("llm_cost_per_million_tokens: expected 6 series for a joined $0 model, got %d", got)
	}
	if got := testutil.CollectAndCount(e.costStatus); got != 0 {
		t.Errorf("llm_inference_cost_status: expected no series for a joined model, got %d", got)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "llm_total_hourly_cost" && mf.GetName() != "llm_cost_per_million_tokens" {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !floatEq(m.GetGauge().GetValue(), 0) {
				t.Errorf("%s: joined $0 model exported %f, want 0", mf.GetName(), m.GetGauge().GetValue())
			}
		}
	}
}

// TestExporter_JoinFailedStatusClearsAfterSuccessfulJoin verifies that a later
// successful join removes the previous join_failed status series.
func TestExporter_JoinFailedStatusClearsAfterSuccessfulJoin(t *testing.T) {
	e, _ := newTestExporter(t)
	failed := sampleMetric("")
	failed.AllocationJoined = false
	failed.AllocationTotalCost = 0
	failed.UsageTotalCost = 0
	e.Export([]*InferenceCost{failed})
	if got := testutil.CollectAndCount(e.costStatus); got != 1 {
		t.Fatalf("expected join_failed status after failed join, got %d", got)
	}

	e.Export([]*InferenceCost{sampleMetric(AllocationMethodComputeTime)})
	if got := testutil.CollectAndCount(e.costStatus); got != 0 {
		t.Errorf("join_failed status should clear after a successful join, got %d series", got)
	}
	if got := testutil.CollectAndCount(e.totalCost); got != 2 {
		t.Errorf("llm_total_hourly_cost: expected 2 series after successful join, got %d", got)
	}
}

// TestExporter_UnmatchedModelFromCollectorOmitsCostSeries runs the collect →
// calculate → export path for token metrics with no matching allocation.
func TestExporter_UnmatchedModelFromCollectorOmitsCostSeries(t *testing.T) {
	c := &Collector{config: baseConfig()}
	now := time.Now()
	metrics := c.combineMetrics(
		map[string]*allocationResult{},
		map[string]float64{"llama-3:llm-prod": 800_000},
		map[string]float64{"llama-3:llm-prod": 200_000},
		map[string]float64{}, map[string]float64{}, map[string]float64{},
		map[string]*cacheConfig{},
		now.Add(-1*time.Hour), now,
	)
	NewCalculator(&Config{AllocationMode: AllocationModeMultiplier}).CalculateCosts(metrics)

	e, reg := newTestExporter(t)
	e.Export(metrics)

	if got := testutil.CollectAndCount(e.totalCost); got != 0 {
		t.Errorf("llm_total_hourly_cost: expected no series for unmatched model, got %d", got)
	}
	if got := testutil.CollectAndCount(e.costPerMillionTokens); got != 0 {
		t.Errorf("llm_cost_per_million_tokens: expected no series for unmatched model, got %d", got)
	}
	if got := testutil.CollectAndCount(e.costStatus); got != 1 {
		t.Errorf("llm_inference_cost_status: expected 1 join_failed series, got %d", got)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "llm_inference_cost_status" {
			continue
		}
		for _, lp := range mf.GetMetric()[0].GetLabel() {
			if lp.GetName() == "model_name" && lp.GetValue() != "llama-3" {
				t.Errorf("status model_name want llama-3 got %q", lp.GetValue())
			}
			if lp.GetName() == "reason" && lp.GetValue() != costStatusJoinFailed {
				t.Errorf("status reason want %q got %q", costStatusJoinFailed, lp.GetValue())
			}
		}
	}
}

// TestExporter_Values verifies that exported gauge values match InferenceCost fields.
func TestExporter_Values(t *testing.T) {
	e, reg := newTestExporter(t)
	ic := sampleMetric(AllocationMethodComputeTime)
	e.Export([]*InferenceCost{ic})

	mfs, _ := reg.Gather()
	for _, mf := range mfs {
		if mf.GetName() != "llm_total_hourly_cost" {
			continue
		}
		for _, m := range mf.GetMetric() {
			var basis string
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "cost_basis" {
					basis = lp.GetValue()
				}
			}
			val := m.GetGauge().GetValue()
			switch basis {
			case "allocation":
				if !floatEq(val, ic.AllocationTotalCost) {
					t.Errorf("llm_total_hourly_cost allocation want %f got %f", ic.AllocationTotalCost, val)
				}
			case "usage":
				if !floatEq(val, ic.UsageTotalCost) {
					t.Errorf("llm_total_hourly_cost usage want %f got %f", ic.UsageTotalCost, val)
				}
			}
		}
	}
}

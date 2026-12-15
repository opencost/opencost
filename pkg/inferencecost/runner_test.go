package inferencecost

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
)

func TestRunner_AttributionSubStep(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxAttributionStep = 5 * time.Minute
	c := &Collector{config: cfg}
	r := NewRunner(c, NewCalculator(c.config), NewExporter(), time.Hour)

	if got := r.attributionSubStep(5 * time.Minute); got != 5*time.Minute {
		t.Errorf("5m step: want 5m, got %s", got)
	}
	if got := r.attributionSubStep(3 * time.Minute); got != 3*time.Minute {
		t.Errorf("3m step: want 3m, got %s", got)
	}
	if got := r.attributionSubStep(time.Hour); got != 5*time.Minute {
		t.Errorf("1h step with 5m max: want 5m, got %s", got)
	}

	// Very long window enlarges sub-step
	thirtyDays := 30 * 24 * time.Hour
	enlarged := r.attributionSubStep(thirtyDays)
	if enlarged <= 5*time.Minute {
		t.Errorf("30d step: expected enlarged sub-step, got %s", enlarged)
	}
	if n := thirtyDays / enlarged; n > maxAttributionSubSteps {
		t.Errorf("30d at %s needs %d sub-steps, over the bound %d", enlarged, n, maxAttributionSubSteps)
	}
}

func TestRunner_RunOnce_SubStepping(t *testing.T) {
	e, reg := newTestExporter(t)
	cfg := baseConfig()
	cfg.AttributionEnabled = true
	cfg.MaxAttributionStep = 5 * time.Minute
	cfg.AllocationMode = AllocationModeMultiplier
	cfg.OutputTokenCostMultiplier = 2.0

	modelName := "meta-llama/Llama-3.1-8B"
	namespace := "llm-prod"
	metricKey := modelName + ":" + namespace

	mq := source.NewMockMetricsQuerier()
	mq.SetOverride(source.QueryInferencePromptTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{metricKey: 1000}},
	})
	mq.SetOverride(source.QueryInferenceGenerationTokens, []*source.InferenceTokensResult{
		{Values: map[string]float64{metricKey: 500}},
	})
	mq.SetOverride(source.QueryInferenceDimensionTokens, []*source.InferenceDimensionResult{
		{
			Values: map[source.InferenceDimensionKey]*source.InferenceDimensionTokens{
				{
					Producer:     "default",
					TenantID:     "tenant-a",
					WorkloadID:   "w1",
					ServingModel: modelName,
					Namespace:    namespace,
				}: {
					PromptTokens:     1000,
					CompletionTokens: 500,
				},
			},
		},
	})

	allocQuerier := &scalingQuerier{hourlyCost: 60.0, model: modelName, namespace: namespace}

	c, err := NewCollector(cfg, allocQuerier, mq)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	calc := NewCalculator(cfg)
	r := NewRunner(c, calc, e, 15*time.Minute)

	ctx := context.Background()
	r.runOnce(ctx)

	// Scaling querier was called for multiple sub-windows
	if allocQuerier.calls < 3 {
		t.Errorf("expected at least 3 sub-step allocation calls for 15m window with 5m max sub-step, got %d", allocQuerier.calls)
	}

	series := dimensionCostSeries(t, reg)
	found := false
	for k, v := range series {
		if strings.Contains(k, "basis=allocation") {
			found = true
			if v <= 0 {
				t.Errorf("expected positive allocation hourly cost, got %f", v)
			}
		}
	}
	if !found {
		t.Errorf("expected dimension cost series to be exported, got %v", series)
	}
}

func TestRunner_RunOnce_ContextCancellation(t *testing.T) {
	e, reg := newTestExporter(t)
	cfg := baseConfig()
	cfg.AttributionEnabled = true
	cfg.MaxAttributionStep = 5 * time.Minute

	mq := source.NewMockMetricsQuerier()
	allocQuerier := &scalingQuerier{hourlyCost: 60.0, model: "llama", namespace: "llm-prod"}

	c, _ := NewCollector(cfg, allocQuerier, mq)
	calc := NewCalculator(cfg)
	r := NewRunner(c, calc, e, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	r.runOnce(ctx)

	// Since context was cancelled, no allocation queries were run
	if allocQuerier.calls != 0 {
		t.Errorf("expected 0 allocation calls on cancelled context, got %d", allocQuerier.calls)
	}

	series := dimensionCostSeries(t, reg)
	if len(series) != 0 {
		t.Errorf("expected no series exported on cancelled context, got %v", series)
	}
}

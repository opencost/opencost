package inferencecost

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
)

func TestEnv_Defaults(t *testing.T) {
	t.Setenv("INFERENCE_ATTRIBUTION_ENABLED", "true")
	t.Setenv("INFERENCE_ATTRIBUTION_NAMESPACE_LABEL", "") // unset -> default

	cfg := DefaultConfig()
	if cfg.AttributionNamespaceLabel != "deployment_namespace" {
		t.Errorf("expected namespace label default to be 'deployment_namespace', got %q", cfg.AttributionNamespaceLabel)
	}
	if cfg.AttributionTenantLabel != "tenant_id" {
		t.Errorf("expected tenant label default to be 'tenant_id', got %q", cfg.AttributionTenantLabel)
	}
	if cfg.AttributionModelLabel != "serving_model" {
		t.Errorf("expected model label default to be 'serving_model', got %q", cfg.AttributionModelLabel)
	}
	if cfg.AttributionIdentitySentinel != "unattributed" {
		t.Errorf("expected identity sentinel default to be 'unattributed', got %q", cfg.AttributionIdentitySentinel)
	}
	if cfg.MaxAttributionStep != 5*time.Minute {
		t.Errorf("expected max attribution step default to be 5m, got %s", cfg.MaxAttributionStep)
	}
	if cfg.AttributionIdleWorkloadID != "" {
		t.Errorf("expected idle workload ID default to be empty, got %q", cfg.AttributionIdleWorkloadID)
	}
}

func TestEnv_AttributionStepAndIdleOwner_FromEnv(t *testing.T) {
	// 90s is finer than the default 300s allocation resolution, so
	// DefaultConfig snaps it up to 300s: sub-step boundaries must land on
	// resolution buckets or the per-sub-window allocation costs stop being
	// additive (see snapMaxAttributionStep).
	t.Setenv("INFERENCE_COST_MAX_STEP", "90s")
	t.Setenv("INFERENCE_ATTRIBUTION_IDLE_WORKLOAD_ID", "keepalive")

	cfg := DefaultConfig()
	if cfg.MaxAttributionStep != 300*time.Second {
		t.Errorf("expected max attribution step snapped to 300s, got %s", cfg.MaxAttributionStep)
	}
	if cfg.AttributionIdleWorkloadID != "keepalive" {
		t.Errorf("expected idle workload ID 'keepalive', got %q", cfg.AttributionIdleWorkloadID)
	}

	// A configured step that is already a whole multiple of the resolution
	// passes through unchanged.
	t.Setenv("INFERENCE_COST_MAX_STEP", "10m")
	if cfg := DefaultConfig(); cfg.MaxAttributionStep != 10*time.Minute {
		t.Errorf("expected max attribution step 10m unchanged, got %s", cfg.MaxAttributionStep)
	}
}

// TestEnv_ResolutionParsedAsIntegerSeconds verifies that
// PROMETHEUS_QUERY_RESOLUTION_SECONDS is parsed as bare integer seconds,
// exactly as the data source parses it. A duration-string parser silently
// falls back to the 300s default for the documented integer form ("600"),
// which would disagree with the data source's actual 600s buckets and defeat
// the sub-step grid alignment that depends on the resolution.
func TestEnv_ResolutionParsedAsIntegerSeconds(t *testing.T) {
	t.Setenv("PROMETHEUS_QUERY_RESOLUTION_SECONDS", "600")
	t.Setenv("INFERENCE_COST_MAX_STEP", "90s")

	// 90s against a 600s resolution snaps up to 600s, not to the 300s
	// default a duration-parser fallback would produce.
	if cfg := DefaultConfig(); cfg.MaxAttributionStep != 600*time.Second {
		t.Errorf("expected max attribution step snapped to 600s, got %s "+
			"(the resolution was probably parsed as a duration string)", cfg.MaxAttributionStep)
	}
}

func TestEnv_TwoProducerMappings_MergedAndScoped(t *testing.T) {
	tempDir := t.TempDir()
	configPath := filepath.Join(tempDir, "attribution.yaml")
	configYAML := "producers:\n" +
		"  - name: litellm-gateway\n" +
		"    inputTokensSeries: litellm_in\n" +
		"    outputTokensSeries: litellm_out\n" +
		"    tenantLabel: team_alias\n" +
		"    workloadLabel: \"\"\n" +
		"    modelLabel: model\n" +
		"    namespaceLabel: deployment_namespace\n" +
		"    scope:\n" +
		"      servingModels:\n" +
		"        - gemma-4-31B\n" +
		"  - name: llm-d-coordinator\n" +
		"    inputTokensSeries: llmd_in\n" +
		"    outputTokensSeries: llmd_out\n" +
		"    tenantLabel: tenant_id\n" +
		"    workloadLabel: workload_id\n" +
		"    modelLabel: model_name\n" +
		"    namespaceLabel: namespace\n" +
		"    scope:\n" +
		"      servingModels:\n" +
		"        - llama-3-70b\n"

	if err := os.WriteFile(configPath, []byte(configYAML), 0644); err != nil {
		t.Fatalf("writing config: %v", err)
	}

	cfg := baseConfig()
	cfg.AttributionEnabled = true
	cfg.AttributionConfigPath = configPath

	c := &Collector{config: cfg}

	mcGemma := makeTestModelCost("gemma-4-31B", "llm-prod", 500000, 500000, 10.0, 5.0, 10.0, 10.0, 5.0, 5.0)
	mcLlama := makeTestModelCost("llama-3-70b", "llm-prod", 1000000, 1000000, 20.0, 10.0, 10.0, 10.0, 5.0, 5.0)

	// One tenant ("acme-corp") is served on both gemma (via litellm-gateway) and llama (via coordinator)
	// Also litellm-gateway emits a llama-3-70b row which should be dropped by scope
	dimTokens := &source.InferenceDimensionResult{
		Values: map[source.InferenceDimensionKey]*source.InferenceDimensionTokens{
			{
				Producer:     "litellm-gateway",
				TenantID:     "acme-corp",
				ServingModel: "gemma-4-31B",
				Namespace:    "llm-prod",
			}: {
				PromptTokens:     200000,
				CompletionTokens: 200000,
			},
			{
				Producer:     "litellm-gateway",
				TenantID:     "acme-corp",
				ServingModel: "llama-3-70b", // Out of scope for litellm-gateway
				Namespace:    "llm-prod",
			}: {
				PromptTokens:     999999,
				CompletionTokens: 999999,
			},
			{
				Producer:     "llm-d-coordinator",
				TenantID:     "acme-corp",
				WorkloadID:   "w1",
				ServingModel: "llama-3-70b",
				Namespace:    "llm-prod",
			}: {
				PromptTokens:     400000,
				CompletionTokens: 400000,
			},
		},
	}

	results, _ := c.BuildDimensionCosts([]*InferenceCost{mcGemma, mcLlama}, dimTokens)

	var acmeGemma, acmeLlama *InferenceCost
	for _, r := range results {
		if r.Properties.TenantID == "acme-corp" {
			if r.Properties.ModelName == "gemma-4-31B" {
				acmeGemma = r
			} else if r.Properties.ModelName == "llama-3-70b" {
				acmeLlama = r
			}
		}
	}

	if acmeGemma == nil || acmeLlama == nil {
		t.Fatalf("expected acme-corp rows for both models: gemma=%v llama=%v", acmeGemma, acmeLlama)
	}

	// Gemma: 200k in, 200k out
	if acmeGemma.PromptTokens != 200000 || acmeGemma.GenerationTokens != 200000 {
		t.Errorf("acmeGemma tokens want 200k, got prompt=%f gen=%f", acmeGemma.PromptTokens, acmeGemma.GenerationTokens)
	}

	// Llama: 400k in, 400k out (out of scope row from gateway was dropped)
	if acmeLlama.PromptTokens != 400000 || acmeLlama.GenerationTokens != 400000 {
		t.Errorf("acmeLlama tokens want 400k (scoped to coordinator), got prompt=%f gen=%f", acmeLlama.PromptTokens, acmeLlama.GenerationTokens)
	}
}

// TestSnapMaxAttributionStep verifies that a configured sub-step maximum is
// rounded up to a whole multiple of the allocation resolution: sub-step
// boundaries must land on resolution buckets or the per-sub-window allocation
// costs stop being additive (the allocation layer drops the trailing partial
// bucket of every window, undercharging even continuously running pods).
// Non-positive inputs pass through to the existing default handling.
func TestSnapMaxAttributionStep(t *testing.T) {
	cases := []struct {
		name       string
		step       time.Duration
		resolution time.Duration
		want       time.Duration
	}{
		{"default matches default resolution", 5 * time.Minute, 300 * time.Second, 5 * time.Minute},
		{"finer than resolution snaps up to it", 90 * time.Second, 300 * time.Second, 300 * time.Second},
		{"unaligned larger rounds up", 7 * time.Minute, 5 * time.Minute, 10 * time.Minute},
		{"already a multiple is unchanged", 10 * time.Minute, 5 * time.Minute, 10 * time.Minute},
		{"exactly the resolution is unchanged", 300 * time.Second, 300 * time.Second, 300 * time.Second},
		{"non-positive step passes through", 0, 5 * time.Minute, 0},
		{"non-positive resolution passes through", 90 * time.Second, 0, 90 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := snapMaxAttributionStep(tc.step, tc.resolution); got != tc.want {
				t.Errorf("snapMaxAttributionStep(%s, %s) = %s, want %s",
					tc.step, tc.resolution, got, tc.want)
			}
		})
	}
}

// TestSnappedMaxAttributionStep_DefaultBeforeSnap pins the default handling:
// an unset (or non-positive) INFERENCE_COST_MAX_STEP is replaced by the 5m
// default BEFORE snapping, so a coarse allocation resolution gets snapped
// sub-steps instead of the raw 5m cutting across its buckets.
func TestSnappedMaxAttributionStep_DefaultBeforeSnap(t *testing.T) {
	// resolution 10m, no max step configured: the default 5m must snap to 10m
	t.Setenv("PROMETHEUS_QUERY_RESOLUTION_SECONDS", "600")
	t.Setenv("INFERENCE_COST_MAX_STEP", "")
	if got := snappedMaxAttributionStep(); got != 10*time.Minute {
		t.Errorf("unset max step with 10m resolution: snapped step = %v, want 10m", got)
	}

	t.Setenv("INFERENCE_COST_MAX_STEP", "0")
	if got := snappedMaxAttributionStep(); got != 10*time.Minute {
		t.Errorf("zero max step with 10m resolution: snapped step = %v, want 10m", got)
	}

	// an explicit 7m step snaps up to 10m as before
	t.Setenv("INFERENCE_COST_MAX_STEP", "420")
	if got := snappedMaxAttributionStep(); got != 10*time.Minute {
		t.Errorf("7m max step with 10m resolution: snapped step = %v, want 10m", got)
	}

	// a multiple of the resolution passes through unchanged (the value is a
	// Go duration string, not seconds)
	t.Setenv("INFERENCE_COST_MAX_STEP", "20m")
	if got := snappedMaxAttributionStep(); got != 20*time.Minute {
		t.Errorf("20m max step with 10m resolution: snapped step = %v, want 20m", got)
	}
}

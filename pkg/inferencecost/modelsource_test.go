package inferencecost

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/pkg/env"
)

// sanitizedModelLabel is the form of the default model label ("llm-d.ai/model")
// under which AggregateBy looks a pod label up.
const sanitizedModelLabel = "llm_d_ai_model"

// testCluster is the cluster of the test allocations unless a testPod names
// another one.
const testCluster = "cluster-one"

// setLocalCluster makes testCluster the local cluster ID, which is the cluster
// a series without a cluster label is taken to belong to.
func setLocalCluster(t *testing.T) {
	t.Helper()
	t.Setenv(coreenv.ClusterIDEnvVar, testCluster)
}

// testPod describes one pod-level allocation for the model source tests.
type testPod struct {
	cluster   string
	namespace string
	pod       string
	gpuCost   float64
	labels    map[string]string
}

// newPodAllocationSet builds a fresh AllocationSet with one allocation per pod.
// AggregateBy mutates the set it is called on, so every ComputeAllocation call
// needs its own.
func newPodAllocationSet(pods []testPod) *opencost.AllocationSet {
	end := time.Now().UTC().Truncate(time.Minute)
	start := end.Add(-5 * time.Minute)
	as := opencost.NewAllocationSet(start, end)
	for _, p := range pods {
		cluster := p.cluster
		if cluster == "" {
			cluster = testCluster
		}
		var labels opencost.AllocationLabels
		if p.labels != nil {
			labels = opencost.AllocationLabels{}
			for k, v := range p.labels {
				labels[k] = v
			}
		}
		as.Set(&opencost.Allocation{
			Name:    fmt.Sprintf("%s/node-1/%s/%s/server", cluster, p.namespace, p.pod),
			Start:   start,
			End:     end,
			GPUCost: p.gpuCost,
			Properties: &opencost.AllocationProperties{
				Cluster:   cluster,
				Node:      "node-1",
				Namespace: p.namespace,
				Pod:       p.pod,
				Container: "server",
				Labels:    labels,
			},
		})
	}
	return as
}

// freshSetQuerier returns a newly built AllocationSet on every call.
type freshSetQuerier struct {
	pods []testPod
}

func (q *freshSetQuerier) ComputeAllocation(start, end time.Time) (*opencost.AllocationSet, error) {
	return newPodAllocationSet(q.pods), nil
}

// failingPodModelsQuerier fails the aibom_pod_info query the way a data source
// that cannot serve the series does.
type failingPodModelsQuerier struct {
	*source.MockMetricsQuerier
}

func (q *failingPodModelsQuerier) QueryInferencePodModels(start, end time.Time) *source.Future[source.InferencePodModelResult] {
	ch := make(source.QueryResultsChan, 1)
	ch <- &source.QueryResults{
		Query: source.QueryInferencePodModels,
		Error: fmt.Errorf("inference metrics not supported by collector source"),
	}
	return source.NewFuture(source.DecodeInferencePodModelResult, ch)
}

func podModelsQuerier(series []*source.InferencePodModelResult) *source.MockMetricsQuerier {
	mock := source.NewMockMetricsQuerier()
	if series != nil {
		mock.SetOverride(source.QueryInferencePodModels, series)
	}
	return mock
}

// allocationCostsByKey runs queryAllocationCosts and returns the allocation
// cost per model:namespace key.
func allocationCostsByKey(t *testing.T, cfg *Config, pods []testPod, metricsQuerier source.MetricsQuerier) map[string]float64 {
	t.Helper()

	c, err := NewCollector(cfg, &freshSetQuerier{pods: pods}, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	end := time.Now()
	results, err := c.queryAllocationCosts(context.Background(), end.Add(-5*time.Minute), end)
	if err != nil {
		t.Fatalf("queryAllocationCosts: %v", err)
	}

	costs := make(map[string]float64, len(results))
	for key, result := range results {
		costs[key] = result.allocationTotalCost
	}
	return costs
}

func assertCosts(t *testing.T, got, want map[string]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d model keys %v, want %d %v", len(got), got, len(want), want)
	}
	for key, wantCost := range want {
		gotCost, ok := got[key]
		if !ok {
			t.Errorf("missing model key %q in %v", key, got)
			continue
		}
		if math.Abs(gotCost-wantCost) > 1e-9 {
			t.Errorf("cost for %q = %v, want %v", key, gotCost, wantCost)
		}
	}
}

func TestParseModelSource(t *testing.T) {
	tests := []struct {
		raw  string
		want string
	}{
		{raw: "", want: ModelSourceLabel},
		{raw: "label", want: ModelSourceLabel},
		{raw: "k8s-aibom", want: ModelSourceK8sAIBOM},
		{raw: " K8s-AIBOM ", want: ModelSourceK8sAIBOM},
		{raw: "LABEL", want: ModelSourceLabel},
		// Unknown values fall back to the label source (with a warning).
		{raw: "aibom", want: ModelSourceLabel},
		{raw: "prometheus", want: ModelSourceLabel},
	}
	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			if got := parseModelSource(tc.raw); got != tc.want {
				t.Errorf("parseModelSource(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestDefaultConfig_ModelSource(t *testing.T) {
	t.Run("unset defaults to label", func(t *testing.T) {
		if got := DefaultConfig().ModelSource; got != ModelSourceLabel {
			t.Errorf("ModelSource = %q, want %q", got, ModelSourceLabel)
		}
	})
	t.Run("k8s-aibom", func(t *testing.T) {
		t.Setenv(env.InferenceModelSourceEnvVar, "k8s-aibom")
		if got := DefaultConfig().ModelSource; got != ModelSourceK8sAIBOM {
			t.Errorf("ModelSource = %q, want %q", got, ModelSourceK8sAIBOM)
		}
	})
	t.Run("invalid value falls back to label", func(t *testing.T) {
		t.Setenv(env.InferenceModelSourceEnvVar, "not-a-source")
		if got := DefaultConfig().ModelSource; got != ModelSourceLabel {
			t.Errorf("ModelSource = %q, want %q", got, ModelSourceLabel)
		}
	})
}

func TestCollector_QueryPodModels(t *testing.T) {
	setLocalCluster(t)
	end := time.Now()
	start := end.Add(-5 * time.Minute)

	series := []*source.InferencePodModelResult{
		// served_model set: it is what vLLM reports as model_name.
		{Namespace: "llm", Pod: "aliased-0", Model: "meta-llama/Llama-3.1-8B-Instruct", ServedModel: "llama-3"},
		// served_model empty: the declared identity is the model name.
		{Namespace: "llm", Pod: "plain-0", Model: "google/gemma-3-4b-it"},
		// Same pod name in another namespace is a different pod.
		{Namespace: "other", Pod: "plain-0", Model: "mistral-7b"},
		// A repeated series with the same model name is not a conflict.
		{Namespace: "llm", Pod: "repeat-0", Model: "org/a", ServedModel: "a"},
		{Namespace: "llm", Pod: "repeat-0", Model: "mirror/a", ServedModel: "a"},
		// A pod that serves two models is left to the label.
		{Namespace: "llm", Pod: "multi-0", Model: "model-a"},
		{Namespace: "llm", Pod: "multi-0", Model: "model-b"},
		{Namespace: "llm", Pod: "multi-0", Model: "model-a"},
		// A workload with no attributed model has an empty identity.
		{Namespace: "llm", Pod: "unknown-0"},
		// A series with a cluster label keeps its cluster.
		{Cluster: "cluster-two", Namespace: "llm", Pod: "plain-0", Model: "other/model"},
		// Incomplete series are ignored.
		{Namespace: "", Pod: "no-namespace", Model: "model-a"},
		{Namespace: "llm", Pod: "", Model: "model-a"},
	}

	t.Run("label source does not use the series", func(t *testing.T) {
		cfg := baseConfig()
		c := &Collector{config: cfg, metricsQuerier: podModelsQuerier(series)}
		if got := c.queryPodModels(start, end); got != nil {
			t.Errorf("expected nil pod models for the label source, got %v", got)
		}
	})

	t.Run("k8s-aibom source builds the pod to model map", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		c := &Collector{config: cfg, metricsQuerier: podModelsQuerier(series)}

		got := c.queryPodModels(start, end)
		want := map[string]string{
			// No cluster label on the series: the local cluster.
			"cluster-one/llm/aliased-0": "llama-3",
			"cluster-one/llm/plain-0":   "google/gemma-3-4b-it",
			"cluster-one/other/plain-0": "mistral-7b",
			"cluster-one/llm/repeat-0":  "a",
			"cluster-two/llm/plain-0":   "other/model",
		}
		if len(got) != len(want) {
			t.Fatalf("pod models = %v, want %v", got, want)
		}
		for key, wantModel := range want {
			if got[key] != wantModel {
				t.Errorf("pod models[%q] = %q, want %q", key, got[key], wantModel)
			}
		}
	})

	t.Run("series absent yields no pod models", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		c := &Collector{config: cfg, metricsQuerier: podModelsQuerier(nil)}
		if got := c.queryPodModels(start, end); len(got) != 0 {
			t.Errorf("expected no pod models, got %v", got)
		}
	})

	t.Run("query failure yields no pod models", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		c := &Collector{config: cfg, metricsQuerier: &failingPodModelsQuerier{source.NewMockMetricsQuerier()}}
		if got := c.queryPodModels(start, end); got != nil {
			t.Errorf("expected nil pod models on query failure, got %v", got)
		}
	})
}

func TestApplyPodModels_DoesNotModifySharedLabels(t *testing.T) {
	original := opencost.AllocationLabels{sanitizedModelLabel: "from-label", "app": "vllm"}
	as := newPodAllocationSet(nil)
	alloc := &opencost.Allocation{
		Name: "cluster-one/node-1/llm/pod-0/server",
		Properties: &opencost.AllocationProperties{
			Namespace: "llm",
			Pod:       "pod-0",
			Labels:    original,
		},
	}
	as.Set(alloc)

	applyPodModels(as, map[string]string{"/llm/pod-0": "org/from-series"}, "llm-d.ai/model")

	if got := alloc.Properties.Labels[sanitizedModelLabel]; got != "org/from-series" {
		t.Errorf("model label on the allocation = %q, want %q", got, "org/from-series")
	}
	if got := alloc.Properties.Labels["app"]; got != "vllm" {
		t.Errorf("other labels must be kept, app = %q", got)
	}
	if got := original[sanitizedModelLabel]; got != "from-label" {
		t.Errorf("the original label map was modified: model label = %q", got)
	}
}

// TestCollector_QueryAllocationCosts_ModelSource runs the real AggregateBy
// grouping for both model sources.
func TestCollector_QueryAllocationCosts_ModelSource(t *testing.T) {
	setLocalCluster(t)
	labelled := func(model string) map[string]string {
		return map[string]string{sanitizedModelLabel: model}
	}

	// Two labelled pods, as an existing label-based deployment has them.
	labelledPods := []testPod{
		{namespace: "llm", pod: "llama-0", gpuCost: 4, labels: labelled("llama-3")},
		{namespace: "llm", pod: "gemma-0", gpuCost: 2, labels: labelled("gemma-3")},
	}
	labelledWant := map[string]float64{"llama-3:llm": 4, "gemma-3:llm": 2}

	t.Run("label source ignores the series", func(t *testing.T) {
		cfg := baseConfig()
		got := allocationCostsByKey(t, cfg, labelledPods, podModelsQuerier([]*source.InferencePodModelResult{
			{Namespace: "llm", Pod: "llama-0", Model: "org/something-else"},
		}))
		assertCosts(t, got, labelledWant)
	})

	t.Run("k8s-aibom source without the series equals the label source", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, labelledPods, podModelsQuerier(nil))
		assertCosts(t, got, labelledWant)
	})

	t.Run("k8s-aibom source with a failing query equals the label source", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, labelledPods, &failingPodModelsQuerier{source.NewMockMetricsQuerier()})
		assertCosts(t, got, labelledWant)
	})

	t.Run("k8s-aibom source names unlabelled pods from the series", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		pods := []testPod{
			// No model label at all; other labels are present.
			{namespace: "llm", pod: "aliased-0", gpuCost: 4, labels: map[string]string{"app": "vllm"}},
			{namespace: "llm", pod: "aliased-1", gpuCost: 4, labels: map[string]string{"app": "vllm"}},
			// No labels; the model name contains a slash.
			{namespace: "llm", pod: "plain-0", gpuCost: 2},
		}
		series := []*source.InferencePodModelResult{
			{Namespace: "llm", Pod: "aliased-0", Model: "meta-llama/Llama-3.1-8B-Instruct", ServedModel: "llama-3"},
			{Namespace: "llm", Pod: "aliased-1", Model: "meta-llama/Llama-3.1-8B-Instruct", ServedModel: "llama-3"},
			{Namespace: "llm", Pod: "plain-0", Model: "google/gemma-3-4b-it"},
		}
		got := allocationCostsByKey(t, cfg, pods, podModelsQuerier(series))
		assertCosts(t, got, map[string]float64{
			"llama-3:llm":              8,
			"google/gemma-3-4b-it:llm": 2,
		})
	})

	t.Run("mixed cluster: series where present, label elsewhere", func(t *testing.T) {
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		pods := []testPod{
			// Series only.
			{namespace: "llm", pod: "plain-0", gpuCost: 2},
			// Label only.
			{namespace: "llm", pod: "llama-0", gpuCost: 4, labels: labelled("llama-3")},
			// Both: the series wins.
			{namespace: "llm", pod: "both-0", gpuCost: 1, labels: labelled("short-alias")},
			// Two models in the series: falls back to the label.
			{namespace: "llm", pod: "multi-0", gpuCost: 3, labels: labelled("llama-3")},
			// Neither: not attributed to any model, as with the label source.
			{namespace: "llm", pod: "unrelated-0", gpuCost: 10},
		}
		series := []*source.InferencePodModelResult{
			{Namespace: "llm", Pod: "plain-0", Model: "google/gemma-3-4b-it"},
			{Namespace: "llm", Pod: "both-0", Model: "org/full-name"},
			{Namespace: "llm", Pod: "multi-0", Model: "model-a"},
			{Namespace: "llm", Pod: "multi-0", Model: "model-b"},
		}
		got := allocationCostsByKey(t, cfg, pods, podModelsQuerier(series))
		assertCosts(t, got, map[string]float64{
			"google/gemma-3-4b-it:llm": 2,
			"llama-3:llm":              7,
			"org/full-name:llm":        1,
		})
	})

	t.Run("shared infra pods stay shared", func(t *testing.T) {
		pods := []testPod{
			{namespace: "llm", pod: "llama-0", gpuCost: 3, labels: labelled("llama-3")},
			{namespace: "llm", pod: "gemma-0", gpuCost: 1, labels: labelled("gemma-3")},
			{namespace: "llm", pod: "epp-0", gpuCost: 4, labels: map[string]string{"llm_d_ai_inference_shared": "true"}},
		}

		labelCfg := baseConfig()
		want := allocationCostsByKey(t, labelCfg, pods, podModelsQuerier(nil))
		if len(want) != 2 {
			t.Fatalf("expected the shared pod to be distributed over 2 models, got %v", want)
		}

		// Even a series naming the shared pod does not turn it into a model.
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, pods, podModelsQuerier([]*source.InferencePodModelResult{
			{Namespace: "llm", Pod: "llama-0", Model: "llama-3"},
			{Namespace: "llm", Pod: "epp-0", Model: "not-a-model"},
		}))
		assertCosts(t, got, want)
	})
}

// TestCollector_CollectMetrics_K8sAIBOMSource checks that allocation cost
// named from the series joins the vLLM token metrics on model_name.
func TestCollector_CollectMetrics_K8sAIBOMSource(t *testing.T) {
	setLocalCluster(t)
	cfg := baseConfig()
	cfg.ModelSource = ModelSourceK8sAIBOM

	pods := []testPod{
		{namespace: "llm", pod: "plain-0", gpuCost: 2},
		{namespace: "llm", pod: "llama-0", gpuCost: 4, labels: map[string]string{sanitizedModelLabel: "llama-3"}},
	}
	metricsQuerier := newMockMetricsQuerierWithInferenceMetrics(
		map[string]float64{"google/gemma-3-4b-it:llm": 1000, "llama-3:llm": 500},
		map[string]float64{"google/gemma-3-4b-it:llm": 200, "llama-3:llm": 100},
		nil, nil, nil, nil,
	)
	metricsQuerier.SetOverride(source.QueryInferencePodModels, []*source.InferencePodModelResult{
		{Namespace: "llm", Pod: "plain-0", Model: "google/gemma-3-4b-it"},
	})

	c, err := NewCollector(cfg, &freshSetQuerier{pods: pods}, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	end := time.Now()
	results, err := c.CollectMetrics(context.Background(), end.Add(-5*time.Minute), end)
	if err != nil {
		t.Fatalf("CollectMetrics: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 models, got %d", len(results))
	}

	want := map[string]struct {
		cost   float64
		tokens float64
	}{
		"google/gemma-3-4b-it": {cost: 2, tokens: 1200},
		"llama-3":              {cost: 4, tokens: 600},
	}
	for _, ic := range results {
		w, ok := want[ic.Properties.ModelName]
		if !ok {
			t.Errorf("unexpected model %q", ic.Properties.ModelName)
			continue
		}
		if ic.Properties.Namespace != "llm" {
			t.Errorf("%s: namespace = %q, want llm", ic.Properties.ModelName, ic.Properties.Namespace)
		}
		if math.Abs(ic.AllocationTotalCost-w.cost) > 1e-9 {
			t.Errorf("%s: AllocationTotalCost = %v, want %v", ic.Properties.ModelName, ic.AllocationTotalCost, w.cost)
		}
		if ic.TotalTokens != w.tokens {
			t.Errorf("%s: TotalTokens = %v, want %v", ic.Properties.ModelName, ic.TotalTokens, w.tokens)
		}
	}
}

// TestCollector_QueryAllocationCosts_Clusters covers the cluster part of the
// pod lookup.
func TestCollector_QueryAllocationCosts_Clusters(t *testing.T) {
	// The same namespace and pod name in two clusters, neither labelled.
	pods := []testPod{
		{cluster: "cluster-one", namespace: "llm", pod: "vllm-0", gpuCost: 4},
		{cluster: "cluster-two", namespace: "llm", pod: "vllm-0", gpuCost: 2},
	}

	t.Run("single cluster, series without a cluster label", func(t *testing.T) {
		setLocalCluster(t)
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, pods[:1], podModelsQuerier([]*source.InferencePodModelResult{
			{Namespace: "llm", Pod: "vllm-0", Model: "org/model-a"},
		}))
		assertCosts(t, got, map[string]float64{"org/model-a:llm": 4})
	})

	t.Run("two clusters, only one exports the series", func(t *testing.T) {
		setLocalCluster(t)
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, pods, podModelsQuerier([]*source.InferencePodModelResult{
			{Cluster: "cluster-two", Namespace: "llm", Pod: "vllm-0", Model: "org/model-b"},
		}))
		// The pod in cluster-one has neither series nor label and is not
		// attributed; it must not take the model of its namesake.
		assertCosts(t, got, map[string]float64{"org/model-b:llm": 2})
	})

	t.Run("two clusters, each with its own model", func(t *testing.T) {
		setLocalCluster(t)
		cfg := baseConfig()
		cfg.ModelSource = ModelSourceK8sAIBOM
		got := allocationCostsByKey(t, cfg, pods, podModelsQuerier([]*source.InferencePodModelResult{
			{Cluster: "cluster-one", Namespace: "llm", Pod: "vllm-0", Model: "org/model-a"},
			{Cluster: "cluster-two", Namespace: "llm", Pod: "vllm-0", Model: "org/model-b"},
		}))
		if len(got) != 2 {
			t.Fatalf("expected one key per model, got %v", got)
		}
		var total float64
		for _, cost := range got {
			total += cost
		}
		if math.Abs(total-6) > 1e-9 {
			t.Errorf("total cost = %v, want 6", total)
		}
	})
}

// TestApplyPodModels_PodUIDSuffix checks that a pod named "<pod name> <uid>",
// as the allocation layer names it with pod UID ingestion, is looked up by its
// name and keeps its property.
func TestApplyPodModels_PodUIDSuffix(t *testing.T) {
	const podWithUID = "vllm-0 0f9e3c1a-8c7b-4d7e-9a53-2f1f6f0c9d11"

	as := newPodAllocationSet(nil)
	alloc := &opencost.Allocation{
		Name: "cluster-one/node-1/llm/" + podWithUID + "/server",
		Properties: &opencost.AllocationProperties{
			Cluster:   "cluster-one",
			Namespace: "llm",
			Pod:       podWithUID,
		},
	}
	as.Set(alloc)

	applyPodModels(as, map[string]string{podModelKey("cluster-one", "llm", "vllm-0"): "org/model-a"}, "llm-d.ai/model")

	if got := alloc.Properties.Labels[sanitizedModelLabel]; got != "org/model-a" {
		t.Errorf("model label on the allocation = %q, want %q", got, "org/model-a")
	}
	if alloc.Properties.Pod != podWithUID {
		t.Errorf("pod property was changed to %q", alloc.Properties.Pod)
	}
}

// TestReconcileKeys_SameShortNameTwoVendors covers two allocation keys that
// reduce to the same short model name in one namespace. Metric keys that equal
// an allocation key stay where they are, and a key that matches neither is not
// folded into either of them. Repeated, because the maps are walked in random
// order and a wrong result would only show for some orders.
func TestReconcileKeys_SameShortNameTwoVendors(t *testing.T) {
	allocCosts := map[string]*allocationResult{
		"vendor-a/shared:llm": {allocationTotalCost: 4, namespace: "llm"},
		"vendor-b/shared:llm": {allocationTotalCost: 2, namespace: "llm"},
	}

	for i := 0; i < 200; i++ {
		tokens := map[string]float64{
			"vendor-a/shared:llm": 100,
			"vendor-b/shared:llm": 20,
			// Same short name, matches no allocation key: ambiguous.
			"vendor-c/shared:llm": 3,
		}
		out, remapped := reconcileTokenKeys(tokens, allocCosts)
		if len(remapped) != 0 {
			t.Fatalf("run %d: no key may be remapped, got %v", i, remapped)
		}
		for key, want := range tokens {
			if got, ok := out[key]; !ok || !floatEq(got, want) {
				t.Fatalf("run %d: out[%q] = %v (ok=%v), want %v", i, key, got, ok, want)
			}
		}
		if len(out) != len(tokens) {
			t.Fatalf("run %d: got %d keys %v, want %d", i, len(out), out, len(tokens))
		}

		on, off := &cacheConfig{prefixCachingEnabled: true}, &cacheConfig{}
		configs := map[string]*cacheConfig{
			"vendor-a/shared:llm": on,
			"vendor-b/shared:llm": off,
			"vendor-c/shared:llm": on,
		}
		outConfigs, remappedConfigs := reconcileCacheConfigKeys(configs, allocCosts)
		if len(remappedConfigs) != 0 {
			t.Fatalf("run %d: no cache config key may be remapped, got %v", i, remappedConfigs)
		}
		for key, want := range configs {
			if outConfigs[key] != want {
				t.Fatalf("run %d: cache config for %q was replaced", i, key)
			}
		}
	}
}

// TestReconcileKeys_ShortNameRemapStillApplies checks the cases the ambiguity
// rule must not change: a single fully-qualified allocation key, and a
// short-form allocation key next to fully-qualified ones.
func TestReconcileKeys_ShortNameRemapStillApplies(t *testing.T) {
	t.Run("one allocation key for the short name", func(t *testing.T) {
		allocCosts := map[string]*allocationResult{
			"vendor-a/shared:llm": {namespace: "llm"},
		}
		out, remapped := reconcileTokenKeys(map[string]float64{
			"vendor-a/shared:llm": 100,
			"shared:llm":          5,
		}, allocCosts)
		if got := out["vendor-a/shared:llm"]; !floatEq(got, 105) {
			t.Errorf("vendor-a/shared:llm = %v, want 105", got)
		}
		if _, ok := remapped["shared:llm"]; !ok || len(remapped) != 1 {
			t.Errorf("only shared:llm should be remapped, got %v", remapped)
		}
	})

	t.Run("short-form allocation key wins over two vendors", func(t *testing.T) {
		allocCosts := map[string]*allocationResult{
			"shared:llm":          {namespace: "llm"},
			"vendor-a/shared:llm": {namespace: "llm"},
			"vendor-b/shared:llm": {namespace: "llm"},
		}
		for i := 0; i < 200; i++ {
			out, remapped := reconcileTokenKeys(map[string]float64{
				"shared:llm":          1,
				"vendor-c/shared:llm": 10,
			}, allocCosts)
			if got := out["shared:llm"]; !floatEq(got, 11) {
				t.Fatalf("run %d: shared:llm = %v, want 11", i, got)
			}
			if _, ok := remapped["vendor-c/shared:llm"]; !ok || len(remapped) != 1 {
				t.Fatalf("run %d: only vendor-c/shared:llm should be remapped, got %v", i, remapped)
			}
		}
	})

	t.Run("cache config under the allocation key takes precedence", func(t *testing.T) {
		allocCosts := map[string]*allocationResult{
			"shared:llm": {namespace: "llm"},
		}
		own, other := &cacheConfig{prefixCachingEnabled: true}, &cacheConfig{}
		for i := 0; i < 200; i++ {
			out, _ := reconcileCacheConfigKeys(map[string]*cacheConfig{
				"shared:llm":          own,
				"vendor-a/shared:llm": other,
			}, allocCosts)
			if out["shared:llm"] != own || len(out) != 1 {
				t.Fatalf("run %d: expected only the allocation key's own config, got %v", i, out)
			}
		}
	})
}

// shortAndQualifiedInputs returns allocation costs and metrics for two
// allocation-backed model names in one namespace, "shared" and
// "vendor-a/shared", each with its own cost, tokens and cache config.
func shortAndQualifiedInputs() (map[string]*allocationResult, map[string]float64, map[string]float64, map[string]*cacheConfig) {
	allocCosts := map[string]*allocationResult{
		"shared:llm":          {allocationTotalCost: 4, usageTotalCost: 3, namespace: "llm"},
		"vendor-a/shared:llm": {allocationTotalCost: 2, usageTotalCost: 1, namespace: "llm"},
	}
	promptTokens := map[string]float64{"shared:llm": 100, "vendor-a/shared:llm": 20}
	generationTokens := map[string]float64{"shared:llm": 10, "vendor-a/shared:llm": 2}
	cacheConfigs := map[string]*cacheConfig{
		"shared:llm":          {prefixCachingEnabled: true},
		"vendor-a/shared:llm": {prefixCachingEnabled: false},
	}
	return allocCosts, promptTokens, generationTokens, cacheConfigs
}

// TestCollector_CombineMetrics_ShortAndQualifiedModels_K8sAIBOM checks that
// with the k8s-aibom model source "shared" and "vendor-a/shared" stay two
// models: neither allocation cost is dropped and their tokens are not merged.
func TestCollector_CombineMetrics_ShortAndQualifiedModels_K8sAIBOM(t *testing.T) {
	cfg := baseConfig()
	cfg.ModelSource = ModelSourceK8sAIBOM
	c := &Collector{config: cfg}
	now := time.Now()

	allocCosts, promptTokens, generationTokens, cacheConfigs := shortAndQualifiedInputs()
	results := c.combineMetrics(allocCosts, promptTokens, generationTokens,
		map[string]float64{}, map[string]float64{}, map[string]float64{}, cacheConfigs, now.Add(-time.Hour), now)

	if len(results) != 2 {
		t.Fatalf("expected 2 models, got %d", len(results))
	}
	want := map[string]struct {
		alloc, usage, prompt, generation float64
		prefixCaching                    bool
	}{
		"shared":          {alloc: 4, usage: 3, prompt: 100, generation: 10, prefixCaching: true},
		"vendor-a/shared": {alloc: 2, usage: 1, prompt: 20, generation: 2, prefixCaching: false},
	}
	seen := make(map[string]bool)
	for _, ic := range results {
		name := ic.Properties.ModelName
		w, ok := want[name]
		if !ok {
			t.Errorf("unexpected model %q", name)
			continue
		}
		seen[name] = true
		if ic.Properties.Namespace != "llm" {
			t.Errorf("%s: namespace = %q, want llm", name, ic.Properties.Namespace)
		}
		if !floatEq(ic.AllocationTotalCost, w.alloc) {
			t.Errorf("%s: AllocationTotalCost = %v, want %v", name, ic.AllocationTotalCost, w.alloc)
		}
		if !floatEq(ic.UsageTotalCost, w.usage) {
			t.Errorf("%s: UsageTotalCost = %v, want %v", name, ic.UsageTotalCost, w.usage)
		}
		if !floatEq(ic.PromptTokens, w.prompt) {
			t.Errorf("%s: PromptTokens = %v, want %v", name, ic.PromptTokens, w.prompt)
		}
		if !floatEq(ic.GenerationTokens, w.generation) {
			t.Errorf("%s: GenerationTokens = %v, want %v", name, ic.GenerationTokens, w.generation)
		}
		if !ic.CacheConfigKnown || ic.PrefixCachingEnabled != w.prefixCaching {
			t.Errorf("%s: cache config known=%v enabled=%v, want known with enabled=%v",
				name, ic.CacheConfigKnown, ic.PrefixCachingEnabled, w.prefixCaching)
		}
	}
	if len(seen) != 2 {
		t.Errorf("expected both models, saw %v", seen)
	}
}

// TestCollector_CombineMetrics_ShortAndQualifiedModels_Label checks that the
// pod label source is unchanged for the same input: the fully-qualified name
// folds into the short one, as
// TestReconcileTokenKeys_PrefersShortAllocationKeyWhenBothFormsExist pins.
func TestCollector_CombineMetrics_ShortAndQualifiedModels_Label(t *testing.T) {
	for _, modelSource := range []string{"", ModelSourceLabel} {
		t.Run("source="+modelSource, func(t *testing.T) {
			cfg := baseConfig()
			cfg.ModelSource = modelSource
			c := &Collector{config: cfg}
			now := time.Now()

			allocCosts, promptTokens, generationTokens, cacheConfigs := shortAndQualifiedInputs()
			results := c.combineMetrics(allocCosts, promptTokens, generationTokens,
				map[string]float64{}, map[string]float64{}, map[string]float64{}, cacheConfigs, now.Add(-time.Hour), now)

			if len(results) != 1 {
				t.Fatalf("expected the two names to fold into 1 model, got %d", len(results))
			}
			ic := results[0]
			if ic.Properties.ModelName != "shared" {
				t.Errorf("model = %q, want shared", ic.Properties.ModelName)
			}
			if !floatEq(ic.AllocationTotalCost, 4) {
				t.Errorf("AllocationTotalCost = %v, want 4", ic.AllocationTotalCost)
			}
			if !floatEq(ic.PromptTokens, 120) {
				t.Errorf("PromptTokens = %v, want 120", ic.PromptTokens)
			}
			if !floatEq(ic.GenerationTokens, 12) {
				t.Errorf("GenerationTokens = %v, want 12", ic.GenerationTokens)
			}
			if !ic.CacheConfigKnown || !ic.PrefixCachingEnabled {
				t.Errorf("cache config known=%v enabled=%v, want the short name's own config",
					ic.CacheConfigKnown, ic.PrefixCachingEnabled)
			}
		})
	}
}

// TestReconcileKeys_KeepExact covers the two reconcile variants directly.
func TestReconcileKeys_KeepExact(t *testing.T) {
	allocCosts := map[string]*allocationResult{
		"shared:llm":          {namespace: "llm"},
		"vendor-a/shared:llm": {namespace: "llm"},
	}
	tokens := func() map[string]float64 {
		return map[string]float64{"shared:llm": 100, "vendor-a/shared:llm": 20, "vendor-b/shared:llm": 3}
	}

	t.Run("exact matches kept, other names still fold into the short form", func(t *testing.T) {
		out, remapped := reconcileTokenKeysWith(tokens(), allocCosts, true)
		if !floatEq(out["shared:llm"], 103) || !floatEq(out["vendor-a/shared:llm"], 20) || len(out) != 2 {
			t.Errorf("out = %v, want shared:llm=103 vendor-a/shared:llm=20", out)
		}
		if _, ok := remapped["vendor-b/shared:llm"]; !ok || len(remapped) != 1 {
			t.Errorf("only vendor-b/shared:llm should be remapped, got %v", remapped)
		}

		own, other := &cacheConfig{prefixCachingEnabled: true}, &cacheConfig{}
		outConfigs, remappedConfigs := reconcileCacheConfigKeysWith(map[string]*cacheConfig{
			"shared:llm": own, "vendor-a/shared:llm": other,
		}, allocCosts, true)
		if outConfigs["shared:llm"] != own || outConfigs["vendor-a/shared:llm"] != other || len(remappedConfigs) != 0 {
			t.Errorf("cache configs were re-keyed: %v, remapped %v", outConfigs, remappedConfigs)
		}
	})

	t.Run("without keepExact the fully-qualified key folds", func(t *testing.T) {
		out, remapped := reconcileTokenKeysWith(tokens(), allocCosts, false)
		if !floatEq(out["shared:llm"], 123) || len(out) != 1 {
			t.Errorf("out = %v, want only shared:llm=123", out)
		}
		if len(remapped) != 2 {
			t.Errorf("expected 2 remapped keys, got %v", remapped)
		}
	})
}

func TestParseKey(t *testing.T) {
	tests := []struct {
		key           string
		wantModel     string
		wantNamespace string
	}{
		// No colon: the whole key is the model.
		{key: "llama-3", wantModel: "llama-3", wantNamespace: "unknown"},
		// One colon.
		{key: "llama-3:llm", wantModel: "llama-3", wantNamespace: "llm"},
		{key: "org/model:llm", wantModel: "org/model", wantNamespace: "llm"},
		{key: "llama-3:", wantModel: "llama-3", wantNamespace: ""},
		// A model name that contains colons: the namespace is after the last.
		{key: "org/model:fp8:llm", wantModel: "org/model:fp8", wantNamespace: "llm"},
		{key: "registry:5000/org/model:v1:llm", wantModel: "registry:5000/org/model:v1", wantNamespace: "llm"},
	}
	for _, tc := range tests {
		t.Run(tc.key, func(t *testing.T) {
			model, namespace := parseKey(tc.key)
			if model != tc.wantModel || namespace != tc.wantNamespace {
				t.Errorf("parseKey(%q) = (%q, %q), want (%q, %q)", tc.key, model, namespace, tc.wantModel, tc.wantNamespace)
			}
			if tc.wantNamespace != "unknown" {
				if got := modelNamespaceKey(model, namespace); got != tc.key {
					t.Errorf("modelNamespaceKey(parseKey(%q)) = %q", tc.key, got)
				}
			}
		})
	}
}

// TestCollector_CollectMetrics_ModelNameWithColon checks a served model name
// that contains a colon end to end under the k8s-aibom source: allocation cost
// and tokens meet under the full model name and the right namespace.
func TestCollector_CollectMetrics_ModelNameWithColon(t *testing.T) {
	setLocalCluster(t)
	cfg := baseConfig()
	cfg.ModelSource = ModelSourceK8sAIBOM

	pods := []testPod{
		{namespace: "llm", pod: "fp8-0", gpuCost: 4},
		{namespace: "llm", pod: "plain-0", gpuCost: 2},
	}
	metricsQuerier := newMockMetricsQuerierWithInferenceMetrics(
		map[string]float64{"org/model:fp8:llm": 1000, "org/model:llm": 500},
		map[string]float64{"org/model:fp8:llm": 200, "org/model:llm": 100},
		nil, nil, nil, nil,
	)
	metricsQuerier.SetOverride(source.QueryInferencePodModels, []*source.InferencePodModelResult{
		{Namespace: "llm", Pod: "fp8-0", Model: "org/model", ServedModel: "org/model:fp8"},
		{Namespace: "llm", Pod: "plain-0", Model: "org/model"},
	})

	c, err := NewCollector(cfg, &freshSetQuerier{pods: pods}, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	end := time.Now()
	results, err := c.CollectMetrics(context.Background(), end.Add(-5*time.Minute), end)
	if err != nil {
		t.Fatalf("CollectMetrics: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 models, got %d", len(results))
	}

	want := map[string]struct {
		cost   float64
		tokens float64
	}{
		"org/model:fp8": {cost: 4, tokens: 1200},
		"org/model":     {cost: 2, tokens: 600},
	}
	for _, ic := range results {
		w, ok := want[ic.Properties.ModelName]
		if !ok {
			t.Errorf("unexpected model %q (namespace %q)", ic.Properties.ModelName, ic.Properties.Namespace)
			continue
		}
		if ic.Properties.Namespace != "llm" {
			t.Errorf("%s: namespace = %q, want llm", ic.Properties.ModelName, ic.Properties.Namespace)
		}
		if math.Abs(ic.AllocationTotalCost-w.cost) > 1e-9 {
			t.Errorf("%s: AllocationTotalCost = %v, want %v", ic.Properties.ModelName, ic.AllocationTotalCost, w.cost)
		}
		if ic.TotalTokens != w.tokens {
			t.Errorf("%s: TotalTokens = %v, want %v", ic.Properties.ModelName, ic.TotalTokens, w.tokens)
		}
	}
}

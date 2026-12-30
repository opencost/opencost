package costmodel_test

import (
	"context"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/opencost/opencost/pkg/costmodel"
	"github.com/opencost/opencost/pkg/inferencecost"
)

func TestInferenceAllocationIncludesIdleGPUs(t *testing.T) {
	t.Setenv("CONFIG_PATH", t.TempDir())
	t.Setenv("INGEST_POD_UID", "false")
	p := &provider.CustomProvider{Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), "pricing.json")}
	if _, err := p.UpdateConfigFromConfigMap(map[string]string{"GPU": "4", "customPricesEnabled": "true"}); err != nil {
		t.Fatal(err)
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	ds := source.NewMockOpenCostDataSource()
	ds.ResolutionValue = time.Minute
	m := ds.Querier
	series := []*util.Vector{{Timestamp: float64(start.Unix()), Value: 1}, {Timestamp: float64(end.Unix()), Value: 1}}
	value := func(x float64) []*util.Vector { return []*util.Vector{{Value: x}} }
	m.SetOverride(source.QueryPods, []*source.PodsResult{{Cluster: "c", Namespace: "ns", Pod: "worker", Data: series}})
	m.SetOverride(source.QueryPodLabels, []*source.PodLabelsResult{{Cluster: "c", Namespace: "ns", Pod: "worker", Labels: map[string]string{"llm_d_ai_model": "demo"}, Data: value(1)}})
	cpu := []*source.ContainerMetricResult{{Cluster: "c", Namespace: "ns", Pod: "worker", Node: "node", Container: "app", Data: value(0)}}
	m.SetOverride(source.QueryCPUCoresAllocated, cpu)
	m.SetOverride(source.QueryCPUUsageMax, cpu)
	m.SetOverride(source.QueryGPUsRequested, []*source.GPUsRequestedResult{{Cluster: "c", Namespace: "ns", Pod: "worker", Container: "app", Data: value(1)}})
	m.SetOverride(source.QueryGPUsUsageAvg, []*source.GPUsUsageAvgResult{{Cluster: "c", Namespace: "ns", Pod: "worker", Container: "app", Data: value(0.25)}})
	m.SetOverride(source.QueryNodeGPUPricePerHr, []*source.NodeGPUPricePerHrResult{{Cluster: "c", Node: "node", InstanceType: "gpu", ProviderID: "test-node", Data: value(4)}})
	m.SetOverride(source.QueryNodeActiveMinutes, []*source.NodeActiveMinutesResult{{Cluster: "c", Node: "node", ProviderID: "test-node", Data: series}})
	m.SetOverride(source.QueryInferencePromptTokens, []*source.InferenceTokensResult{{Values: map[string]float64{"demo:ns": 1000}}})

	cm := &costmodel.CostModel{DataSource: ds, BatchDuration: 24 * time.Hour, Provider: p}
	cfg := &inferencecost.Config{ModelLabel: "llm-d.ai/model", SharedInfraLabel: "llm-d.ai/inference-shared", SharedInfraLabelValue: "true"}
	collector, err := inferencecost.NewCollector(cfg, cm, m)
	if err != nil {
		t.Fatal(err)
	}

	// The only model reserves one GPU at $4/hour and uses it at 25%.
	for _, capacity := range []float64{1, 4} {
		m.SetOverride(source.QueryNodeGPUCount, []*source.NodeGPUCountResult{{Cluster: "c", Node: "node", ProviderID: "test-node", GPUCount: capacity}})
		costs, err := collector.CollectMetrics(context.Background(), start, end)
		if err != nil {
			t.Fatal(err)
		}
		if len(costs) != 1 {
			t.Fatalf("got %d models, want 1", len(costs))
		}
		if got, want := costs[0].AllocationTotalCost, 4*capacity; got != want {
			t.Errorf("capacity %g: allocation cost = %g, want %g", capacity, got, want)
		}
		if got := costs[0].UsageTotalCost; got != 1 {
			t.Errorf("capacity %g: usage cost = %g, want 1", capacity, got)
		}
	}
}

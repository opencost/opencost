package costmodel

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/models"
)

type batchGPUQuerier struct {
	*source.MockMetricsQuerier
	batch1Start time.Time
}

func (q *batchGPUQuerier) QueryPods(start, end time.Time) *source.Future[source.PodsResult] {
	pts := []*util.Vector{
		{Timestamp: float64(start.Unix()), Value: 1},
		{Timestamp: float64(end.Unix()), Value: 1},
	}
	return source.NewFutureFrom([]*source.PodsResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "gpu-pod", Data: pts},
		{Cluster: "cluster1", Namespace: "ns1", Pod: "cpu-pod", Data: pts},
	})
}

func (q *batchGPUQuerier) QueryCPUCoresAllocated(start, end time.Time) *source.Future[source.CPUCoresAllocatedResult] {
	return source.NewFutureFrom([]*source.CPUCoresAllocatedResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "gpu-pod", Container: "c1", Node: "node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}},
		{Cluster: "cluster1", Namespace: "ns1", Pod: "cpu-pod", Container: "c1", Node: "node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}},
	})
}

func (q *batchGPUQuerier) QueryGPUsUsageMax(start, end time.Time) *source.Future[source.GPUsUsageMaxResult] {
	val := 0.85
	if start.Equal(q.batch1Start) {
		val = 0.40
	}
	return source.NewFutureFrom([]*source.GPUsUsageMaxResult{
		{
			Cluster:   "cluster1",
			Namespace: "ns1",
			Pod:       "gpu-pod",
			Container: "c1",
			Data:      []*util.Vector{{Timestamp: float64(end.Unix()), Value: val}},
		},
	})
}

type batchGPUDataSource struct {
	*source.MockOpenCostDataSource
	querier source.MetricsQuerier
}

func (d *batchGPUDataSource) Metrics() source.MetricsQuerier {
	return d.querier
}

func TestComputeAllocation_BatchedPreservesGPUUsageMax(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Hour) // 2 batches of 1h each

	baseDS := source.NewMockOpenCostDataSource()
	baseDS.ResolutionValue = time.Minute
	baseDS.BatchDurationValue = time.Hour
	baseDS.ClusterMapValue = &stubClusterMap{
		info: map[string]*clusters.ClusterInfo{
			"cluster1": {ID: "cluster1", Name: "cluster1"},
		},
	}

	ds := &batchGPUDataSource{
		MockOpenCostDataSource: baseDS,
		querier: &batchGPUQuerier{
			MockMetricsQuerier: baseDS.Querier,
			batch1Start:        start,
		},
	}

	cm := &CostModel{
		DataSource:    ds,
		ClusterMap:    ds.ClusterMapValue,
		Provider:      &mockCustomProvider{cfg: &models.CustomPricing{}},
		BatchDuration: time.Hour,
	}

	as, err := cm.ComputeAllocation(start, end)
	if err != nil {
		t.Fatalf("ComputeAllocation failed: %v", err)
	}

	gpuAlloc := as.Get("cluster1/node1/ns1/gpu-pod/c1")
	if gpuAlloc == nil {
		t.Fatalf("expected gpu-pod allocation in result")
	}
	if gpuAlloc.RawAllocationOnly == nil || gpuAlloc.RawAllocationOnly.GPUUsageMax == nil {
		t.Fatalf("expected non-nil RawAllocationOnly.GPUUsageMax across batches, got nil")
	}
	if math.Abs(*gpuAlloc.RawAllocationOnly.GPUUsageMax-0.85) > 1e-6 {
		t.Fatalf("expected GPUUsageMax=0.85 (max across batches), got %.4f", *gpuAlloc.RawAllocationOnly.GPUUsageMax)
	}

	cpuAlloc := as.Get("cluster1/node1/ns1/cpu-pod/c1")
	if cpuAlloc == nil {
		t.Fatalf("expected cpu-pod allocation in result")
	}
	if cpuAlloc.RawAllocationOnly != nil && cpuAlloc.RawAllocationOnly.GPUUsageMax != nil {
		t.Fatalf("expected nil GPUUsageMax when every batch is nil, got %.4f", *cpuAlloc.RawAllocationOnly.GPUUsageMax)
	}
}

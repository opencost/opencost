package costmodel

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/models"
)

type stubClusterMap struct {
	info map[string]*clusters.ClusterInfo
}

func (s *stubClusterMap) GetClusterIDs() []string {
	ids := make([]string, 0, len(s.info))
	for id := range s.info {
		ids = append(ids, id)
	}
	return ids
}

func (s *stubClusterMap) AsMap() map[string]*clusters.ClusterInfo {
	out := make(map[string]*clusters.ClusterInfo, len(s.info))
	for k, v := range s.info {
		out[k] = v.Clone()
	}
	return out
}

func (s *stubClusterMap) InfoFor(clusterID string) *clusters.ClusterInfo {
	if c, ok := s.info[clusterID]; ok {
		return c.Clone()
	}
	return nil
}

func (s *stubClusterMap) NameFor(clusterID string) string {
	if c, ok := s.info[clusterID]; ok {
		return c.Name
	}
	return ""
}

func (s *stubClusterMap) NameIDFor(clusterID string) string {
	return clusterID
}

func newTestCostModelForIdleFilter(start, end time.Time) *CostModel {
	ds := source.NewMockOpenCostDataSource()
	ds.ResolutionValue = time.Minute
	ds.BatchDurationValue = 24 * time.Hour
	ds.ClusterMapValue = &stubClusterMap{
		info: map[string]*clusters.ClusterInfo{
			"cluster1": {ID: "cluster1", Name: "cluster1"},
		},
	}

	// Build sample timestamps spanning [start, end]
	pts := []*util.Vector{
		{Timestamp: float64(start.Unix()), Value: 1},
		{Timestamp: float64(end.Unix()), Value: 1},
	}

	ds.Querier.SetOverride(source.QueryPods, []*source.PodsResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod1", Data: pts},
		{Cluster: "cluster1", Namespace: "ns2", Pod: "pod2", Data: pts},
	})
	ds.Querier.SetOverride(source.QueryCPUCoresAllocated, []*source.CPUCoresAllocatedResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod1", Container: "c1", Node: "node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 6}}},
		{Cluster: "cluster1", Namespace: "ns2", Pod: "pod2", Container: "c2", Node: "node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 6}}},
	})
	ds.Querier.SetOverride(source.QueryNodeCPUPricePerHr, []*source.NodeCPUPricePerHrResult{
		{Cluster: "cluster1", Node: "node1", ProviderID: "prov-node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}},
	})
	ds.Querier.SetOverride(source.QueryNodeCPUCoresCapacity, []*source.NodeCPUCoresCapacityResult{
		{Cluster: "cluster1", Node: "node1", CPUCores: 24},
	})
	ds.Querier.SetOverride(source.QueryNodeActiveMinutes, []*source.NodeActiveMinutesResult{
		{Cluster: "cluster1", Node: "node1", ProviderID: "prov-node1", Data: pts},
	})

	return &CostModel{
		DataSource:    ds,
		ClusterMap:    ds.ClusterMapValue,
		Provider:      &mockCustomProvider{cfg: &models.CustomPricing{}},
		BatchDuration: 24 * time.Hour,
	}
}

type mockCustomProvider struct {
	models.Provider
	cfg *models.CustomPricing
}

func (m *mockCustomProvider) GetConfig() (*models.CustomPricing, error) {
	return m.cfg, nil
}

func (m *mockCustomProvider) CombinedDiscountForNode(string, bool, float64, float64) float64 {
	return 0.0
}

func TestQueryAllocation_FilterPreservesSharedIdleAndAndOrdering(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	window := opencost.NewClosedWindow(start, end)
	cm := newTestCostModelForIdleFilter(start, end)

	// Unfiltered query with weighted idle sharing:
	// ns1 = 6, ns2 = 6, node1 = 24 => idle = 12 => ns1 gets 6 + 6 = 12
	unfiltered, err := cm.QueryAllocation(
		window, time.Hour, []string{opencost.AllocationNamespaceProp},
		true, false, false, false, false, opencost.AccumulateOptionNone, true, "",
	)
	if err != nil {
		t.Fatalf("unfiltered QueryAllocation failed: %v", err)
	}
	unfilteredNS1 := unfiltered.Allocations[0].Get("ns1")
	if unfilteredNS1 == nil {
		t.Fatalf("expected ns1 in unfiltered result")
	}
	if math.Abs(unfilteredNS1.TotalCost()-12.0) > 1e-6 {
		t.Fatalf("expected unfiltered ns1 TotalCost=12.0, got %.4f", unfilteredNS1.TotalCost())
	}

	// Filtered query must produce the exact same row cost for ns1 (12.0, not 6.0)
	filtered, err := cm.QueryAllocation(
		window, time.Hour, []string{opencost.AllocationNamespaceProp},
		true, false, false, false, false, opencost.AccumulateOptionNone, true, `namespace:"ns1"`,
	)
	if err != nil {
		t.Fatalf("filtered QueryAllocation failed: %v", err)
	}
	filteredNS1 := filtered.Allocations[0].Get("ns1")
	if filteredNS1 == nil {
		t.Fatalf("expected ns1 in filtered result")
	}
	if math.Abs(filteredNS1.TotalCost()-unfilteredNS1.TotalCost()) > 1e-6 {
		t.Fatalf("filtered ns1 TotalCost=%.4f != unfiltered ns1 TotalCost=%.4f",
			filteredNS1.TotalCost(), unfilteredNS1.TotalCost())
	}

	// #3394 AND order independence: cluster+namespace == namespace+cluster, and mismatched cluster returns empty
	for _, f := range []string{`cluster:"cluster1"+namespace:"ns1"`, `namespace:"ns1"+cluster:"cluster1"`} {
		res, err := cm.QueryAllocation(
			window, time.Hour, []string{opencost.AllocationNamespaceProp},
			true, false, false, false, false, opencost.AccumulateOptionNone, true, f,
		)
		if err != nil {
			t.Fatalf("QueryAllocation(%s) failed: %v", f, err)
		}
		got := res.Allocations[0].Get("ns1")
		if got == nil || math.Abs(got.TotalCost()-12.0) > 1e-6 {
			t.Fatalf("QueryAllocation(%s) expected ns1=12.0, got %v", f, got)
		}
	}
	for _, f := range []string{`cluster:"wrong"+namespace:"ns1"`, `namespace:"ns1"+cluster:"wrong"`} {
		res, err := cm.QueryAllocation(
			window, time.Hour, []string{opencost.AllocationNamespaceProp},
			true, false, false, false, false, opencost.AccumulateOptionNone, true, f,
		)
		if err != nil {
			t.Fatalf("QueryAllocation(%s) failed: %v", f, err)
		}
		if len(res.Allocations) > 0 && res.Allocations[0].Length() != 0 {
			t.Fatalf("QueryAllocation(%s) expected 0 allocations, got %d", f, res.Allocations[0].Length())
		}
	}

	// Unaggregated (aggregate == nil) filtered query preserves individual allocation names
	unagg, err := cm.QueryAllocation(
		window, time.Hour, nil,
		false, false, false, false, false, opencost.AccumulateOptionNone, false, `namespace:"ns1"`,
	)
	if err != nil {
		t.Fatalf("unaggregated filtered QueryAllocation failed: %v", err)
	}
	if len(unagg.Allocations) == 0 || unagg.Allocations[0].Length() != 1 {
		t.Fatalf("expected 1 unaggregated allocation, got %d", unagg.Allocations[0].Length())
	}
	for name, alloc := range unagg.Allocations[0].Allocations {
		if name == "" || alloc.Properties == nil || alloc.Properties.Namespace != "ns1" {
			t.Fatalf("unaggregated allocation lost name/properties: name=%q props=%+v", name, alloc.Properties)
		}
	}
}

func TestQueryAllocation_FilterExcludesIdleOnlyNodeWhenUnshared(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	window := opencost.NewClosedWindow(start, end)

	ds := source.NewMockOpenCostDataSource()
	ds.ResolutionValue = time.Minute
	ds.BatchDurationValue = 24 * time.Hour
	ds.ClusterMapValue = &stubClusterMap{
		info: map[string]*clusters.ClusterInfo{
			"cluster1": {ID: "cluster1", Name: "cluster1"},
		},
	}

	pts := []*util.Vector{
		{Timestamp: float64(start.Unix()), Value: 1},
		{Timestamp: float64(end.Unix()), Value: 1},
	}

	// node1 has an active pod (ns1, CPU=6) and capacity 24 => node1 idle = 18.
	// node2 has NO active pods and capacity 24 => node2 idle = 24.
	ds.Querier.SetOverride(source.QueryPods, []*source.PodsResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod1", Data: pts},
	})
	ds.Querier.SetOverride(source.QueryCPUCoresAllocated, []*source.CPUCoresAllocatedResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod1", Container: "c1", Node: "node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 6}}},
	})
	ds.Querier.SetOverride(source.QueryNodeCPUPricePerHr, []*source.NodeCPUPricePerHrResult{
		{Cluster: "cluster1", Node: "node1", ProviderID: "prov-node1", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}},
		{Cluster: "cluster1", Node: "node2", ProviderID: "prov-node2", Data: []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}},
	})
	ds.Querier.SetOverride(source.QueryNodeCPUCoresCapacity, []*source.NodeCPUCoresCapacityResult{
		{Cluster: "cluster1", Node: "node1", CPUCores: 24},
		{Cluster: "cluster1", Node: "node2", CPUCores: 24},
	})
	ds.Querier.SetOverride(source.QueryNodeActiveMinutes, []*source.NodeActiveMinutesResult{
		{Cluster: "cluster1", Node: "node1", ProviderID: "prov-node1", Data: pts},
		{Cluster: "cluster1", Node: "node2", ProviderID: "prov-node2", Data: pts},
	})

	cm := &CostModel{
		DataSource:    ds,
		ClusterMap:    ds.ClusterMapValue,
		Provider:      &mockCustomProvider{cfg: &models.CustomPricing{}},
		BatchDuration: 24 * time.Hour,
	}

	// Filter to node1 with includeIdle=true, shareIdle=false, idleByNode=true:
	// excluded idle-only node2 (24) must NOT leak into __idle__ (expected 18).
	for _, filterExpr := range []string{`node:"node1"`, `namespace:"ns1"`} {
		res, err := cm.QueryAllocation(
			window, time.Hour, []string{opencost.AllocationNamespaceProp},
			true, true, false, false, false, opencost.AccumulateOptionNone, false, filterExpr,
		)
		if err != nil {
			t.Fatalf("QueryAllocation(%s) failed: %v", filterExpr, err)
		}
		idle := res.Allocations[0].Get(opencost.IdleSuffix)
		if idle == nil {
			t.Fatalf("QueryAllocation(%s): expected __idle__ allocation", filterExpr)
		}
		if math.Abs(idle.TotalCost()-18.0) > 1e-6 {
			t.Fatalf("QueryAllocation(%s): expected __idle__ TotalCost=18.0 (node1 only), got %.4f", filterExpr, idle.TotalCost())
		}
	}

	// Filtering directly to the idle-only node2 should retain node2's idle cost (24).
	resNode2, err := cm.QueryAllocation(
		window, time.Hour, []string{opencost.AllocationNamespaceProp},
		true, true, false, false, false, opencost.AccumulateOptionNone, false, `node:"node2"`,
	)
	if err != nil {
		t.Fatalf("QueryAllocation(node2) failed: %v", err)
	}
	idleNode2 := resNode2.Allocations[0].Get(opencost.IdleSuffix)
	if idleNode2 == nil || math.Abs(idleNode2.TotalCost()-24.0) > 1e-6 {
		t.Fatalf("QueryAllocation(node2): expected __idle__ TotalCost=24.0, got %v", idleNode2)
	}
}

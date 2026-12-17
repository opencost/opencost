package mcp

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/costmodel"
)

const aggregateTestWindow = "2026-11-01T00:00:00Z,2026-11-01T01:00:00Z"

type aggregateTestClusterMap struct{}

func (aggregateTestClusterMap) GetClusterIDs() []string { return []string{"cluster1"} }
func (aggregateTestClusterMap) AsMap() map[string]*clusters.ClusterInfo {
	return map[string]*clusters.ClusterInfo{"cluster1": {ID: "cluster1", Name: "cluster1"}}
}
func (aggregateTestClusterMap) InfoFor(string) *clusters.ClusterInfo {
	return &clusters.ClusterInfo{ID: "cluster1", Name: "cluster1"}
}
func (aggregateTestClusterMap) NameFor(string) string   { return "cluster1" }
func (aggregateTestClusterMap) NameIDFor(string) string { return "cluster1" }

type aggregateTestProvider struct{ models.Provider }

func (aggregateTestProvider) GetConfig() (*models.CustomPricing, error) {
	return &models.CustomPricing{}, nil
}
func (aggregateTestProvider) CombinedDiscountForNode(string, bool, float64, float64) float64 {
	return 0
}

// newAggregateTestServer returns an MCP server over two one-core pods in
// different namespaces, ns1/pod-a and ns2/pod-b, on a node priced at $1 per
// core-hour.
func newAggregateTestServer() *MCPServer {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	running := []*util.Vector{{Timestamp: float64(start.Unix()), Value: 1}, {Timestamp: float64(end.Unix()), Value: 1}}
	one := []*util.Vector{{Timestamp: float64(end.Unix()), Value: 1}}

	ds := source.NewMockOpenCostDataSource()
	ds.ResolutionValue = time.Minute
	ds.BatchDurationValue = 24 * time.Hour
	ds.ClusterMapValue = aggregateTestClusterMap{}
	ds.Querier.SetOverride(source.QueryPods, []*source.PodsResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod-a", Data: running},
		{Cluster: "cluster1", Namespace: "ns2", Pod: "pod-b", Data: running},
	})
	ds.Querier.SetOverride(source.QueryCPUCoresAllocated, []*source.CPUCoresAllocatedResult{
		{Cluster: "cluster1", Namespace: "ns1", Pod: "pod-a", Container: "c1", Node: "node1", Data: one},
		{Cluster: "cluster1", Namespace: "ns2", Pod: "pod-b", Container: "c1", Node: "node1", Data: one},
	})
	ds.Querier.SetOverride(source.QueryNodeCPUPricePerHr, []*source.NodeCPUPricePerHrResult{
		{Cluster: "cluster1", Node: "node1", ProviderID: "prov-node1", Data: one},
	})

	return NewMCPServer(&costmodel.CostModel{
		DataSource:    ds,
		ClusterMap:    aggregateTestClusterMap{},
		Provider:      aggregateTestProvider{},
		BatchDuration: 24 * time.Hour,
	}, nil, nil)
}

func allocationNames(t *testing.T, resp *AllocationResponse) []string {
	t.Helper()
	names := []string{}
	for _, set := range resp.Allocations {
		for _, alloc := range set.Allocations {
			names = append(names, alloc.Name)
		}
	}
	sort.Strings(names)
	return names
}

func efficiencyNames(resp *EfficiencyResponse) []string {
	names := []string{}
	for _, e := range resp.Efficiencies {
		names = append(names, e.Name)
	}
	sort.Strings(names)
	return names
}

// get_allocation_costs must group the way /allocation does for the same
// aggregate: case and spaces around a property do not matter.
func TestQueryAllocations_NormalizesAggregate(t *testing.T) {
	cases := map[string][]string{
		"namespace":      {"ns1", "ns2"},
		"Namespace":      {"ns1", "ns2"},
		" namespace":     {"ns1", "ns2"},
		"namespace,pod":  {"ns1/pod-a", "ns2/pod-b"},
		"namespace, pod": {"ns1/pod-a", "ns2/pod-b"},
		"NAMESPACE,Pod":  {"ns1/pod-a", "ns2/pod-b"},
	}
	for aggregate, want := range cases {
		resp, err := newAggregateTestServer().QueryAllocations(context.Background(), &OpenCostQueryRequest{
			QueryType:        AllocationQueryType,
			Window:           aggregateTestWindow,
			AllocationParams: &AllocationQuery{Aggregate: aggregate},
		})
		if err != nil {
			t.Errorf("aggregate=%q: unexpected error: %s", aggregate, err)
			continue
		}
		if got := allocationNames(t, resp); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("aggregate=%q: got allocations %q, want %q", aggregate, got, want)
		}
	}
}

func TestQueryAllocations_UnknownAggregateReturnsError(t *testing.T) {
	for _, aggregate := range []string{"namspace", "namespace,podd"} {
		resp, err := newAggregateTestServer().QueryAllocations(context.Background(), &OpenCostQueryRequest{
			QueryType:        AllocationQueryType,
			Window:           aggregateTestWindow,
			AllocationParams: &AllocationQuery{Aggregate: aggregate},
		})
		if err == nil {
			t.Errorf("aggregate=%q: got allocations %q, want an error", aggregate, allocationNames(t, resp))
			continue
		}
		if !strings.Contains(err.Error(), "invalid allocation property") {
			t.Errorf("aggregate=%q: error %q, want it to name the invalid property", aggregate, err)
		}
	}
}

func TestQueryEfficiency_NormalizesAggregate(t *testing.T) {
	cases := map[string][]string{
		"":          {"pod-a", "pod-b"}, // default: by pod
		"namespace": {"ns1", "ns2"},
		"Namespace": {"ns1", "ns2"},
		" pod ":     {"pod-a", "pod-b"},
	}
	for aggregate, want := range cases {
		resp, err := newAggregateTestServer().QueryEfficiency(context.Background(), &OpenCostQueryRequest{
			QueryType:        EfficiencyQueryType,
			Window:           aggregateTestWindow,
			EfficiencyParams: &EfficiencyQuery{Aggregate: aggregate},
		})
		if err != nil {
			t.Errorf("aggregate=%q: unexpected error: %s", aggregate, err)
			continue
		}
		if got := efficiencyNames(resp); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("aggregate=%q: got efficiencies %q, want %q", aggregate, got, want)
		}
	}
}

func TestQueryEfficiency_UnknownAggregateReturnsError(t *testing.T) {
	resp, err := newAggregateTestServer().QueryEfficiency(context.Background(), &OpenCostQueryRequest{
		QueryType:        EfficiencyQueryType,
		Window:           aggregateTestWindow,
		EfficiencyParams: &EfficiencyQuery{Aggregate: "namspace"},
	})
	if err == nil {
		t.Fatalf("got efficiencies %q, want an error", efficiencyNames(resp))
	}
	if !strings.Contains(err.Error(), "invalid allocation property") {
		t.Fatalf("error %q, want it to name the invalid property", err)
	}
}

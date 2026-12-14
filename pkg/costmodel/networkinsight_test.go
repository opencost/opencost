package costmodel

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

// A workload sending 1 MiB/s for 24 hours: the network queries return this
// volume in GiB, and NetworkDetail.Bytes must report it in bytes.
const (
	issue4375GiB          = 84.375
	issue4375Bytes        = 90_596_966_400.0
	issue4375PricePerGiB  = 0.12
	issue4375ExpectedCost = issue4375GiB * issue4375PricePerGiB
)

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

func issue4375Set(t *testing.T) *opencost.NetworkInsightSet {
	t.Helper()

	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	nis := opencost.NewNetworkInsightSet(start, end)

	gib := []*source.NetworkGiBResult{{
		Cluster:   "cluster-one",
		Namespace: "namespace-one",
		Pod:       "pod-one",
		Service:   "service-one",
		Data:      []*util.Vector{{Value: issue4375GiB}},
	}}
	price := []*source.NetworkPricePerGiBResult{{
		Data: []*util.Vector{{Value: issue4375PricePerGiB}},
	}}

	err := applyNetworkCosts(nis, gib, price, opencost.NetworkTrafficTypeInternet, opencost.NetworkTrafficDirectionEgress)
	if err != nil {
		t.Fatalf("applyNetworkCosts: %v", err)
	}
	if len(nis.NetworkInsights) != 1 {
		t.Fatalf("expected 1 network insight, got %d", len(nis.NetworkInsights))
	}
	return nis
}

func TestApplyNetworkCosts_BytesFieldReportsBytes(t *testing.T) {
	nis := issue4375Set(t)

	for _, ni := range nis.NetworkInsights {
		if !approxEqual(ni.NetworkTotalCost, issue4375ExpectedCost) {
			t.Errorf("NetworkTotalCost = %v, want %v", ni.NetworkTotalCost, issue4375ExpectedCost)
		}
		if !approxEqual(ni.NetworkInternetCost, issue4375ExpectedCost) {
			t.Errorf("NetworkInternetCost = %v, want %v", ni.NetworkInternetCost, issue4375ExpectedCost)
		}
		if len(ni.NetworkDetails) != 1 {
			t.Fatalf("expected 1 network detail, got %d", len(ni.NetworkDetails))
		}
		for _, nd := range ni.NetworkDetails {
			if !approxEqual(nd.Bytes, issue4375Bytes) {
				t.Errorf("NetworkDetail.Bytes = %v, want %v bytes", nd.Bytes, issue4375Bytes)
			}
			if !approxEqual(nd.Cost, issue4375ExpectedCost) {
				t.Errorf("NetworkDetail.Cost = %v, want %v", nd.Cost, issue4375ExpectedCost)
			}
		}
		if got := ni.GetTotalEgressByte(); !approxEqual(got, issue4375Bytes) {
			t.Errorf("GetTotalEgressByte() = %v, want %v", got, issue4375Bytes)
		}
	}
}

// The graph's JSON fields are named in GiB (BytesInGiB, totalEgressInGiB,
// totalIngressInGiB), so they must keep reporting GiB.
func TestApplyNetworkCosts_GraphReportsGiB(t *testing.T) {
	nis := issue4375Set(t)

	nisr := opencost.NewNetworkInsightSetRange(nis.Window, nis)
	data, err := nisr.ToNetworkInsightsGraphData([]opencost.NetworkInsightProperty{opencost.NetworkInsightsPod})
	if err != nil {
		t.Fatalf("ToNetworkInsightsGraphData: %v", err)
	}

	if len(data.Edges) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(data.Edges))
	}
	for key, edge := range data.Edges {
		if !approxEqual(edge.Bytes, issue4375GiB) {
			t.Errorf("edge %s BytesInGiB = %v, want %v", key, edge.Bytes, issue4375GiB)
		}
		if !approxEqual(edge.Cost, issue4375ExpectedCost) {
			t.Errorf("edge %s cost = %v, want %v", key, edge.Cost, issue4375ExpectedCost)
		}
	}

	for key, node := range data.Nodes {
		total := node.TotalEgress + node.TotalIngress
		if !approxEqual(total, issue4375GiB) {
			t.Errorf("node %s totalEgressInGiB+totalIngressInGiB = %v, want %v", key, total, issue4375GiB)
		}
	}
}

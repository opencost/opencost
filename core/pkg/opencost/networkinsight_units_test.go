package opencost

import (
	"os"
	"testing"
	"time"
)

// Issue #4375: codec version 1 stored GiB in NetworkDetail.Bytes. The fixture
// is a daily NetworkInsightSet written by the OpenCost exporter for a pod with
// 1 MiB/s of egress and 0.5 MiB/s of ingress on each route, priced at 0.01,
// 0.02 and 0.08 per GiB for cross-zone, cross-region and internet egress.
func TestNetworkInsightSet_DecodeVersion1StoresBytes(t *testing.T) {
	data, err := os.ReadFile("testdata/networkinsightset-v1.bingen")
	if err != nil {
		t.Fatalf("reading fixture: %v", err)
	}

	nis := &NetworkInsightSet{}
	if err := nis.UnmarshalBinary(data); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}

	ni, ok := nis.NetworkInsights["pilot/default/pod-000000"]
	if !ok {
		t.Fatalf("no network insight for pilot/default/pod-000000; got %v", nis.NetworkInsights)
	}

	want := map[string]struct {
		bytes float64
		cost  float64
	}{
		"unknownService/Egress/CrossZone":    {bytes: 90_596_966_400, cost: 0.84375},
		"unknownService/Egress/CrossRegion":  {bytes: 90_596_966_400, cost: 1.6875},
		"external-api/Egress/Internet":       {bytes: 90_596_966_400, cost: 6.75},
		"unknownService/Ingress/CrossZone":   {bytes: 45_298_483_200, cost: 0},
		"unknownService/Ingress/CrossRegion": {bytes: 45_298_483_200, cost: 0},
		"external-api/Ingress/Internet":      {bytes: 45_298_483_200, cost: 0},
	}
	if len(ni.NetworkDetails) != len(want) {
		t.Errorf("got %d network details, want %d: %v", len(ni.NetworkDetails), len(want), ni.NetworkDetails)
	}
	for key, w := range want {
		nd, ok := ni.NetworkDetails[key]
		if !ok {
			t.Errorf("missing network detail %s", key)
			continue
		}
		if nd.Bytes != w.bytes {
			t.Errorf("%s: Bytes = %v, want %v", key, nd.Bytes, w.bytes)
		}
		if nd.Cost != w.cost {
			t.Errorf("%s: Cost = %v, want %v", key, nd.Cost, w.cost)
		}
	}
}

// Issue #4375: the graph's BytesInGiB, totalEgressInGiB and totalIngressInGiB
// fields keep reporting GiB now that NetworkDetail.Bytes holds bytes.
func TestNetworkInsightSetRange_GraphReportsGiB(t *testing.T) {
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)

	details := NetworkDetailsSet{}
	details.Add(NewNetworkDetail(6.75, 90_596_966_400, "external-api", NetworkTrafficDirectionEgress, NetworkTrafficTypeInternet))
	details.Add(NewNetworkDetail(0, 45_298_483_200, "external-api", NetworkTrafficDirectionIngress, NetworkTrafficTypeInternet))
	ni := NewNetworkInsight("cluster-one", "default", "", "web-0", "", nil, "", "", 6.75, 0, 0, 6.75, details)

	nisr := NewNetworkInsightSetRange(NewClosedWindow(start, end), NewNetworkInsightSet(start, end, ni))
	graph, err := nisr.ToNetworkInsightsGraphData([]NetworkInsightProperty{NetworkInsightsPod})
	if err != nil {
		t.Fatalf("ToNetworkInsightsGraphData: %v", err)
	}

	pod, ok := graph.Nodes["web-0"]
	if !ok {
		t.Fatalf("no graph node for web-0; got %v", graph.Nodes)
	}
	if pod.TotalEgress != 84.375 || pod.TotalIngress != 42.1875 {
		t.Errorf("web-0 TotalEgress, TotalIngress = %v, %v GiB, want 84.375, 42.1875", pod.TotalEgress, pod.TotalIngress)
	}

	api, ok := graph.Nodes["external-api"]
	if !ok {
		t.Fatalf("no graph node for external-api; got %v", graph.Nodes)
	}
	if api.TotalEgress != 42.1875 || api.TotalIngress != 84.375 {
		t.Errorf("external-api TotalEgress, TotalIngress = %v, %v GiB, want 42.1875, 84.375", api.TotalEgress, api.TotalIngress)
	}

	egress, ok := graph.Edges["web-0/external-api"]
	if !ok {
		t.Fatalf("no web-0/external-api edge; got %v", graph.Edges)
	}
	if egress.Bytes != 84.375 || egress.Cost != 6.75 {
		t.Errorf("web-0/external-api edge = %v GiB, cost %v, want 84.375 GiB, cost 6.75", egress.Bytes, egress.Cost)
	}

	ingress, ok := graph.Edges["external-api/web-0"]
	if !ok {
		t.Fatalf("no external-api/web-0 edge; got %v", graph.Edges)
	}
	if ingress.Bytes != 42.1875 {
		t.Errorf("external-api/web-0 edge = %v GiB, want 42.1875", ingress.Bytes)
	}
}

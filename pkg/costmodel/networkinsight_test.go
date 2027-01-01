package costmodel

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

// Issue #4375: the data source reports GiB and prices are per GiB, but
// NetworkDetail.Bytes must hold bytes.
func TestApplyNetworkCosts_StoresBytes(t *testing.T) {
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	set := opencost.NewNetworkInsightSet(start, start.Add(24*time.Hour))

	// 1 MiB/s of cross-zone egress for 24 hours, as the network queries
	// report it, priced at 0.01 per GiB.
	gib := []*source.NetworkGiBResult{{
		Cluster:   "cluster-one",
		Namespace: "default",
		Pod:       "web-0",
		Data:      []*util.Vector{{Timestamp: float64(start.Unix()), Value: 84.375}},
	}}
	price := []*source.NetworkPricePerGiBResult{{
		Cluster: "cluster-one",
		Data:    []*util.Vector{{Timestamp: float64(start.Unix()), Value: 0.01}},
	}}

	if err := applyNetworkCosts(set, gib, price, opencost.NetworkTrafficTypeCrossZone, opencost.NetworkTrafficDirectionEgress); err != nil {
		t.Fatalf("applyNetworkCosts: %v", err)
	}

	ni, ok := set.NetworkInsights["cluster-one/default/web-0"]
	if !ok {
		t.Fatalf("no network insight for cluster-one/default/web-0; got %v", set.NetworkInsights)
	}
	nd, ok := ni.NetworkDetails["unknownService/Egress/CrossZone"]
	if !ok {
		t.Fatalf("no unknownService/Egress/CrossZone detail; got %v", ni.NetworkDetails)
	}
	if nd.Bytes != 90_596_966_400 {
		t.Errorf("Bytes = %v, want 90596966400", nd.Bytes)
	}
	if math.Abs(nd.Cost-0.84375) > 1e-9 {
		t.Errorf("Cost = %v, want 0.84375", nd.Cost)
	}
	if math.Abs(ni.NetworkCrossZoneCost-0.84375) > 1e-9 {
		t.Errorf("NetworkCrossZoneCost = %v, want 0.84375", ni.NetworkCrossZoneCost)
	}
}

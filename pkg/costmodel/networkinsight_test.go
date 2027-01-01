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

type recordingNetZoneQuerier struct {
	source.NoOpMetricsQuerier
	windows []opencost.Window
	price   float64
}

func (q *recordingNetZoneQuerier) QueryNetZoneGiB(start, end time.Time) *source.Future[source.NetZoneGiBResult] {
	q.windows = append(q.windows, opencost.NewClosedWindow(start, end))
	return source.NewFutureFrom([]*source.NetZoneGiBResult{{
		Cluster:   "cluster-one",
		Namespace: "default",
		Pod:       "web-0",
		Data:      []*util.Vector{{Timestamp: float64(start.Unix()), Value: 1}},
	}})
}

func (q *recordingNetZoneQuerier) QueryNetZonePricePerGiB(start, end time.Time) *source.Future[source.NetZonePricePerGiBResult] {
	return source.NewFutureFrom([]*source.NetZonePricePerGiBResult{{
		Cluster: "cluster-one",
		Data:    []*util.Vector{{Timestamp: float64(start.Unix()), Value: q.price}},
	}})
}

type stubNetInsightDataSource struct {
	source.OpenCostDataSource
	querier source.MetricsQuerier
}

func (s *stubNetInsightDataSource) Metrics() source.MetricsQuerier {
	return s.querier
}

func TestComputeNetworkInsights_BatchesWindow(t *testing.T) {
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Hour)
	q := &recordingNetZoneQuerier{price: 0.5}
	cm := &CostModel{
		DataSource:    &stubNetInsightDataSource{querier: q},
		BatchDuration: time.Hour,
	}

	got, err := cm.ComputeNetworkInsights(start, end)
	if err != nil {
		t.Fatalf("ComputeNetworkInsights returned unexpected error: %v", err)
	}
	if len(q.windows) != 2 {
		t.Fatalf("expected 2 batched queries, got %d: %v", len(q.windows), q.windows)
	}
	wantW0 := opencost.NewClosedWindow(start, start.Add(time.Hour))
	wantW1 := opencost.NewClosedWindow(start.Add(time.Hour), end)
	if !q.windows[0].Equal(wantW0) || !q.windows[1].Equal(wantW1) {
		t.Fatalf("unexpected batch windows: got %v, want [%s %s]", q.windows, wantW0, wantW1)
	}
	ni, ok := got.NetworkInsights["cluster-one/default/web-0"]
	if !ok {
		t.Fatalf("missing accumulated insight; got %+v", got)
	}
	if math.Abs(ni.NetworkTotalCost-1.0) > 1e-9 {
		t.Errorf("NetworkTotalCost = %v, want 1.0", ni.NetworkTotalCost)
	}
}

func TestApplyNetworkCosts_SkipsEmptyData(t *testing.T) {
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	set := opencost.NewNetworkInsightSet(start, start.Add(time.Hour))
	gib := []*source.NetworkGiBResult{{
		Cluster:   "cluster-one",
		Namespace: "default",
		Pod:       "web-0",
		Data:      nil,
	}}
	price := []*source.NetworkPricePerGiBResult{{
		Cluster: "cluster-one",
		Data:    nil,
	}}

	if err := applyNetworkCosts(set, gib, price, opencost.NetworkTrafficTypeCrossZone, opencost.NetworkTrafficDirectionEgress); err != nil {
		t.Fatalf("applyNetworkCosts: %v", err)
	}
	if len(set.NetworkInsights) != 0 {
		t.Fatalf("expected 0 insights for empty Data, got %d", len(set.NetworkInsights))
	}
}

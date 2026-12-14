package costmodel

import (
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

// steadyZoneEgressQuerier answers cross-zone egress queries the way the Prometheus source does: the
// GiB query is an increase over exactly the window it is given, and the price is a per-GiB average.
// One pod sends a steady amount of cross-zone traffic from activeFrom onward.
type steadyZoneEgressQuerier struct {
	source.MetricsQuerier

	cluster, namespace, pod string
	gibPerHour              float64
	pricePerGiB             float64
	activeFrom              time.Time

	mu      sync.Mutex
	windows []opencost.Window
}

func (q *steadyZoneEgressQuerier) QueryNetZoneGiB(start, end time.Time) *source.Future[source.NetZoneGiBResult] {
	q.mu.Lock()
	q.windows = append(q.windows, opencost.NewClosedWindow(start, end))
	q.mu.Unlock()

	from := start
	if q.activeFrom.After(from) {
		from = q.activeFrom
	}
	if !end.After(from) {
		return source.NewFutureFrom([]*source.NetZoneGiBResult{})
	}

	return source.NewFutureFrom([]*source.NetZoneGiBResult{{
		Cluster:   q.cluster,
		Namespace: q.namespace,
		Pod:       q.pod,
		Data:      []*util.Vector{{Timestamp: float64(end.Unix()), Value: q.gibPerHour * end.Sub(from).Hours()}},
	}})
}

func (q *steadyZoneEgressQuerier) QueryNetZonePricePerGiB(start, end time.Time) *source.Future[source.NetZonePricePerGiBResult] {
	return source.NewFutureFrom([]*source.NetZonePricePerGiBResult{{
		Cluster: q.cluster,
		Data:    []*util.Vector{{Timestamp: float64(end.Unix()), Value: q.pricePerGiB}},
	}})
}

type networkInsightTestDataSource struct {
	*source.MockOpenCostDataSource
	querier source.MetricsQuerier
}

func (ds *networkInsightTestDataSource) Metrics() source.MetricsQuerier {
	return ds.querier
}

// Regression test for windows longer than the data source's batch duration: each batch must query only
// its own part of the window, and the result must accumulate every batch over the whole requested window.
func TestComputeNetworkInsights_WindowLongerThanBatchDuration(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	hour := func(h int) time.Time { return start.Add(time.Duration(h) * time.Hour) }

	testCases := []struct {
		name          string
		batchDuration time.Duration
		activeFrom    time.Time
		wantWindows   []opencost.Window
		wantCost      float64
	}{
		{
			name:          "batches divide the window evenly",
			batchDuration: 6 * time.Hour,
			activeFrom:    start,
			wantWindows: []opencost.Window{
				opencost.NewClosedWindow(hour(0), hour(6)),
				opencost.NewClosedWindow(hour(6), hour(12)),
				opencost.NewClosedWindow(hour(12), hour(18)),
				opencost.NewClosedWindow(hour(18), hour(24)),
			},
			// 2 GiB/h for 24 h at $0.01/GiB
			wantCost: 0.48,
		},
		{
			name:          "last batch is shorter than the batch duration",
			batchDuration: 10 * time.Hour,
			activeFrom:    start,
			wantWindows: []opencost.Window{
				opencost.NewClosedWindow(hour(0), hour(10)),
				opencost.NewClosedWindow(hour(10), hour(20)),
				opencost.NewClosedWindow(hour(20), hour(24)),
			},
			// 2 GiB/h for 24 h at $0.01/GiB
			wantCost: 0.48,
		},
		{
			name:          "first batch has no traffic",
			batchDuration: 6 * time.Hour,
			activeFrom:    hour(6),
			wantWindows: []opencost.Window{
				opencost.NewClosedWindow(hour(0), hour(6)),
				opencost.NewClosedWindow(hour(6), hour(12)),
				opencost.NewClosedWindow(hour(12), hour(18)),
				opencost.NewClosedWindow(hour(18), hour(24)),
			},
			// 2 GiB/h for 18 h at $0.01/GiB
			wantCost: 0.36,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			querier := &steadyZoneEgressQuerier{
				MetricsQuerier: source.NewNoOpMetricsQuerier(),
				cluster:        "cluster-one",
				namespace:      "shop",
				pod:            "checkout-7d9f8b6c5-x2x4l",
				gibPerHour:     2,
				pricePerGiB:    0.01,
				activeFrom:     tc.activeFrom,
			}
			cm := &CostModel{
				DataSource: &networkInsightTestDataSource{
					MockOpenCostDataSource: source.NewMockOpenCostDataSource(),
					querier:                querier,
				},
				BatchDuration: tc.batchDuration,
			}

			nis, err := cm.ComputeNetworkInsights(start, end)
			if err != nil {
				t.Fatalf("ComputeNetworkInsights returned an error: %v", err)
			}

			if len(querier.windows) != len(tc.wantWindows) {
				t.Fatalf("queried %d windows %v, want %d windows %v", len(querier.windows), querier.windows, len(tc.wantWindows), tc.wantWindows)
			}
			for i, want := range tc.wantWindows {
				if !querier.windows[i].Equal(want) {
					t.Errorf("query %d covered %s, want %s", i, querier.windows[i], want)
				}
			}

			wantWindow := opencost.NewClosedWindow(start, end)
			if !nis.Window.Equal(wantWindow) {
				t.Errorf("result window is %s, want %s", nis.Window, wantWindow)
			}

			if len(nis.NetworkInsights) != 1 {
				t.Fatalf("got %d network insights, want 1: %v", len(nis.NetworkInsights), nis.NetworkInsights)
			}
			ni, ok := nis.NetworkInsights["cluster-one/shop/checkout-7d9f8b6c5-x2x4l"]
			if !ok {
				t.Fatalf("no network insight for cluster-one/shop/checkout-7d9f8b6c5-x2x4l: %v", nis.NetworkInsights)
			}

			assertCost := func(name string, got float64) {
				t.Helper()
				if !util.IsApproximately(got, tc.wantCost) {
					t.Errorf("%s is %f, want %f", name, got, tc.wantCost)
				}
			}
			assertCost("NetworkTotalCost", ni.NetworkTotalCost)
			assertCost("NetworkCrossZoneCost", ni.NetworkCrossZoneCost)

			if len(ni.NetworkDetails) != 1 {
				t.Fatalf("got %d network details, want 1: %v", len(ni.NetworkDetails), ni.NetworkDetails)
			}
			for _, nd := range ni.NetworkDetails {
				if nd.TrafficType != opencost.NetworkTrafficTypeCrossZone || nd.TrafficDirection != opencost.NetworkTrafficDirectionEgress {
					t.Errorf("network detail is %s %s, want cross-zone egress", nd.TrafficType, nd.TrafficDirection)
				}
				assertCost("network detail cost", nd.Cost)
			}
		})
	}
}

package collector

import (
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedRegressionCollectorMissingStoreDoesNotInventUsage(t *testing.T) {
	repo := metric.NewMetricRepository(nil, NewOpenCostMetricStore)
	querier := &collectorMetricsQuerier{collectorProvider: newRepoStoreProvider(repo, nil)}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	results, err := querier.QueryNetZoneGiB(start, end).Await()
	if err != nil {
		t.Fatalf("missing store: unexpected error: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("missing store returned %d usage series, want none", len(results))
	}
}

func TestApprovedRegressionCollectorPropagatesStoreQueryErrors(t *testing.T) {
	store := metric.NewInMemoryMetricStore()
	querier := &collectorMetricsQuerier{collectorProvider: &MockStoreProvider{metricsCollector: store}}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	if _, err := querier.QueryNetZoneGiB(start, end).Await(); err == nil || !strings.Contains(err.Error(), string(metric.NetZoneGiBID)) {
		t.Errorf("missing network collector: got %v, want its query error", err)
	}
	if _, err := querier.QueryPVUsedAverage(start, end).Await(); err == nil || !strings.Contains(err.Error(), string(metric.PVUsedAverageID)) {
		t.Errorf("missing PV collector: got %v, want its query error", err)
	}
}

package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

// A node's local storage usage is scraped once per container, so both the average and the max
// have to be taken over the node total at each scrape.
func TestLocalStorageUsedSumsContainersPerScrape(t *testing.T) {
	first := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)

	container := func(uid, name string) map[string]string {
		return map[string]string{
			source.InstanceLabel:  "node1",
			source.DeviceLabel:    "local",
			source.NodeUIDLabel:   "node-uid-1",
			source.UIDLabel:       uid,
			source.ContainerLabel: name,
		}
	}
	a := container("pod-uid-1", "a")
	b := container("pod-uid-2", "b")

	store := NewOpenCostMetricStore()
	// node total: 7 at the first scrape, 9 at the second
	store.Update(metric.ContainerFSUsageBytes, a, 3, first, nil)
	store.Update(metric.ContainerFSUsageBytes, b, 4, first, nil)
	store.Update(metric.ContainerFSUsageBytes, a, 5, second, nil)
	store.Update(metric.ContainerFSUsageBytes, b, 4, second, nil)

	tests := map[metric.MetricCollectorID]float64{
		metric.LocalStorageUsedAverageID:   8,
		metric.LocalStorageUsedMaxID:       9,
		metric.KMLocalStorageUsedAverageID: 8,
		metric.KMLocalStorageUsedMaxID:     9,
	}
	for id, want := range tests {
		results, err := store.Query(id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if len(results) != 1 || len(results[0].Values) != 1 {
			t.Fatalf("%s: expected one series with one value, got %v", id, results)
		}
		if got := results[0].Values[0].Value; got != want {
			t.Errorf("%s = %v, want %v", id, got, want)
		}
	}
}

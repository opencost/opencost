package collector

import (
	"slices"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// Replay the derived observations through the same binary format used by the
// write-ahead log. Incomplete scrapes have only the original device readings.
func TestQueryGPUActivity(t *testing.T) {
	cfg := util.ResolutionConfiguration{Interval: "10m", Retention: 4}
	res, err := util.NewResolution(cfg)
	if err != nil {
		t.Fatal(err)
	}
	repo := metric.NewMetricRepository([]*util.Resolution{res}, NewOpenCostMetricStore)
	config := CollectorConfig{Resolutions: []util.ResolutionConfiguration{cfg}}
	var ds source.OpenCostDataSource = &collectorDataSource{config: config, metricsQuerier: newCollectorMetricsQuerier(repo, config.Resolutions)}
	q := ds.(GPUActivityQuerier)
	edge := res.Current()
	start := edge.Add(-10 * time.Minute)
	check := func(at time.Time, want ...GPUActivity) {
		t.Helper()
		got, err := q.QueryGPUActivity(at, at.Add(10*time.Minute))
		if err != nil || len(got) != len(want) {
			t.Fatalf("got %+v, %v, want %+v", got, err, want)
		}
		for _, row := range want {
			if !slices.Contains(got, row) {
				t.Errorf("missing %+v in %+v", row, got)
			}
		}
	}
	activity := func(uid, container string, value float64) metric.Update {
		return metric.Update{Name: metric.DCGMContainerGPUActivity, Labels: map[string]string{
			source.PodUIDLabel: uid, source.ContainerLabel: container,
		}, Value: value}
	}
	replay := func(at time.Time, updates ...metric.Update) {
		t.Helper()
		data, err := (&metric.UpdateSet{Timestamp: at, Updates: updates}).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		repo.Update(&set)
	}
	replay(start, metric.Update{Name: metric.DCGMFIPROFGRENGINEACTIVE, Labels: map[string]string{source.PodUIDLabel: "a", source.ContainerLabel: "x"}})
	check(start)
	replay(start.Add(time.Minute), activity("a", "x", 0), activity("b", "x", 0.2), activity("a", "y", 0))
	replay(start.Add(2*time.Minute), activity("a", "x", 0.1))
	replay(edge, activity("a", "x", 0))
	check(start, GPUActivity{"a", "x", 1, 2}, GPUActivity{"b", "x", 0, 1}, GPUActivity{"a", "y", 1, 1})
	check(edge, GPUActivity{"a", "x", 1, 1})
	if _, err := q.QueryGPUActivity(start, start.Add(4*time.Minute)); err == nil {
		t.Error("accepted a partial window")
	}
	if _, err := q.QueryGPUActivity(start.Add(time.Minute), edge.Add(time.Minute)); err == nil {
		t.Error("accepted an unaligned window")
	}
}

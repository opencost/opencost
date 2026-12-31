package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// TestGetDailyDataCoverageExcludesIncompleteUTCDay records the Collector CSV
// defect: a daily bucket for the current UTC day must not extend coverage
// through the next midnight. CSV export treats that end as exclusive and
// will not replace a date already written.
func TestGetDailyDataCoverageExcludesIncompleteUTCDay(t *testing.T) {
	// One reading feeds the fixture and coverageNow. Retention still uses the
	// wall clock, so a historical pin falls outside it and the empty-coverage
	// fallback can pass this test without exercising the cap.
	now := time.Now().UTC()
	today := now.Truncate(timeutil.Day)
	yesterday := today.Add(-timeutil.Day)
	previous := coverageNow
	coverageNow = func() time.Time { return now }
	t.Cleanup(func() { coverageNow = previous })
	res, err := util.NewResolution(util.ResolutionConfiguration{Interval: "1d", Retention: 3})
	if err != nil {
		t.Fatalf("resolution: %v", err)
	}
	repo := metric.NewMetricRepository([]*util.Resolution{res}, func() metric.MetricStore {
		return metric.NewInMemoryMetricStore()
	})
	// The completed day, the midnight boundary that opens the current bucket,
	// and a sample during the current day.
	for _, ts := range []time.Time{yesterday, today, today.Add(time.Hour)} {
		repo.Update(&metric.UpdateSet{
			Timestamp: ts,
			Updates:   []metric.Update{{Name: "node_cpu_hourly_cost", Value: 0.031611}},
		})
	}

	start, end, err := newRepoStoreProvider(repo, []util.ResolutionConfiguration{{Interval: "1d"}}).GetDailyDataCoverage(90)
	if err != nil {
		t.Fatalf("coverage: %v", err)
	}
	if !start.Equal(yesterday) {
		t.Fatalf("start = %s, want completed day %s", start.Format(time.RFC3339), yesterday.Format(time.RFC3339))
	}
	if !end.Equal(today) {
		t.Fatalf("end = %s, want start of incomplete UTC day %s", end.Format(time.RFC3339), today.Format(time.RFC3339))
	}
}

package inferencecost

import (
	"context"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

type recordingQuerier struct {
	starts []time.Time
	ends   []time.Time
}

func (q *recordingQuerier) ComputeAllocation(start, end time.Time) (*opencost.AllocationSet, error) {
	q.starts = append(q.starts, start)
	q.ends = append(q.ends, end)
	return opencost.NewAllocationSet(start, end), nil
}

func TestRunnerQueryWindow(t *testing.T) {
	tests := []struct {
		name          string
		interval      time.Duration
		resolution    time.Duration
		now           time.Time
		expectedStart time.Time
		expectedEnd   time.Time
	}{
		{
			name:          "interval shorter than resolution at unaligned time",
			interval:      2 * time.Minute,
			resolution:    5 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 7, 23, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC),
		},
		{
			name:          "interval shorter than resolution on exact mark",
			interval:      2 * time.Minute,
			resolution:    5 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC),
		},
		{
			name:          "interval shorter than resolution one minute after mark",
			interval:      2 * time.Minute,
			resolution:    5 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 6, 0, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC),
		},
		{
			name:          "interval longer than resolution but not a multiple",
			interval:      7 * time.Minute,
			resolution:    5 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 12, 45, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 10, 0, 0, time.UTC),
		},
		{
			name:          "interval exact multiple of resolution",
			interval:      10 * time.Minute,
			resolution:    5 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 14, 59, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 10, 0, 0, time.UTC),
		},
		{
			name:          "1m resolution with 2m interval",
			interval:      2 * time.Minute,
			resolution:    1 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 7, 41, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 7, 0, 0, time.UTC),
		},
		{
			name:          "7m resolution aligns to Unix epoch not year 1",
			interval:      2 * time.Minute,
			resolution:    7 * time.Minute,
			now:           time.Date(2026, 11, 5, 10, 7, 23, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 9, 55, 0, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 2, 0, 0, time.UTC),
		},
		{
			name:          "zero resolution keeps unaligned interval",
			interval:      2 * time.Minute,
			resolution:    0,
			now:           time.Date(2026, 11, 5, 10, 7, 23, 0, time.UTC),
			expectedStart: time.Date(2026, 11, 5, 10, 5, 23, 0, time.UTC),
			expectedEnd:   time.Date(2026, 11, 5, 10, 7, 23, 0, time.UTC),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRunner(nil, nil, nil, tc.interval, tc.resolution)
			start, end := r.queryWindow(tc.now)
			if !start.Equal(tc.expectedStart) {
				t.Errorf("start = %v, want %v", start, tc.expectedStart)
			}
			if !end.Equal(tc.expectedEnd) {
				t.Errorf("end = %v, want %v", end, tc.expectedEnd)
			}
			if tc.resolution > 0 {
				if rem := end.UnixNano() % int64(tc.resolution); rem != 0 {
					t.Errorf("end %v is not aligned to Unix epoch step %v (rem=%v)", end, tc.resolution, time.Duration(rem))
				}
			}
		})
	}
}

type mockQueryResolutionDataSource struct {
	*source.MockOpenCostDataSource
	queryResolution time.Duration
}

func (m *mockQueryResolutionDataSource) QueryResolution() time.Duration {
	return m.queryResolution
}

func TestEffectiveQueryResolution(t *testing.T) {
	t.Run("nil data source", func(t *testing.T) {
		if got := EffectiveQueryResolution(nil); got != 0 {
			t.Errorf("EffectiveQueryResolution(nil) = %v, want 0", got)
		}
	})

	t.Run("uses QueryResolution when provided (e.g. Prometheus 90s -> 1m effective step)", func(t *testing.T) {
		base := source.NewMockOpenCostDataSource()
		base.ResolutionValue = 90 * time.Second
		ds := &mockQueryResolutionDataSource{
			MockOpenCostDataSource: base,
			queryResolution:        1 * time.Minute,
		}
		if got := EffectiveQueryResolution(ds); got != time.Minute {
			t.Errorf("EffectiveQueryResolution() = %v, want 1m", got)
		}

		// With effective 1m step and 2m interval, window stays 2m aligned to 1m grid.
		r := NewRunner(nil, nil, nil, 2*time.Minute, EffectiveQueryResolution(ds))
		start, end := r.queryWindow(time.Date(2026, 11, 5, 10, 7, 45, 0, time.UTC))
		wantStart := time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC)
		wantEnd := time.Date(2026, 11, 5, 10, 7, 0, 0, time.UTC)
		if !start.Equal(wantStart) || !end.Equal(wantEnd) {
			t.Errorf("window = [%v, %v], want [%v, %v]", start, end, wantStart, wantEnd)
		}
	})

	t.Run("preserves raw Resolution for non-Prometheus data sources", func(t *testing.T) {
		ds := source.NewMockOpenCostDataSource()
		ds.ResolutionValue = 90 * time.Second
		if got := EffectiveQueryResolution(ds); got != 90*time.Second {
			t.Errorf("EffectiveQueryResolution() = %v, want 90s", got)
		}
	})
}

func TestRunnerRunOnceAlignsWindowToResolution(t *testing.T) {
	cfg := DefaultConfig()
	querier := &recordingQuerier{}
	metricsQuerier := source.NewMockMetricsQuerier()

	collector, err := NewCollector(cfg, querier, metricsQuerier)
	if err != nil {
		t.Fatalf("NewCollector() error = %v", err)
	}
	calculator := NewCalculator(cfg)
	exporter := NewExporter()

	fixedNow := time.Date(2026, 11, 5, 10, 7, 23, 0, time.UTC)
	r := NewRunner(collector, calculator, exporter, 2*time.Minute, 5*time.Minute)
	r.nowFunc = func() time.Time { return fixedNow }

	r.runOnce(context.Background())

	if len(querier.starts) != 2 || len(querier.ends) != 2 {
		t.Fatalf("expected 2 ComputeAllocation calls (with and without idle), got %d", len(querier.starts))
	}

	wantStart := time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC)
	wantEnd := time.Date(2026, 11, 5, 10, 5, 0, 0, time.UTC)
	for i := range querier.starts {
		if !querier.starts[i].Equal(wantStart) || !querier.ends[i].Equal(wantEnd) {
			t.Errorf("call %d window = [%v, %v], want [%v, %v]", i, querier.starts[i], querier.ends[i], wantStart, wantEnd)
		}
	}
}

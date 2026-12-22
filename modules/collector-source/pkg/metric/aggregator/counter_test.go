package aggregator

import (
	"fmt"
	"math"
	"testing"
	"time"
)

type seriesUpdate struct {
	series uint64
	value  float64
	offset time.Duration
}

func applySeries(agg SeriesMetricAggregator, start time.Time, updates []seriesUpdate) {
	for _, u := range updates {
		agg.UpdateSeries(u.series, u.value, start.Add(u.offset), nil)
	}
}

func TestIncreaseAggregator_UpdateSeries(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := map[string]struct {
		updates []seriesUpdate
		want    float64
	}{
		"no update": {
			want: 0,
		},
		"single sample": {
			updates: []seriesUpdate{{1, 10, 0}},
			want:    0,
		},
		"non-finite samples are ignored": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{1, math.NaN(), 30 * time.Second},
				{1, 110, 60 * time.Second},
				{1, math.Inf(1), 75 * time.Second},
				{1, 120, 90 * time.Second},
			},
			want: 20,
		},
		"counter reset counts the value after the reset": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{1, 200, 30 * time.Second},
				{1, 50, 60 * time.Second},
				{1, 150, 90 * time.Second},
			},
			want: 250,
		},
		"series that appears later adds only its own growth": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{1, 110, 30 * time.Second},
				{2, 5000, 30 * time.Second},
				{1, 120, 60 * time.Second},
				{2, 5010, 60 * time.Second},
			},
			want: 30,
		},
		"series that stops reporting keeps its earlier growth": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{2, 5000, 0},
				{1, 110, 30 * time.Second},
				{2, 5010, 30 * time.Second},
				{1, 120, 60 * time.Second},
			},
			want: 30,
		},
		"reset in one series does not hide growth in another": {
			updates: []seriesUpdate{
				{1, 1000, 0},
				{2, 10, 0},
				{1, 5, 30 * time.Second},
				{2, 20, 30 * time.Second},
			},
			want: 15,
		},
		"samples with the same series and timestamp are added": {
			updates: []seriesUpdate{
				{1, 1, 0},
				{1, 2, 0},
				{1, 3, 30 * time.Second},
				{1, 4, 30 * time.Second},
			},
			want: 4,
		},
		"older samples are ignored": {
			updates: []seriesUpdate{
				{1, 10, 30 * time.Second},
				{1, 5, 0},
				{1, 20, 60 * time.Second},
			},
			want: 10,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			agg := Increase(nil).(SeriesMetricAggregator)
			applySeries(agg, start, tt.updates)
			got := agg.Value()
			if len(got) != 1 || got[0].Value != tt.want {
				t.Errorf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRateAggregator_UpdateSeries(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := map[string]struct {
		updates []seriesUpdate
		want    float64
	}{
		"no update": {
			want: 0,
		},
		"single sample": {
			updates: []seriesUpdate{{1, 10, 0}},
			want:    0,
		},
		"steady counter": {
			updates: []seriesUpdate{
				{1, 0, 0},
				{1, 30, 30 * time.Second},
				{1, 60, 60 * time.Second},
			},
			want: 1,
		},
		"counter reset": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{1, 200, 30 * time.Second},
				{1, 50, 60 * time.Second},
				{1, 150, 90 * time.Second},
			},
			want: 250.0 / 90.0,
		},
		"idle interval lowers the rate": {
			updates: []seriesUpdate{
				{1, 0, 0},
				{1, 60, 30 * time.Second},
				{1, 60, 60 * time.Second},
			},
			want: 1,
		},
		"two series are summed": {
			updates: []seriesUpdate{
				{1, 0, 0},
				{2, 0, 0},
				{1, 30, 30 * time.Second},
				{2, 60, 30 * time.Second},
			},
			want: 3,
		},
		"non-finite samples are ignored": {
			updates: []seriesUpdate{
				{1, 100, 0},
				{1, math.NaN(), 30 * time.Second},
				{1, 110, 60 * time.Second},
				{1, math.Inf(1), 75 * time.Second},
				{1, 120, 90 * time.Second},
			},
			want: 20.0 / 90.0,
		},
		"out of order sample does not widen the window": {
			updates: []seriesUpdate{
				{1, 10, 30 * time.Second},
				{1, 5, 0},
				{1, 20, 60 * time.Second},
			},
			want: 10.0 / 30.0,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			agg := Rate(nil).(SeriesMetricAggregator)
			applySeries(agg, start, tt.updates)
			got := agg.Value()
			if len(got) != 1 || math.IsNaN(got[0].Value) || math.Abs(got[0].Value-tt.want) > 1e-9 {
				t.Errorf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

// BenchmarkIncreaseAggregator compares the summed path with the per-series path for
// one aggregator fed by several series over an hour of 30 second scrapes.
func BenchmarkIncreaseAggregator(b *testing.B) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	const scrapes = 120
	for _, seriesCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("summed/series=%d", seriesCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				agg := Increase(nil)
				for s := 0; s < scrapes; s++ {
					ts := start.Add(time.Duration(s) * 30 * time.Second)
					for k := 0; k < seriesCount; k++ {
						agg.Update(float64(s*(k+1)), ts, nil)
					}
				}
				_ = agg.Value()
			}
		})
		b.Run(fmt.Sprintf("per-series/series=%d", seriesCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				agg := Increase(nil).(SeriesMetricAggregator)
				for s := 0; s < scrapes; s++ {
					ts := start.Add(time.Duration(s) * 30 * time.Second)
					for k := 0; k < seriesCount; k++ {
						agg.UpdateSeries(uint64(k), float64(s*(k+1)), ts, nil)
					}
				}
				_ = agg.Value()
			}
		})
	}
}

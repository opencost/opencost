package aggregator

import (
	"math"
	"reflect"
	"testing"
	"time"
)

// A query for a window that spans several blocks merges each block's aggregator, so the result must equal what one
// aggregator would report for every sample in the window. As in the metric repository, the sample on the boundary
// between the blocks is recorded by both of them.
func TestMetricAggregator_Merge(t *testing.T) {
	blockStart := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	minute := func(n int) time.Time { return blockStart.Add(time.Duration(n) * time.Minute) }
	boundary := minute(3)

	type sample struct {
		value          float64
		timestamp      time.Time
		additionalInfo map[string]string
	}
	// A CPU usage counter in seconds that grows at 1 core for three minutes, then at 4 cores for one minute.
	counter := []sample{{0, minute(0), nil}, {60, minute(1), nil}, {120, minute(2), nil}, {180, boundary, nil}, {420, minute(4), nil}}
	// A CPU request in cores that rises to 2 for the boundary sample only.
	request := []sample{{0.5, minute(0), nil}, {0.5, minute(1), nil}, {0.5, minute(2), nil}, {2, boundary, nil}, {0.5, minute(4), nil}}
	// CPU usage in cores that peaks in the first block.
	usage := []sample{{0.5, minute(0), nil}, {2, minute(1), nil}, {0.5, minute(2), nil}, {0.5, boundary, nil}, {0.5, minute(4), nil}}

	tests := map[string]struct {
		factory        MetricAggregatorFactory
		samples        []sample
		want           []MetricValue
		additionalInfo map[string]string
	}{
		"average over time counts the boundary sample once": {
			factory: AverageOverTime,
			samples: request,
			// (0.5 + 0.5 + 0.5 + 2 + 0.5) / 5
			want: []MetricValue{{Value: 0.8}},
		},
		"rate weights each block by its seconds": {
			factory: Rate,
			samples: counter,
			// 420 seconds of CPU over 240 seconds
			want: []MetricValue{{Value: 1.75}},
		},
		"increase adds the blocks": {
			factory: Increase,
			samples: counter,
			want:    []MetricValue{{Value: 420}},
		},
		"irate max takes the larger block maximum": {
			factory: IRateMax,
			samples: counter,
			want:    []MetricValue{{Value: 4}},
		},
		"max over time takes the larger block maximum": {
			factory: MaxOverTime,
			samples: usage,
			want:    []MetricValue{{Value: 2}},
		},
		"uptime spans both blocks": {
			factory: Uptime,
			samples: request,
			want:    []MetricValue{{Value: 1, Timestamp: &[]time.Time{minute(0)}[0]}, {Value: 1, Timestamp: &[]time.Time{minute(4)}[0]}},
		},
		"info keeps the latest block's information": {
			factory: Info,
			samples: []sample{
				{1, minute(0), map[string]string{"kubelet_version": "v1.31.4"}},
				{1, boundary, map[string]string{"kubelet_version": "v1.31.4"}},
				{1, minute(4), map[string]string{"kubelet_version": "v1.32.0"}},
			},
			want:           []MetricValue{{Value: 1}},
			additionalInfo: map[string]string{"kubelet_version": "v1.32.0"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			first, second := tt.factory(nil), tt.factory(nil)
			for _, s := range tt.samples {
				if !s.timestamp.After(boundary) {
					first.Update(s.value, s.timestamp, s.additionalInfo)
				}
				if !s.timestamp.Before(boundary) {
					second.Update(s.value, s.timestamp, s.additionalInfo)
				}
			}

			merged := tt.factory(nil)
			for _, block := range []MetricAggregator{first, second} {
				if err := merged.Merge(block); err != nil {
					t.Fatalf("Merge() error = %s", err)
				}
			}

			got := merged.Value()
			if len(got) != len(tt.want) {
				t.Fatalf("Value() = %v, want %v", got, tt.want)
			}
			for i := range got {
				if !near(got[i].Value, tt.want[i].Value) || !reflect.DeepEqual(got[i].Timestamp, tt.want[i].Timestamp) {
					t.Errorf("Value()[%d] = %v, want %v", i, got[i], tt.want[i])
				}
			}
			if !reflect.DeepEqual(merged.AdditionInfo(), tt.additionalInfo) {
				t.Errorf("AdditionInfo() = %v, want %v", merged.AdditionInfo(), tt.additionalInfo)
			}
		})
	}
}

// When the scrape on the boundary between two blocks is missed, neither block holds the interval between the last
// sample of the first and the first sample of the second. The merged result must still count that interval, as one
// aggregator over every sample would, and still ignore a counter that decreased across it.
func TestMetricAggregator_MergeWithoutBoundarySample(t *testing.T) {
	blockStart := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	minute := func(n int) time.Time { return blockStart.Add(time.Duration(n) * time.Minute) }

	type sample struct {
		value     float64
		timestamp time.Time
	}
	// Network bytes sent: 1 byte a second within each block and 2 a second across the missed boundary at minute 10.
	growing := [][]sample{{{0, minute(0)}, {300, minute(5)}}, {{1500, minute(15)}, {1800, minute(20)}}}
	// A counter that also sends 1 byte a second within each block, but is reset across the missed boundary and falls
	// by 1200 bytes.
	reset := [][]sample{{{1000, minute(0)}, {1300, minute(5)}}, {{100, minute(15)}, {400, minute(20)}}}
	// A scrape can report NaN, as the exposition format allows. Update skips any interval with a NaN sample, so a
	// NaN first sample after the missed boundary must not reach the merged result.
	unreadable := [][]sample{{{0, minute(0)}, {300, minute(5)}}, {{math.NaN(), minute(15)}, {1800, minute(20)}}}

	tests := map[string]struct {
		factory MetricAggregatorFactory
		blocks  [][]sample
		want    float64
	}{
		"rate counts the interval between the blocks": {
			factory: Rate,
			blocks:  growing,
			// 1800 bytes over 1200 seconds
			want: 1.5,
		},
		"increase counts the interval between the blocks": {
			factory: Increase,
			blocks:  growing,
			want:    1800,
		},
		"irate max counts the interval between the blocks": {
			factory: IRateMax,
			blocks:  growing,
			// 1200 bytes over 600 seconds
			want: 2,
		},
		"rate ignores a reset between the blocks": {
			factory: Rate,
			blocks:  reset,
			// 600 bytes over the 600 seconds within the blocks
			want: 1,
		},
		"increase ignores a reset between the blocks": {
			factory: Increase,
			blocks:  reset,
			want:    600,
		},
		"irate max ignores a reset between the blocks": {
			factory: IRateMax,
			blocks:  reset,
			want:    1,
		},
		"irate max ignores a NaN sample after the blocks' gap": {
			factory: IRateMax,
			blocks:  unreadable,
			// 300 bytes over the 300 seconds before the NaN sample
			want: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			merged := tt.factory(nil)
			for _, samples := range tt.blocks {
				block := tt.factory(nil)
				for _, s := range samples {
					block.Update(s.value, s.timestamp, nil)
				}
				if err := merged.Merge(block); err != nil {
					t.Fatalf("Merge() error = %s", err)
				}
			}

			got := merged.Value()
			if len(got) != 1 || !near(got[0].Value, tt.want) {
				t.Errorf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

// near reports whether got is within 1e-9 of want. A NaN got is never near, because NaN compares false with any
// tolerance.
func near(got, want float64) bool {
	return math.Abs(got-want) <= 1e-9
}

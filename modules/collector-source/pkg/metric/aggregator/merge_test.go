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
				if math.Abs(got[i].Value-tt.want[i].Value) > 1e-9 || !reflect.DeepEqual(got[i].Timestamp, tt.want[i].Timestamp) {
					t.Errorf("Value()[%d] = %v, want %v", i, got[i], tt.want[i])
				}
			}
			if !reflect.DeepEqual(merged.AdditionInfo(), tt.additionalInfo) {
				t.Errorf("AdditionInfo() = %v, want %v", merged.AdditionInfo(), tt.additionalInfo)
			}
		})
	}
}

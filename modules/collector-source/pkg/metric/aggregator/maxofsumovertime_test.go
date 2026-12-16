package aggregator

import (
	"reflect"
	"testing"
	"time"
)

func TestMaxOfSumOverTimeAggregator_Value(t *testing.T) {
	time1 := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	time2 := time.Date(1, 1, 1, 0, 1, 0, 0, time.UTC)
	time3 := time.Date(1, 1, 1, 0, 2, 0, 0, time.UTC)
	type update struct {
		value     float64
		timestamp time.Time
	}
	tests := map[string]struct {
		updates []update
		want    []MetricValue
	}{
		"no update": {
			updates: []update{},
			want:    []MetricValue{{Value: 0}},
		},
		"single update": {
			updates: []update{{1, time1}},
			want:    []MetricValue{{Value: 1}},
		},
		"same timestamp is summed": {
			updates: []update{{1, time1}, {2, time1}, {3, time1}},
			want:    []MetricValue{{Value: 6}},
		},
		"max of per-timestamp sums, peak first": {
			updates: []update{{5, time1}, {5, time1}, {1, time2}, {1, time2}},
			want:    []MetricValue{{Value: 10}},
		},
		"max of per-timestamp sums, peak middle": {
			updates: []update{{1, time1}, {1, time1}, {5, time2}, {5, time2}, {2, time3}, {2, time3}},
			want:    []MetricValue{{Value: 10}},
		},
		"max of per-timestamp sums, peak last": {
			updates: []update{{1, time1}, {1, time1}, {5, time2}, {5, time2}},
			want:    []MetricValue{{Value: 10}},
		},
		"one large series is not the sum": {
			updates: []update{{9, time1}, {1, time1}, {1, time2}, {1, time2}, {1, time2}},
			want:    []MetricValue{{Value: 10}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			agg := maxOfSumOverTimeAggregator{}
			for _, u := range tt.updates {
				agg.Update(u.value, u.timestamp, nil)
			}
			got := agg.Value()
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got = %v, want %v", got, tt.want)
			}
		})
	}
}

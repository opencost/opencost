package aggregator

import (
	"testing"
	"time"
)

func TestSumMaxOverTimeAggregator_Value(t *testing.T) {
	time1 := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	time2 := time1.Add(time.Minute)
	type update struct {
		value     float64
		timestamp time.Time
	}
	tests := map[string]struct {
		updates []update
		want    float64
	}{
		"no update": {want: 0},
		"values at one timestamp are summed": {
			updates: []update{{1, time1}, {2, time1}},
			want:    3,
		},
		"larger sum first": {
			updates: []update{{3, time1}, {4, time1}, {5, time2}},
			want:    7,
		},
		"larger sum last": {
			updates: []update{{5, time1}, {3, time2}, {4, time2}},
			want:    7,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			agg := SumMaxOverTime(nil)
			for _, u := range tt.updates {
				agg.Update(u.value, u.timestamp, nil)
			}
			if got := agg.Value()[0].Value; got != tt.want {
				t.Errorf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

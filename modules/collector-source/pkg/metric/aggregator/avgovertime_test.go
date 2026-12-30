package aggregator

import (
	"reflect"
	"testing"
	"time"
)

func TestAvgOverTimeAggregator_Value(t *testing.T) {
	time1 := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	time2 := time.Date(1, 1, 1, 0, 1, 0, 0, time.UTC)
	type update struct {
		value                 float64
		timestamp             time.Time
		additionalInformation map[string]string
	}
	tests := map[string]struct {
		updates []update
		want    []MetricValue
	}{
		"no update": {
			updates: []update{},
			want: []MetricValue{
				{
					Value: 0,
				},
			},
		},
		"single update": {
			updates: []update{
				{
					value:     1,
					timestamp: time1,
				},
			},
			want: []MetricValue{
				{
					Value: 1,
				},
			},
		},
		"multiple updates": {
			updates: []update{
				{
					value:     2,
					timestamp: time1,
				},
				{
					value:     1,
					timestamp: time2,
				},
			},
			want: []MetricValue{
				{
					Value: 1.5,
				},
			},
		},
		"aggregated updates": {
			updates: []update{
				{
					value:     1,
					timestamp: time1,
				},
				{
					value:     2,
					timestamp: time1,
				},
			},
			want: []MetricValue{
				{
					Value: 3,
				},
			},
		},
		"multiple aggregated updates": {
			updates: []update{
				{
					value:     2,
					timestamp: time1,
				},
				{
					value:     2,
					timestamp: time1,
				},
				{
					value:     4,
					timestamp: time2,
				},
				{
					value:     4,
					timestamp: time2,
				},
			},
			want: []MetricValue{
				{
					Value: 6,
				},
			},
		},
		"ignores out-of-order older timestamp": {
			updates: []update{
				{
					value:     10,
					timestamp: time1,
				},
				{
					value:     20,
					timestamp: time2,
				},
				{
					value:     999,
					timestamp: time1,
				},
			},
			want: []MetricValue{
				{
					Value: 15,
				},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			agg := averageOverTimeAggregator{}
			for _, u := range tt.updates {
				agg.Update(u.value, u.timestamp, u.additionalInformation)
			}
			got := agg.Value()
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got = %v, want %v", got, tt.want)
			}
		})
	}
}

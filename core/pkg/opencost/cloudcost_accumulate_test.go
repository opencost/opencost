package opencost

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/util/timeutil"
)

func TestCloudCostSetRangeAccumulatePeriods(t *testing.T) {
	// Keep the week and month boundaries on different dates.
	friday := time.Date(2026, 1, 23, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		period AccumulateOption
		start  time.Time
		step   time.Duration
	}{
		{AccumulateOptionDay, friday.Add(22 * time.Hour), time.Hour},
		{AccumulateOptionWeek, friday, timeutil.Day},
		{AccumulateOptionMonth, time.Date(2025, 1, 30, 0, 0, 0, 0, time.UTC), timeutil.Day},
	} {
		t.Run(string(tc.period), func(t *testing.T) {
			r := &CloudCostSetRange{}
			costs := []float64{1, 2, 4}
			for i, cost := range costs {
				start := tc.start.Add(time.Duration(i) * tc.step)
				end := start.Add(tc.step)
				cc := NewCloudCost(start, end, ccProperties1, 0, cost, 0, 0, 0, 0)
				r.Append(NewCloudCostSet(start, end, cc))
			}

			got, err := r.Accumulate(tc.period)
			if err != nil {
				t.Fatal(err)
			}
			if len(got.CloudCostSets) != 2 {
				t.Fatalf("got %d periods, want 2", len(got.CloudCostSets))
			}
			key := ccProperties1.GenerateKey(nil)
			for i, want := range []float64{3, 4} {
				cc := got.CloudCostSets[i].CloudCosts[key]
				if cc == nil || cc.ListCost.Cost != want {
					t.Fatalf("period %d: got %+v, want list cost %v", i, cc, want)
				}
				cc.ListCost.Cost = 0
			}
			for i, want := range costs {
				if cost := r.CloudCostSets[i].CloudCosts[key].ListCost.Cost; cost != want {
					t.Errorf("input %d changed from %v to %v", i, want, cost)
				}
			}
		})
	}
}

func BenchmarkCloudCostSetRangeAccumulateMonth(b *testing.B) {
	for _, workload := range []string{"recurring", "distinct"} {
		b.Run(workload, func(b *testing.B) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			r := &CloudCostSetRange{}
			for day := range 31 {
				end := start.Add(timeutil.Day)
				set := NewCloudCostSet(start, end)
				set.AggregationProperties = []string{CloudCostProviderIDProp}
				for i := range 100 {
					id := i
					if workload == "distinct" {
						id += day * 100
					}
					props := &CloudCostProperties{ProviderID: fmt.Sprintf("resource-%d", id)}
					if err := set.Insert(NewCloudCost(start, end, props, 0, 1, 1, 1, 1, 1)); err != nil {
						b.Fatal(err)
					}
				}
				r.Append(set)
				start = end
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := r.Accumulate(AccumulateOptionMonth); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

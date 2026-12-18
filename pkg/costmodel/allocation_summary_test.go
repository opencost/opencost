package costmodel

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/stretchr/testify/assert"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
)

func TestComputeAllocationHandlerSummary_FilterMatchesNothing(t *testing.T) {
	dataSource := source.NewMockOpenCostDataSource()
	dataSource.ResolutionValue = time.Minute
	a := &Accesses{Model: &CostModel{
		DataSource:    dataSource,
		BatchDuration: 24 * time.Hour,
		Provider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), "default.json"),
		},
	}}

	for _, accumulate := range []string{"false", "true"} {
		t.Run("accumulate="+accumulate, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet,
				`/allocation/summary?window=1d&filter=namespace:%22none%22&accumulate=`+accumulate, nil)
			w := httptest.NewRecorder()

			a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

			assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
		})
	}
}

func filteredAllocationTestRange(t *testing.T, start time.Time, days int, has func(day time.Time) bool) *opencost.AllocationSetRange {
	t.Helper()
	asr := opencost.NewAllocationSetRange()
	for d := 0; d < days; d++ {
		s := start.AddDate(0, 0, d)
		e := s.AddDate(0, 0, 1)
		as := opencost.NewAllocationSet(s, e)
		for _, ns := range []string{"web", "batch"} {
			if ns == "batch" && !has(s) {
				continue
			}
			as.Set(&opencost.Allocation{
				Name:       "c1/n1/" + ns + "/pod/ctr",
				Start:      s,
				End:        e,
				Window:     opencost.NewClosedWindow(s, e),
				CPUCost:    10,
				Properties: &opencost.AllocationProperties{Cluster: "c1", Node: "n1", Namespace: ns, Pod: "pod", Container: "ctr"},
			})
		}
		asr.Append(as)
	}
	return asr
}

func TestFilterAggregateAccumulateAllocations_KeepsPeriodsApart(t *testing.T) {
	node, err := allocation.NewAllocationFilterParser().Parse(`namespace:"batch"`)
	if err != nil {
		t.Fatal(err)
	}
	matcher, err := opencost.NewAllocationMatchCompiler(nil).Compile(node)
	if err != nil {
		t.Fatal(err)
	}

	// each accumulated set must start inside [start, end) and cost cost
	type period struct {
		start, end time.Time
		cost       float64
	}
	utc := func(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

	tests := []struct {
		name       string
		start      time.Time
		days       int
		has        func(day time.Time) bool
		accumulate opencost.AccumulateOption
		want       []period
	}{
		{
			// batch has no data on Oct 31, the last day of October
			name:  "month",
			start: utc(2026, time.October, 1),
			days:  61,
			has: func(day time.Time) bool {
				return day.Month() == time.October && day.Day() <= 30 || day.Month() == time.November && day.Day() <= 15
			},
			accumulate: opencost.AccumulateOptionMonth,
			want: []period{
				{utc(2026, time.October, 1), utc(2026, time.November, 1), 300},
				{utc(2026, time.November, 1), utc(2026, time.December, 1), 150},
			},
		},
		{
			// batch only runs Monday to Friday, so it has no data on Saturday, the last day of a week
			name:  "week",
			start: utc(2026, time.December, 6),
			days:  14,
			has: func(day time.Time) bool {
				return day.Weekday() != time.Saturday && day.Weekday() != time.Sunday
			},
			accumulate: opencost.AccumulateOptionWeek,
			want: []period{
				{utc(2026, time.December, 6), utc(2026, time.December, 13), 50},
				{utc(2026, time.December, 13), utc(2026, time.December, 20), 50},
			},
		},
		{
			// without accumulate the sets with no match are still dropped
			name:       "no accumulate",
			start:      utc(2026, time.December, 6),
			days:       14,
			has:        func(day time.Time) bool { return day.Day() == 8 || day.Day() == 10 },
			accumulate: opencost.AccumulateOptionNone,
			want: []period{
				{utc(2026, time.December, 8), utc(2026, time.December, 9), 10},
				{utc(2026, time.December, 10), utc(2026, time.December, 11), 10},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			asr := filteredAllocationTestRange(t, tt.start, tt.days, tt.has)
			window := opencost.NewClosedWindow(tt.start, tt.start.AddDate(0, 0, tt.days))

			got, err := filterAggregateAccumulateAllocations(asr, matcher, []string{"namespace"}, tt.accumulate, window)
			if err != nil {
				t.Fatal(err)
			}

			if len(got.Allocations) != len(tt.want) {
				for _, as := range got.Allocations {
					t.Logf("set %s cost %.2f", as.Window, as.TotalCost())
				}
				t.Fatalf("expected %d sets, got %d", len(tt.want), len(got.Allocations))
			}
			for i, want := range tt.want {
				as := got.Allocations[i]
				if as.Start().Before(want.start) || !as.Start().Before(want.end) || as.TotalCost() != want.cost {
					t.Errorf("set %d: expected start in [%s, %s) and cost %.2f, got start %s cost %.2f", i, want.start, want.end, want.cost, as.Start(), as.TotalCost())
				}
			}
		})
	}
}

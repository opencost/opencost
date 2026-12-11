package cloudcost

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
)

func seededQuerier(t *testing.T) (*RepositoryQuerier, time.Time, time.Time) {
	t.Helper()
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)

	repo := NewMemoryRepository()
	if err := repo.Put(DefaultMockCloudCostSet(start, end, "aws", "integration-1")); err != nil {
		t.Fatalf("failed to seed repository: %v", err)
	}
	return NewRepositoryQuerier(repo), start, end
}

func viewRequest(start, end time.Time) ViewQueryRequest {
	return ViewQueryRequest{
		QueryRequest: QueryRequest{
			Start:       start,
			End:         end,
			AggregateBy: []string{opencost.CloudCostServiceProp},
		},
		CostMetricName:   opencost.CostMetricAmortizedNetCost,
		ChartItemsLength: DefaultChartItemsLength,
		SortColumn:       SortFieldCost,
		SortDirection:    SortDirectionDescending,
	}
}

func TestRepositoryQuerier_QueryViewTable_Pagination(t *testing.T) {
	rq, start, end := seededQuerier(t)

	all, err := rq.QueryViewTable(context.Background(), viewRequest(start, end))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(all) < 2 {
		t.Fatalf("need at least 2 rows to test pagination, got %d", len(all))
	}

	tests := []struct {
		name          string
		offset, limit int
		wantLen       int
		wantErr       bool
	}{
		{"no pagination", 0, 0, len(all), false},
		{"limit 1", 0, 1, 1, false},
		{"offset 1", 1, 0, len(all) - 1, false},
		{"offset and limit within range", 1, 1, 1, false},
		{"limit beyond rows", 0, 1000, len(all), false},
		{"offset past the end", len(all) + 1, 0, 0, false},
		// Offset+Limit overflows int and used to produce a negative slice bound (panic)
		{"limit overflows with offset", 1, math.MaxInt, len(all) - 1, false},
		{"max limit", 0, math.MaxInt, len(all), false},
		{"negative offset", -1, 0, 0, false},
		{"negative limit", 0, -1, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := viewRequest(start, end)
			req.Offset, req.Limit = tt.offset, tt.limit

			rows, err := rq.QueryViewTable(context.Background(), req)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if len(rows) != tt.wantLen {
				t.Errorf("got %d rows, want %d", len(rows), tt.wantLen)
			}
		})
	}
}

func TestRepositoryQuerier_QueryViewGraph_ZeroChartItems(t *testing.T) {
	rq, start, end := seededQuerier(t)

	req := viewRequest(start, end)
	req.ChartItemsLength = 0 // used to index newItems[-1]
	sets, err := rq.QueryViewGraph(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sets) == 0 {
		t.Fatal("expected data sets")
	}

	req.ChartItemsLength = 1
	sets, err = rq.QueryViewGraph(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, set := range sets {
		if len(set.Items) != 1 || set.Items[0].Name != "Other" {
			t.Errorf("expected the items to collapse into a single %q item, got %+v", "Other", set.Items)
		}
	}
}

func TestRepositoryQuerier_QueryViewTotals(t *testing.T) {
	rq, start, end := seededQuerier(t)

	req := viewRequest(start, end)
	req.CostMetricName = opencost.CostMetricNetCost
	totals, err := rq.QueryViewTotals(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if totals == nil || totals.Combined == nil || totals.Combined.Cost <= 0 {
		t.Errorf("unexpected totals: %+v", totals)
	}
}

package customcost

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/opencost/opencost/core/pkg/model/pb"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
)

func TestGetCustomCostAccumulateOption(t *testing.T) {
	now := time.Now().UTC()
	nextHour := opencost.RoundForward(now, time.Hour)
	midnight := opencost.RoundForward(now, timeutil.Day)

	tests := map[string]struct {
		window  opencost.Window
		want    opencost.AccumulateOption
		from    []opencost.AccumulateOption
		wantErr bool
	}{
		"open window": {
			window:  opencost.NewWindow(nil, nil),
			from:    nil,
			want:    opencost.AccumulateOptionNone,
			wantErr: true,
		},
		"negative window": {
			window:  opencost.NewClosedWindow(midnight, midnight.Add(-1)),
			from:    nil,
			want:    opencost.AccumulateOptionNone,
			wantErr: true,
		},
		"hourly max": {
			window:  opencost.NewClosedWindow(nextHour.Add(-time.Hour*49).Add(-1), nextHour),
			from:    nil,
			want:    opencost.AccumulateOptionDay,
			wantErr: false,
		},
		"daily min": {
			window:  opencost.NewClosedWindow(nextHour.Add(-time.Hour*49).Add(-1), nextHour),
			from:    nil,
			want:    opencost.AccumulateOptionDay,
			wantErr: false,
		},
		"daily max": {
			window:  opencost.NewClosedWindow(midnight.Add(-timeutil.Day*7), midnight),
			from:    nil,
			want:    opencost.AccumulateOptionDay,
			wantErr: false,
		},
		"out of range": {
			window:  opencost.NewClosedWindow(midnight.Add(-timeutil.Day*120), midnight.Add(-timeutil.Day*30)),
			from:    nil,
			want:    opencost.AccumulateOptionDay,
			wantErr: false,
		},
		"daily from daily, monthly": {
			window: opencost.NewClosedWindow(nextHour.Add(-time.Hour*24), nextHour),
			from: []opencost.AccumulateOption{
				opencost.AccumulateOptionDay,
				opencost.AccumulateOptionMonth,
			},
			want:    opencost.AccumulateOptionDay,
			wantErr: false,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := getCustomCostAccumulateOption(tt.window, tt.from)
			if (err != nil) != tt.wantErr {
				t.Errorf("GetAccumulateOption() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("GetAccumulateOption() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRepositoryQuerierAccumulateAllUnalignedWindow(t *testing.T) {
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	daily := NewMemoryRepository()
	for i := range 3 {
		start := day.AddDate(0, 0, i)
		err := daily.Put(&pb.CustomCostResponse{
			Domain: "datadog",
			Start:  timestamppb.New(start),
			End:    timestamppb.New(start.AddDate(0, 0, 1)),
			Costs:  []*pb.CustomCost{{Id: "a", BilledCost: 10}},
		})
		if err != nil {
			t.Fatalf("Put() error = %v", err)
		}
	}
	querier := NewRepositoryQuerier(NewMemoryRepository(), daily, time.Hour, timeutil.Day)
	start, end := day.Add(12*time.Hour), day.AddDate(0, 0, 3)

	total, err := querier.QueryTotal(context.Background(), CostTotalRequest{
		Start:      start,
		End:        end,
		Accumulate: opencost.AccumulateOptionAll,
		CostType:   CostTypeBlended,
	})
	if err != nil {
		t.Fatalf("QueryTotal() error = %v", err)
	}
	if total.TotalCost != 30 {
		t.Errorf("QueryTotal() total cost = %v, want 30", total.TotalCost)
	}

	series, err := querier.QueryTimeseries(context.Background(), CostTimeseriesRequest{
		Start:      start,
		End:        end,
		Accumulate: opencost.AccumulateOptionAll,
		CostType:   CostTypeBlended,
	})
	if err != nil {
		t.Fatalf("QueryTimeseries() error = %v", err)
	}
	if len(series.Timeseries) != 1 || series.Timeseries[0].TotalCost != 30 {
		t.Errorf("QueryTimeseries() = %v, want one entry with total cost 30", series.Timeseries)
	}
}

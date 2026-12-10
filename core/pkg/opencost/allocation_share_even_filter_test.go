package opencost

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ops"
)

// An even split counts aggregation groups. Filtering the result must not
// change a group's share: before the fix, every filtered group was merged
// into one "__filtered__" bin, which lowered the group count and inflated
// the share of the groups that passed the filter.
func TestAllocationSet_AggregateBy_ShareEvenWithFilter(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)

	newSet := func() *AllocationSet {
		as := NewAllocationSet(start, start.Add(time.Hour))
		for _, ns := range []string{"team-a", "team-b", "team-c", "monitoring"} {
			props := &AllocationProperties{
				Cluster:   "cluster1",
				Node:      "node1",
				Namespace: ns,
				Pod:       ns + "-pod",
				Container: "main",
			}
			as.Set(NewMockUnitAllocation("cluster1/node1/"+ns+"/"+ns+"-pod/main", start, time.Hour, props))
		}
		return as
	}

	shareMonitoring := ops.Eq(allocation.FieldNamespace, "monitoring")
	monitoringCost := newSet().Allocations["cluster1/node1/monitoring/monitoring-pod/main"].TotalCost()

	for name, tc := range map[string]struct {
		filter      bool
		wantResults int
	}{
		"unfiltered": {filter: false, wantResults: 3},
		"filtered":   {filter: true, wantResults: 1},
	} {
		t.Run(name, func(t *testing.T) {
			opts := &AllocationAggregationOptions{
				Share:            shareMonitoring,
				SharedNamespaces: []string{"monitoring"},
				ShareSplit:       ShareEven,
				ShareIdle:        ShareNone,
			}
			if tc.filter {
				opts.Filter = ops.Eq(allocation.FieldNamespace, "team-b")
			}

			as := newSet()
			if err := as.AggregateBy([]string{AllocationNamespaceProp}, opts); err != nil {
				t.Fatalf("AggregateBy: %v", err)
			}
			if len(as.Allocations) != tc.wantResults {
				t.Fatalf("got %d results, want %d", len(as.Allocations), tc.wantResults)
			}

			teamB, ok := as.Allocations["team-b"]
			if !ok {
				t.Fatal("missing team-b")
			}
			// Three teams share monitoring evenly, filtered or not.
			if want := monitoringCost / 3; math.Abs(teamB.SharedCost-want) > 1e-9 {
				t.Errorf("team-b shared cost = %.6f, want %.6f", teamB.SharedCost, want)
			}
		})
	}
}

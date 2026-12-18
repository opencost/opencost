package opencost

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ops"
)

// newShareCoeffsTestSet returns a set with the given namespace/pod pairs,
// each with a unit cost, plus a "monitoring" namespace to share.
func newShareCoeffsTestSet(start time.Time, pods [][2]string) *AllocationSet {
	as := NewAllocationSet(start, start.Add(time.Hour))
	for _, p := range append(pods, [2]string{"monitoring", "m1"}) {
		props := &AllocationProperties{
			Cluster:   "cluster1",
			Node:      "node1",
			Namespace: p[0],
			Pod:       p[1],
			Container: "main",
		}
		as.Set(NewMockUnitAllocation("cluster1/node1/"+p[0]+"/"+p[1]+"/main", start, time.Hour, props))
	}
	return as
}

// A real aggregation key that happens to be "__filtered__" must neither
// receive the shared cost of filtered allocations nor depend on map order.
func TestAllocationSet_AggregateBy_ShareWithFilteredKeyCollision(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	pods := [][2]string{{"__filtered__", "f1"}, {"team-a", "a1"}, {"team-a", "a2"}, {"team-b", "b1"}}
	monitoringCost := newShareCoeffsTestSet(start, pods).Allocations["cluster1/node1/monitoring/m1/main"].TotalCost()

	for name, tc := range map[string]struct {
		split  string
		filter string
		want   float64
	}{
		// three equal-cost groups; team-b is filtered out
		"weighted": {split: ShareWeighted, filter: "b1", want: monitoringCost / 4},
		// three groups; half of team-a is filtered out
		"even": {split: ShareEven, filter: "a2", want: monitoringCost / 3},
	} {
		t.Run(name, func(t *testing.T) {
			// map iteration order varies, so repeat to catch order dependence
			for i := 0; i < 20; i++ {
				as := newShareCoeffsTestSet(start, pods)
				err := as.AggregateBy([]string{AllocationNamespaceProp}, &AllocationAggregationOptions{
					Share:      ops.Eq(allocation.FieldNamespace, "monitoring"),
					ShareSplit: tc.split,
					ShareIdle:  ShareNone,
					Filter:     ops.NotEq(allocation.FieldPod, tc.filter),
				})
				if err != nil {
					t.Fatalf("AggregateBy: %v", err)
				}
				got := as.Allocations["__filtered__"]
				if got == nil {
					t.Fatalf("missing the __filtered__ namespace in %v", as.Allocations)
				}
				if math.Abs(got.SharedCost-tc.want) > 1e-9 {
					t.Fatalf("run %d: __filtered__ shared cost = %.6f, want %.6f", i, got.SharedCost, tc.want)
				}
			}
		})
	}
}

// When no recipient has a positive cost, a weighted split has nothing to
// weigh by. The shared overhead is then split evenly instead of dropped.
func TestAllocationSet_AggregateBy_ShareWeightedWithZeroCostRecipients(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)
	end := start.Add(time.Hour)

	as := NewAllocationSet(start, end)
	for _, ns := range []string{"team-a", "team-b"} {
		as.Set(&Allocation{
			Name:   "cluster1/node1/" + ns + "/pod/main",
			Window: NewWindow(&start, &end),
			Start:  start,
			End:    end,
			Properties: &AllocationProperties{
				Cluster:   "cluster1",
				Node:      "node1",
				Namespace: ns,
				Pod:       "pod",
				Container: "main",
			},
		})
	}

	err := as.AggregateBy([]string{AllocationNamespaceProp}, &AllocationAggregationOptions{
		SharedHourlyCosts: map[string]float64{"overhead": 10},
		ShareSplit:        ShareWeighted,
		ShareIdle:         ShareNone,
	})
	if err != nil {
		t.Fatalf("AggregateBy: %v", err)
	}
	for _, ns := range []string{"team-a", "team-b"} {
		alloc := as.Allocations[ns]
		if alloc == nil {
			t.Fatalf("missing %s in %v", ns, as.Allocations)
		}
		if math.Abs(alloc.SharedCost-5) > 1e-9 {
			t.Errorf("%s shared cost = %.6f, want 5 (half of the overhead)", ns, alloc.SharedCost)
		}
	}
}

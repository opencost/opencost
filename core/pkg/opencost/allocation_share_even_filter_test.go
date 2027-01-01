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

// A partially filtered group only receives the part of its even share that
// belongs to its matching members, so that disjoint filters never count the
// same share twice.
func TestAllocationSet_AggregateBy_ShareEvenWithPartialFilter(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)

	newSet := func() *AllocationSet {
		as := NewAllocationSet(start, start.Add(time.Hour))
		for _, p := range []struct{ ns, pod string }{
			{"team-a", "a1"}, {"team-a", "a2"}, {"team-b", "b1"}, {"monitoring", "m1"},
		} {
			props := &AllocationProperties{
				Cluster:   "cluster1",
				Node:      "node1",
				Namespace: p.ns,
				Pod:       p.pod,
				Container: "main",
			}
			as.Set(NewMockUnitAllocation("cluster1/node1/"+p.ns+"/"+p.pod+"/main", start, time.Hour, props))
		}
		return as
	}

	monitoringCost := newSet().Allocations["cluster1/node1/monitoring/m1/main"].TotalCost()

	sharedCost := func(t *testing.T, filter string) map[string]float64 {
		t.Helper()
		opts := &AllocationAggregationOptions{
			Share:            ops.Eq(allocation.FieldNamespace, "monitoring"),
			SharedNamespaces: []string{"monitoring"},
			ShareSplit:       ShareEven,
			ShareIdle:        ShareNone,
		}
		if filter != "" {
			opts.Filter = ops.Eq(allocation.FieldPod, filter)
		}
		as := newSet()
		if err := as.AggregateBy([]string{AllocationNamespaceProp}, opts); err != nil {
			t.Fatalf("AggregateBy: %v", err)
		}
		got := map[string]float64{}
		for name, alloc := range as.Allocations {
			got[name] = alloc.SharedCost
		}
		return got
	}

	for name, tc := range map[string]struct {
		filter string
		want   map[string]float64
	}{
		// two groups share monitoring evenly
		"unfiltered": {want: map[string]float64{"team-a": monitoringCost / 2, "team-b": monitoringCost / 2}},
		// each of the two equal-cost pods gets half of team-a's share
		"pod a1": {filter: "a1", want: map[string]float64{"team-a": monitoringCost / 4}},
		"pod a2": {filter: "a2", want: map[string]float64{"team-a": monitoringCost / 4}},
		// a fully matching group keeps its whole share
		"pod b1": {filter: "b1", want: map[string]float64{"team-b": monitoringCost / 2}},
	} {
		t.Run(name, func(t *testing.T) {
			got := sharedCost(t, tc.filter)
			if len(got) != len(tc.want) {
				t.Fatalf("got results %v, want %v", got, tc.want)
			}
			for group, want := range tc.want {
				if math.Abs(got[group]-want) > 1e-9 {
					t.Errorf("%s shared cost = %.6f, want %.6f", group, got[group], want)
				}
			}
		})
	}
}

// A negative cost (e.g. a credit) in a partially filtered group must not make
// the shares of disjoint filters add up to more than the group's share.
func TestAllocationSet_AggregateBy_ShareEvenWithPartialFilterAndNegativeCost(t *testing.T) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour)

	newSet := func() *AllocationSet {
		as := NewAllocationSet(start, start.Add(time.Hour))
		for _, p := range []struct{ ns, pod string }{
			{"team-a", "a1"}, {"team-a", "a2"}, {"team-a", "a3"}, {"team-b", "b1"}, {"monitoring", "m1"},
		} {
			props := &AllocationProperties{
				Cluster:   "cluster1",
				Node:      "node1",
				Namespace: p.ns,
				Pod:       p.pod,
				Container: "main",
			}
			alloc := NewMockUnitAllocation("cluster1/node1/"+p.ns+"/"+p.pod+"/main", start, time.Hour, props)
			if p.pod == "a3" {
				// a credit: the allocation's total cost becomes negative
				alloc.CPUCost -= 2 * alloc.TotalCost()
			}
			as.Set(alloc)
		}
		return as
	}
	monitoringCost := newSet().Allocations["cluster1/node1/monitoring/m1/main"].TotalCost()

	sum := 0.0
	for _, pod := range []string{"a1", "a2", "a3"} {
		as := newSet()
		err := as.AggregateBy([]string{AllocationNamespaceProp}, &AllocationAggregationOptions{
			Share:            ops.Eq(allocation.FieldNamespace, "monitoring"),
			SharedNamespaces: []string{"monitoring"},
			ShareSplit:       ShareEven,
			ShareIdle:        ShareNone,
			Filter:           ops.Eq(allocation.FieldPod, pod),
		})
		if err != nil {
			t.Fatalf("AggregateBy: %v", err)
		}
		if teamA, ok := as.Allocations["team-a"]; ok {
			if teamA.SharedCost < 0 {
				t.Errorf("pod %s: negative shared cost %.6f", pod, teamA.SharedCost)
			}
			sum += teamA.SharedCost
		}
	}
	// team-a's share of the two groups is half of monitoring
	if want := monitoringCost / 2; math.Abs(sum-want) > 1e-9 {
		t.Errorf("shared cost over disjoint filters = %.6f, want team-a's share %.6f", sum, want)
	}
}

package opencost

import (
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/filter/allocation"
	"github.com/opencost/opencost/core/pkg/filter/ops"
)

// With shared workloads, a filter and unshared idle, the idle cost that
// belongs to the shared workloads is kept only for the part of their cost that
// is shared with the retained results. Disjoint filters therefore add up to
// the unfiltered idle cost instead of each keeping the shared workloads' idle.
func TestAllocationSet_AggregateBy_ShareWithFilterAndUnsharedIdle(t *testing.T) {
	start := time.Now().UTC().Truncate(day).Add(-day)

	aggregate := func(t *testing.T, namespace string) *AllocationSet {
		t.Helper()
		opts := &AllocationAggregationOptions{
			Share:      ops.Eq(allocation.FieldNamespace, "namespace1"),
			ShareSplit: ShareWeighted,
			ShareIdle:  ShareNone,
		}
		if namespace != "" {
			opts.Filter = ops.Eq(allocation.FieldNamespace, namespace)
		}
		as := GenerateMockAllocationSetClusterIdle(start)
		if err := as.AggregateBy([]string{AllocationNamespaceProp}, opts); err != nil {
			t.Fatalf("AggregateBy: %v", err)
		}
		return as
	}
	idleCost := func(as *AllocationSet) float64 {
		cost := 0.0
		for _, alloc := range as.Allocations {
			if alloc.IsIdle() {
				cost += alloc.TotalCost()
			}
		}
		return cost
	}

	// namespace2 alone (case 6e): its share of namespace1's idle is kept, so
	// the total matches case 6f, where the idle cost is shared.
	ns2 := aggregate(t, "namespace2")
	if got, want := idleCost(ns2), 20.1042; math.Abs(got-want) > 1e-3 {
		t.Errorf("namespace2 idle = %.4f, want %.4f", got, want)
	}
	if got, want := ns2.TotalCost(), 74.7708; math.Abs(got-want) > 1e-3 {
		t.Errorf("namespace2 total = %.4f, want %.4f", got, want)
	}

	// the disjoint filters namespace2 and namespace3 cover every recipient,
	// so their idle costs add up to the unfiltered idle cost
	ns3 := aggregate(t, "namespace3")
	all := aggregate(t, "")
	if got, want := idleCost(ns2)+idleCost(ns3), idleCost(all); math.Abs(got-want) > 1e-6 {
		t.Errorf("idle of disjoint filters = %.4f, want unfiltered idle %.4f", got, want)
	}
	if got, want := ns2.TotalCost()+ns3.TotalCost(), all.TotalCost(); math.Abs(got-want) > 1e-6 {
		t.Errorf("total of disjoint filters = %.4f, want unfiltered total %.4f", got, want)
	}
}

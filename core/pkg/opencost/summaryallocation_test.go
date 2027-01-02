package opencost

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/util"
)

func TestSummaryAllocation_Add(t *testing.T) {
	window, _ := ParseWindowUTC("yesterday")

	var sa1, sa2, osa1, osa2, nilsa *SummaryAllocation
	var err error

	sa1Start := *window.Start()

	sa1End := *window.End()

	sa1 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container1",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container1",
		},
		Start:                  sa1Start,
		End:                    sa1End,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.1,
		CPUCost:                0.2,
		GPUCost:                1.0,
		NetworkCost:            0.1,
		LoadBalancerCost:       0.6,
		PVCost:                 0.005,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.05,
		SharedCost:             1.0,
		ExternalCost:           1.0,
	}
	osa1 = sa1.Clone()

	// sa2 is just as expensive, with twice as much usage and request, and half
	// the time compared to sa1

	sa2Start := *window.Start()
	sa2Start = sa2Start.Add(6 * time.Hour)

	sa2End := *window.End()
	sa2End = sa2End.Add(-6 * time.Hour)

	sa2 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod2/container2",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod2",
			Container: "container2",
		},
		Start:                  sa2Start,
		End:                    sa2End,
		CPUCoreRequestAverage:  sa1.CPUCoreRequestAverage * 2.0,
		CPUCoreUsageAverage:    sa1.CPUCoreUsageAverage * 2.0,
		CPUCost:                sa1.CPUCost,
		GPUCost:                sa1.GPUCost,
		NetworkCost:            sa1.NetworkCost,
		LoadBalancerCost:       sa1.LoadBalancerCost,
		PVCost:                 sa1.PVCost,
		RAMBytesRequestAverage: sa1.RAMBytesRequestAverage * 2.0,
		RAMBytesUsageAverage:   sa1.RAMBytesUsageAverage * 2.0,
		RAMCost:                sa1.RAMCost,
		SharedCost:             sa1.SharedCost,
		ExternalCost:           sa1.ExternalCost,
	}
	osa2 = sa2.Clone()

	// add nil to nil, expect and error
	t.Run("nil.Add(nil)", func(t *testing.T) {
		err = nilsa.Add(nilsa)
		if err == nil {
			t.Fatalf("expected error: cannot add nil SummaryAllocations")
		}
	})

	// reset
	sa1 = osa1.Clone()
	sa2 = osa2.Clone()

	// add sa1 to nil, expect and error
	t.Run("nil.Add(sa1)", func(t *testing.T) {
		err = nilsa.Add(sa1)
		if err == nil {
			t.Fatalf("expected error: cannot add nil SummaryAllocations")
		}
	})

	// reset
	sa1 = osa1.Clone()
	sa2 = osa2.Clone()

	// add nil to sa1, expect and error
	t.Run("sa1.Add(nil)", func(t *testing.T) {
		err = sa1.Add(nilsa)
		if err == nil {
			t.Fatalf("expected error: cannot add nil SummaryAllocations")
		}
	})

	// reset
	sa1 = osa1.Clone()
	sa2 = osa2.Clone()

	// add sa1 to sa2 and expect same averages, but double costs
	t.Run("sa2.Add(sa1)", func(t *testing.T) {
		err = sa2.Add(sa1)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if sa2.Properties != nil {
			t.Fatalf("expected properties to be nil; actual: %s", sa1.Properties)
		}
		if !util.IsApproximately(sa2.CPUCoreRequestAverage, (0.5*osa2.CPUCoreRequestAverage)+osa1.CPUCoreRequestAverage) {
			t.Fatalf("incorrect CPUCoreRequestAverage: expected %.5f; actual %.5f", (0.5*osa2.CPUCoreRequestAverage)+osa1.CPUCoreRequestAverage, sa2.CPUCoreRequestAverage)
		}
		if !util.IsApproximately(sa2.CPUCoreUsageAverage, (0.5*osa2.CPUCoreUsageAverage)+osa1.CPUCoreUsageAverage) {
			t.Fatalf("incorrect CPUCoreUsageAverage: expected %.5f; actual %.5f", (0.5*osa2.CPUCoreUsageAverage)+osa1.CPUCoreRequestAverage, sa2.CPUCoreUsageAverage)
		}
		if !util.IsApproximately(sa2.RAMBytesRequestAverage, (0.5*osa2.RAMBytesRequestAverage)+osa1.RAMBytesRequestAverage) {
			t.Fatalf("incorrect RAMBytesRequestAverage: expected %.5f; actual %.5f", (0.5*osa2.RAMBytesRequestAverage)+osa1.RAMBytesRequestAverage, sa2.RAMBytesRequestAverage)
		}
		if !util.IsApproximately(sa2.RAMBytesUsageAverage, (0.5*osa2.RAMBytesUsageAverage)+osa1.RAMBytesUsageAverage) {
			t.Fatalf("incorrect RAMBytesUsageAverage: expected %.5f; actual %.5f", (0.5*osa2.RAMBytesUsageAverage)+osa1.RAMBytesRequestAverage, sa2.RAMBytesUsageAverage)
		}
		if !util.IsApproximately(sa2.CPUCost, osa2.CPUCost+osa1.CPUCost) {
			t.Fatalf("incorrect CPUCost: expected %.5f; actual %.5f", osa2.CPUCost+osa1.CPUCost, sa2.CPUCost)
		}
		if !util.IsApproximately(sa2.GPUCost, osa2.GPUCost+osa1.GPUCost) {
			t.Fatalf("incorrect GPUCost: expected %.5f; actual %.5f", osa2.GPUCost+osa1.GPUCost, sa2.GPUCost)
		}
		if !util.IsApproximately(sa2.NetworkCost, osa2.NetworkCost+osa1.NetworkCost) {
			t.Fatalf("incorrect NetworkCost: expected %.5f; actual %.5f", osa2.NetworkCost+osa1.NetworkCost, sa2.NetworkCost)
		}
		if !util.IsApproximately(sa2.LoadBalancerCost, osa2.LoadBalancerCost+osa1.LoadBalancerCost) {
			t.Fatalf("incorrect LoadBalancerCost: expected %.5f; actual %.5f", osa2.LoadBalancerCost+osa1.LoadBalancerCost, sa2.LoadBalancerCost)
		}
		if !util.IsApproximately(sa2.PVCost, osa2.PVCost+osa1.PVCost) {
			t.Fatalf("incorrect PVCost: expected %.5f; actual %.5f", osa2.PVCost+osa1.PVCost, sa2.PVCost)
		}
		if !util.IsApproximately(sa2.RAMCost, osa2.RAMCost+osa1.RAMCost) {
			t.Fatalf("incorrect RAMCost: expected %.5f; actual %.5f", osa2.RAMCost+osa1.RAMCost, sa2.RAMCost)
		}
		if !util.IsApproximately(sa2.SharedCost, osa2.SharedCost+osa1.SharedCost) {
			t.Fatalf("incorrect SharedCost: expected %.5f; actual %.5f", osa2.SharedCost+osa1.SharedCost, sa2.SharedCost)
		}
		if !util.IsApproximately(sa2.ExternalCost, osa2.ExternalCost+osa1.ExternalCost) {
			t.Fatalf("incorrect ExternalCost: expected %.5f; actual %.5f", osa2.ExternalCost+osa1.ExternalCost, sa2.ExternalCost)
		}
	})

	// reset
	sa1 = osa1.Clone()
	sa2 = osa2.Clone()

	// add sa2 to sa1 and expect same averages, but double costs
	t.Run("sa1.Add(sa2)", func(t *testing.T) {
		err = sa1.Add(sa2)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if sa1.Properties != nil {
			t.Fatalf("expected properties to be nil; actual: %s", sa1.Properties)
		}
		if !util.IsApproximately(sa1.CPUCoreRequestAverage, (0.5*osa2.CPUCoreRequestAverage)+osa1.CPUCoreRequestAverage) {
			t.Fatalf("incorrect CPUCoreRequestAverage: expected %.5f; actual %.5f", (0.5*osa2.CPUCoreRequestAverage)+osa1.CPUCoreRequestAverage, sa2.CPUCoreRequestAverage)
		}
		if !util.IsApproximately(sa1.CPUCoreUsageAverage, (0.5*osa2.CPUCoreUsageAverage)+osa1.CPUCoreUsageAverage) {
			t.Fatalf("incorrect CPUCoreUsageAverage: expected %.5f; actual %.5f", (0.5*osa2.CPUCoreUsageAverage)+osa1.CPUCoreRequestAverage, sa2.CPUCoreUsageAverage)
		}
		if !util.IsApproximately(sa1.RAMBytesRequestAverage, (0.5*osa2.RAMBytesRequestAverage)+osa1.RAMBytesRequestAverage) {
			t.Fatalf("incorrect RAMBytesRequestAverage: expected %.5f; actual %.5f", (0.5*osa2.RAMBytesRequestAverage)+osa1.RAMBytesRequestAverage, sa2.RAMBytesRequestAverage)
		}
		if !util.IsApproximately(sa1.RAMBytesUsageAverage, (0.5*osa2.RAMBytesUsageAverage)+osa1.RAMBytesUsageAverage) {
			t.Fatalf("incorrect RAMBytesUsageAverage: expected %.5f; actual %.5f", (0.5*osa2.RAMBytesUsageAverage)+osa1.RAMBytesRequestAverage, sa2.RAMBytesUsageAverage)
		}
		if !util.IsApproximately(sa1.CPUCost, osa2.CPUCost+osa1.CPUCost) {
			t.Fatalf("incorrect CPUCost: expected %.5f; actual %.5f", osa2.CPUCost+osa1.CPUCost, sa2.CPUCost)
		}
		if !util.IsApproximately(sa1.GPUCost, osa2.GPUCost+osa1.GPUCost) {
			t.Fatalf("incorrect GPUCost: expected %.5f; actual %.5f", osa2.GPUCost+osa1.GPUCost, sa2.GPUCost)
		}
		if !util.IsApproximately(sa1.NetworkCost, osa2.NetworkCost+osa1.NetworkCost) {
			t.Fatalf("incorrect NetworkCost: expected %.5f; actual %.5f", osa2.NetworkCost+osa1.NetworkCost, sa2.NetworkCost)
		}
		if !util.IsApproximately(sa1.LoadBalancerCost, osa2.LoadBalancerCost+osa1.LoadBalancerCost) {
			t.Fatalf("incorrect LoadBalancerCost: expected %.5f; actual %.5f", osa2.LoadBalancerCost+osa1.LoadBalancerCost, sa2.LoadBalancerCost)
		}
		if !util.IsApproximately(sa1.PVCost, osa2.PVCost+osa1.PVCost) {
			t.Fatalf("incorrect PVCost: expected %.5f; actual %.5f", osa2.PVCost+osa1.PVCost, sa2.PVCost)
		}
		if !util.IsApproximately(sa1.RAMCost, osa2.RAMCost+osa1.RAMCost) {
			t.Fatalf("incorrect RAMCost: expected %.5f; actual %.5f", osa2.RAMCost+osa1.RAMCost, sa2.RAMCost)
		}
		if !util.IsApproximately(sa1.SharedCost, osa2.SharedCost+osa1.SharedCost) {
			t.Fatalf("incorrect SharedCost: expected %.5f; actual %.5f", osa2.SharedCost+osa1.SharedCost, sa2.SharedCost)
		}
		if !util.IsApproximately(sa1.ExternalCost, osa2.ExternalCost+osa1.ExternalCost) {
			t.Fatalf("incorrect ExternalCost: expected %.5f; actual %.5f", osa2.ExternalCost+osa1.ExternalCost, sa2.ExternalCost)
		}
	})
}

func TestSummaryAllocationSet_RAMEfficiency(t *testing.T) {
	// Generating 6 sample summary allocations for testing
	var sa1, sa2, sa3, sa4, sa5, sa6, idlesa *SummaryAllocation

	// Generating accumulated summary allocation sets for testing
	var sas1, sas2, sas3, sas4, sas5, sas6 *SummaryAllocationSet

	window, _ := ParseWindowUTC("7d")

	saStart := *window.Start()

	saEnd := *window.End()

	sa1 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container1",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container1",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.05,
	}

	sa2 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container2",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container2",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   15.0 * 1024.0 * 1024.0,
		RAMCost:                0.10,
	}

	sa3 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container3",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container3",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.0,
	}

	sa4 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container4",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.0,
	}

	sa5 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container5",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.10,
	}

	sa6 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container6",
		},
		Start:                  saStart,
		End:                    saEnd,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.10,
	}

	idlesa = &SummaryAllocation{
		Name: IdleSuffix,
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container7",
		},
		Start:   saStart,
		End:     saEnd,
		CPUCost: 1.0,
		RAMCost: 1.0,
	}

	testcase1Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
	}

	testcase2Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container3": sa3,
		"cluster1/namespace1/pod1/container4": sa4,
	}

	testcase3Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
	}

	testcase4Map := map[string]*SummaryAllocation{}

	testcase5Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
		"cluster1/namespace1/pod1/container3": sa3,
		"cluster1/namespace1/pod1/container4": sa4,
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
	}

	testcase6Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
		"cluster1/__idle__":                   idlesa,
	}

	sas1 = &SummaryAllocationSet{
		SummaryAllocations: testcase1Map,
		Window:             window,
	}

	sas2 = &SummaryAllocationSet{
		SummaryAllocations: testcase2Map,
		Window:             window,
	}

	sas3 = &SummaryAllocationSet{
		SummaryAllocations: testcase3Map,
		Window:             window,
	}

	sas4 = &SummaryAllocationSet{
		SummaryAllocations: testcase4Map,
		Window:             window,
	}

	sas5 = &SummaryAllocationSet{
		SummaryAllocations: testcase5Map,
		Window:             window,
	}

	sas6 = &SummaryAllocationSet{
		SummaryAllocations: testcase6Map,
		Window:             window,
	}

	cases := []struct {
		name               string
		testsas            *SummaryAllocationSet
		expectedEfficiency float64
	}{
		{
			name:               "Check RAMEfficiency when totalRAMBytesRequest over allocation summary set is greater than 0",
			testsas:            sas1,
			expectedEfficiency: 0.25,
		},
		{
			name:               "Check RAMEfficiency when totalRAMBytesRequest is 0 and totalRAMCost or totalRAMBytesUsage equal to 0",
			testsas:            sas2,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check RAMEfficiency when totalRAMBytesRequest is 0 and totalRAMCost or totalRAMBytesUsage is not 0",
			testsas:            sas3,
			expectedEfficiency: 1.0,
		},
		{
			name:               "Check RAMEfficiency when allocation summary set is empty",
			testsas:            sas4,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check RAMEfficiency over combination of all allocation summaries",
			testsas:            sas5,
			expectedEfficiency: 0.65,
		},
		{
			name:               "Check RAMEfficiency in presence of an idle allocation",
			testsas:            sas6,
			expectedEfficiency: 0.25,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			returnEfficiency := c.testsas.RAMEfficiency()
			if !util.IsApproximately(c.expectedEfficiency, returnEfficiency) {
				t.Errorf("Case %s failed: Expected RAM Efficiency %.2f but got RAM Efficiency of as %.2f", c.name, c.expectedEfficiency, returnEfficiency)
				t.Fail()
			}
		})
	}
}

func TestSummaryAllocationSet_CPUEfficiency(t *testing.T) {
	// Generating 6 sample summary allocations for testing
	var sa1, sa2, sa3, sa4, sa5, sa6, idlesa *SummaryAllocation

	// Generating accumulated summary allocation sets for testing
	var sas1, sas2, sas3, sas4, sas5, sas6 *SummaryAllocationSet

	window, _ := ParseWindowUTC("7d")

	saStart := *window.Start()

	saEnd := *window.End()

	sa1 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container1",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container1",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.5,
		CPUCoreUsageAverage:   0.1,
		CPUCost:               0.2,
	}

	sa2 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container2",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container2",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.5,
		CPUCoreUsageAverage:   0.2,
		CPUCost:               0.2,
	}

	sa3 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container3",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container3",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.0,
		CPUCoreUsageAverage:   0.0,
		CPUCost:               1.0,
	}

	sa4 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container4",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.0,
		CPUCoreUsageAverage:   0.0,
		CPUCost:               2.0,
	}

	sa5 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container5",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.0,
		CPUCoreUsageAverage:   0.1,
		CPUCost:               0.2,
	}

	sa6 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container6",
		},
		Start:                 saStart,
		End:                   saEnd,
		CPUCoreRequestAverage: 0.0,
		CPUCoreUsageAverage:   0.1,
		CPUCost:               0.2,
	}

	idlesa = &SummaryAllocation{
		Name: IdleSuffix,
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container7",
		},
		Start:   saStart,
		End:     saEnd,
		CPUCost: 1.0,
		RAMCost: 1.0,
	}

	testcase1Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
	}

	testcase2Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container3": sa3,
		"cluster1/namespace1/pod1/container4": sa4,
	}

	testcase3Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
	}

	testcase4Map := map[string]*SummaryAllocation{}

	testcase5Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
		"cluster1/namespace1/pod1/container3": sa3,
		"cluster1/namespace1/pod1/container4": sa4,
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
	}

	testcase6Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
		"cluster1/__idle__":                   idlesa,
	}

	sas1 = &SummaryAllocationSet{
		SummaryAllocations: testcase1Map,
		Window:             window,
	}

	sas2 = &SummaryAllocationSet{
		SummaryAllocations: testcase2Map,
		Window:             window,
	}

	sas3 = &SummaryAllocationSet{
		SummaryAllocations: testcase3Map,
		Window:             window,
	}

	sas4 = &SummaryAllocationSet{
		SummaryAllocations: testcase4Map,
		Window:             window,
	}

	sas5 = &SummaryAllocationSet{
		SummaryAllocations: testcase5Map,
		Window:             window,
	}

	sas6 = &SummaryAllocationSet{
		SummaryAllocations: testcase6Map,
		Window:             window,
	}

	cases := []struct {
		name               string
		testsas            *SummaryAllocationSet
		expectedEfficiency float64
	}{
		{
			name:               "Check CPUEfficiency when totalCPUCoreRequest is greater than 0 over allocation summary set",
			testsas:            sas1,
			expectedEfficiency: 0.30,
		},
		{
			name:               "Check CPUEfficiency when totalCPUCoreRequest is 0 and totalCPUCost or totalCPUCoreUsage equal to 0",
			testsas:            sas2,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check CPUEfficiency when totalCPUCoreRequest is 0 and totalCPUCost or totalCPUCoreUsage is not 0",
			testsas:            sas3,
			expectedEfficiency: 1.0,
		},
		{
			name:               "Check CPUEfficiency when allocation summary set is empty",
			testsas:            sas4,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check CPUEfficiency over combination of all allocation summaries",
			testsas:            sas5,
			expectedEfficiency: 0.50,
		},
		{
			name:               "Check CPUEfficiency in presence of an idle allocation",
			testsas:            sas6,
			expectedEfficiency: 0.30,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			returnEfficiency := c.testsas.CPUEfficiency()
			if !util.IsApproximately(c.expectedEfficiency, returnEfficiency) {
				t.Errorf("Case %s failed: Expected CPU Efficiency %.2f but got CPU Efficiency of as %.2f", c.name, c.expectedEfficiency, returnEfficiency)
				t.Fail()
			}
		})
	}
}

func TestSummaryAllocationSet_TotalEfficiency(t *testing.T) {
	// Generating 6 sample summary allocations for testing
	var sa1, sa2, sa3, sa4, sa5, sa6, idlesa *SummaryAllocation

	// Generating accumulated summary allocation sets for testing
	var sas1, sas2, sas3, sas4 *SummaryAllocationSet

	window, _ := ParseWindowUTC("7d")

	saStart := *window.Start()

	saEnd := *window.End()

	sa1 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container1",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container1",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.1,
		CPUCost:                0.0,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.0,
	}

	sa2 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container2",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container2",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.2,
		CPUCost:                0.0,
		RAMBytesRequestAverage: 0.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                0.0,
	}

	sa3 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container3",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container3",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.2,
		CPUCost:                1.0,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                1.0,
	}

	sa4 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container4",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.1,
		CPUCost:                1.0,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   20.0 * 1024.0 * 1024.0,
		RAMCost:                1.0,
	}

	sa5 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container5",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.1,
		CPUCost:                1.0,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   10.0 * 1024.0 * 1024.0,
		RAMCost:                1.0,
	}

	sa6 = &SummaryAllocation{
		Name: "cluster1/namespace1/pod1/container4",
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container6",
		},
		Start:                  saStart,
		End:                    saEnd,
		CPUCoreRequestAverage:  0.5,
		CPUCoreUsageAverage:    0.2,
		CPUCost:                1.0,
		RAMBytesRequestAverage: 50.0 * 1024.0 * 1024.0,
		RAMBytesUsageAverage:   20.0 * 1024.0 * 1024.0,
		RAMCost:                1.0,
	}

	idlesa = &SummaryAllocation{
		Name: IdleSuffix,
		Properties: &AllocationProperties{
			Cluster:   "cluster1",
			Namespace: "namespace1",
			Pod:       "pod1",
			Container: "container7",
		},
		Start:   saStart,
		End:     saEnd,
		CPUCost: 1.0,
		RAMCost: 1.0,
	}

	testcase1Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container1": sa1,
		"cluster1/namespace1/pod1/container2": sa2,
	}

	testcase2Map := map[string]*SummaryAllocation{}

	testcase3Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container3": sa3,
		"cluster1/namespace1/pod1/container4": sa4,
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
	}

	testcase4Map := map[string]*SummaryAllocation{
		"cluster1/namespace1/pod1/container5": sa5,
		"cluster1/namespace1/pod1/container6": sa6,
		"cluster1/__idle__":                   idlesa,
	}

	sas1 = &SummaryAllocationSet{
		SummaryAllocations: testcase1Map,
		Window:             window,
	}

	sas2 = &SummaryAllocationSet{
		SummaryAllocations: testcase2Map,
		Window:             window,
	}

	sas3 = &SummaryAllocationSet{
		SummaryAllocations: testcase3Map,
		Window:             window,
	}

	sas4 = &SummaryAllocationSet{
		SummaryAllocations: testcase4Map,
		Window:             window,
	}

	cases := []struct {
		name               string
		testsas            *SummaryAllocationSet
		expectedEfficiency float64
	}{
		{
			name:               "When TotalEfficiency when sum of TotalRAMCost and TotalCPUCost is 0",
			testsas:            sas1,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check TotalEfficiency when allocation summary set is empty",
			testsas:            sas2,
			expectedEfficiency: 0.0,
		},
		{
			name:               "Check TotalEfficiency over all 4 allocation summaries",
			testsas:            sas3,
			expectedEfficiency: 0.30,
		},
		{
			name:               "Check TotalEfficiency with idle cost",
			testsas:            sas4,
			expectedEfficiency: 0.30,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			returnEfficiency := c.testsas.TotalEfficiency()
			if !util.IsApproximately(c.expectedEfficiency, returnEfficiency) {
				t.Errorf("Case %s failed: Expected Total Efficiency %.2f but got Total Efficiency of as %.2f", c.name, c.expectedEfficiency, returnEfficiency)
				t.Fail()
			}
		})
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_None(t *testing.T) {
	ago4d := time.Now().UTC().Truncate(day).Add(-4 * day)
	ago3d := time.Now().UTC().Truncate(day).Add(-3 * day)
	ago2d := time.Now().UTC().Truncate(day).Add(-2 * day)
	yesterday := time.Now().UTC().Truncate(day).Add(-day)
	today := time.Now().UTC().Truncate(day)

	ago4dSAS := NewMockUnitSummaryAllocationSet(ago4d, day)
	ago4dSAS.Insert(NewMockUnitSummaryAllocation("4", ago4d, day, nil))
	ago3dSAS := NewMockUnitSummaryAllocationSet(ago3d, day)
	ago3dSAS.Insert(NewMockUnitSummaryAllocation("a", ago3d, day, nil))
	ago2dSAS := NewMockUnitSummaryAllocationSet(ago2d, day)
	ago2dSAS.Insert(NewMockUnitSummaryAllocation("", ago2d, day, nil))
	yesterdaySAS := NewMockUnitSummaryAllocationSet(yesterday, day)
	yesterdaySAS.Insert(NewMockUnitSummaryAllocation("", yesterday, day, nil))
	todaySAS := NewMockUnitSummaryAllocationSet(today, day)
	todaySAS.Insert(NewMockUnitSummaryAllocation("", today, day, nil))

	asr := NewSummaryAllocationSetRange(ago4dSAS, ago3dSAS, ago2dSAS, yesterdaySAS, todaySAS)
	asr, err := asr.Accumulate(AccumulateOptionNone)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 5 {
		t.Fatalf("expected 5 allocation sets, got:%d", len(asr.SummaryAllocationSets))
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_All(t *testing.T) {
	ago4d := time.Now().UTC().Truncate(day).Add(-4 * day)
	ago3d := time.Now().UTC().Truncate(day).Add(-3 * day)
	ago2d := time.Now().UTC().Truncate(day).Add(-2 * day)
	yesterday := time.Now().UTC().Truncate(day).Add(-day)
	today := time.Now().UTC().Truncate(day)

	ago4dSAS := NewMockUnitSummaryAllocationSet(ago4d, day)
	ago4dSAS.Insert(NewMockUnitSummaryAllocation("4", ago4d, day, nil))
	ago3dSAS := NewMockUnitSummaryAllocationSet(ago3d, day)
	ago3dSAS.Insert(NewMockUnitSummaryAllocation("a", ago3d, day, nil))
	ago2dSAS := NewMockUnitSummaryAllocationSet(ago2d, day)
	ago2dSAS.Insert(NewMockUnitSummaryAllocation("", ago2d, day, nil))
	yesterdaySAS := NewMockUnitSummaryAllocationSet(yesterday, day)
	yesterdaySAS.Insert(NewMockUnitSummaryAllocation("", yesterday, day, nil))
	todaySAS := NewMockUnitSummaryAllocationSet(today, day)
	todaySAS.Insert(NewMockUnitSummaryAllocation("", today, day, nil))

	asr := NewSummaryAllocationSetRange(ago4dSAS, ago3dSAS, ago2dSAS, yesterdaySAS, todaySAS)
	asr, err := asr.Accumulate(AccumulateOptionAll)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 1 {
		t.Fatalf("expected 1 allocation set, got:%d", len(asr.SummaryAllocationSets))
	}

	allocMap := asr.SummaryAllocationSets[0].SummaryAllocations
	alloc := allocMap["cluster1/namespace1/pod1/container1"]
	if alloc.Minutes() != 4320.0 {
		t.Errorf("accumulating AllocationSetRange: expected %f minutes; actual %f", 4320.0, alloc.Minutes())
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_Hour(t *testing.T) {
	ago4h := time.Now().UTC().Truncate(time.Hour).Add(-4 * time.Hour)
	ago3h := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	ago2h := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	ago1h := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	currentHour := time.Now().UTC().Truncate(time.Hour)

	ago4hAS := NewMockUnitSummaryAllocationSet(ago4h, time.Hour)
	ago4hAS.Insert(NewMockUnitSummaryAllocation("4", ago4h, time.Hour, nil))
	ago3hAS := NewMockUnitSummaryAllocationSet(ago3h, time.Hour)
	ago3hAS.Insert(NewMockUnitSummaryAllocation("a", ago3h, time.Hour, nil))
	ago2hAS := NewMockUnitSummaryAllocationSet(ago2h, time.Hour)
	ago2hAS.Insert(NewMockUnitSummaryAllocation("", ago2h, time.Hour, nil))
	ago1hAS := NewMockUnitSummaryAllocationSet(ago1h, time.Hour)
	ago1hAS.Insert(NewMockUnitSummaryAllocation("", ago1h, time.Hour, nil))
	currentHourAS := NewMockUnitSummaryAllocationSet(currentHour, time.Hour)
	currentHourAS.Insert(NewMockUnitSummaryAllocation("", currentHour, time.Hour, nil))

	asr := NewSummaryAllocationSetRange(ago4hAS, ago3hAS, ago2hAS, ago1hAS, currentHourAS)
	asr, err := asr.Accumulate(AccumulateOptionHour)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 5 {
		t.Fatalf("expected 5 allocation sets, got:%d", len(asr.SummaryAllocationSets))
	}

	allocMap := asr.SummaryAllocationSets[0].SummaryAllocations
	alloc := allocMap["4"]
	if alloc.Minutes() != 60.0 {
		t.Errorf("accumulating AllocationSetRange: expected %f minutes; actual %f", 60.0, alloc.Minutes())
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_Day_From_Day(t *testing.T) {
	ago4d := time.Now().UTC().Truncate(day).Add(-4 * day)
	ago3d := time.Now().UTC().Truncate(day).Add(-3 * day)
	ago2d := time.Now().UTC().Truncate(day).Add(-2 * day)
	yesterday := time.Now().UTC().Truncate(day).Add(-day)
	today := time.Now().UTC().Truncate(day)

	ago4dSAS := NewMockUnitSummaryAllocationSet(ago4d, day)
	ago4dSAS.Insert(NewMockUnitSummaryAllocation("4", ago4d, day, nil))
	ago3dSAS := NewMockUnitSummaryAllocationSet(ago3d, day)
	ago3dSAS.Insert(NewMockUnitSummaryAllocation("a", ago3d, day, nil))
	ago2dSAS := NewMockUnitSummaryAllocationSet(ago2d, day)
	ago2dSAS.Insert(NewMockUnitSummaryAllocation("", ago2d, day, nil))
	yesterdaySAS := NewMockUnitSummaryAllocationSet(yesterday, day)
	yesterdaySAS.Insert(NewMockUnitSummaryAllocation("", yesterday, day, nil))
	todaySAS := NewMockUnitSummaryAllocationSet(today, day)
	todaySAS.Insert(NewMockUnitSummaryAllocation("", today, day, nil))

	asr := NewSummaryAllocationSetRange(ago4dSAS, ago3dSAS, ago2dSAS, yesterdaySAS, todaySAS)
	asr, err := asr.Accumulate(AccumulateOptionNone)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 5 {
		t.Fatalf("expected 5 allocation sets, got:%d", len(asr.SummaryAllocationSets))
	}
	allocMap := asr.SummaryAllocationSets[0].SummaryAllocations
	alloc := allocMap["4"]
	if alloc.Minutes() != 1440.0 {
		t.Errorf("accumulating AllocationSetRange: expected %f minutes; actual %f", 1440.0, alloc.Minutes())
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_Day_From_Hours(t *testing.T) {
	ago4h := time.Now().UTC().Truncate(time.Hour).Add(-4 * time.Hour)
	ago3h := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	ago2h := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	ago1h := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	currentHour := time.Now().UTC().Truncate(time.Hour)

	ago4hAS := NewMockUnitSummaryAllocationSet(ago4h, time.Hour)
	ago4hAS.Insert(NewMockUnitSummaryAllocation("", ago4h, time.Hour, nil))
	ago3hAS := NewMockUnitSummaryAllocationSet(ago3h, time.Hour)
	ago3hAS.Insert(NewMockUnitSummaryAllocation("", ago3h, time.Hour, nil))
	ago2hAS := NewMockUnitSummaryAllocationSet(ago2h, time.Hour)
	ago2hAS.Insert(NewMockUnitSummaryAllocation("", ago2h, time.Hour, nil))
	ago1hAS := NewMockUnitSummaryAllocationSet(ago1h, time.Hour)
	ago1hAS.Insert(NewMockUnitSummaryAllocation("", ago1h, time.Hour, nil))
	currentHourAS := NewMockUnitSummaryAllocationSet(currentHour, time.Hour)
	currentHourAS.Insert(NewMockUnitSummaryAllocation("", currentHour, time.Hour, nil))

	asr := NewSummaryAllocationSetRange(ago4hAS, ago3hAS, ago2hAS, ago1hAS, currentHourAS)
	asr, err := asr.Accumulate(AccumulateOptionDay)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 1 && len(asr.SummaryAllocationSets) != 2 {
		t.Fatalf("expected 1 allocation set, got:%d", len(asr.SummaryAllocationSets))
	}

	allocMap := asr.SummaryAllocationSets[0].SummaryAllocations
	alloc := allocMap["cluster1/namespace1/pod1/container1"]
	if alloc.Minutes() > 300.0 {
		t.Errorf("accumulating AllocationSetRange: expected %f or less minutes; actual %f", 300.0, alloc.Minutes())
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_Week(t *testing.T) {
	ago9d := time.Now().UTC().Truncate(day).Add(-9 * day)
	ago8d := time.Now().UTC().Truncate(day).Add(-8 * day)
	ago7d := time.Now().UTC().Truncate(day).Add(-7 * day)
	ago6d := time.Now().UTC().Truncate(day).Add(-6 * day)
	ago5d := time.Now().UTC().Truncate(day).Add(-5 * day)
	ago4d := time.Now().UTC().Truncate(day).Add(-4 * day)
	ago3d := time.Now().UTC().Truncate(day).Add(-3 * day)
	ago2d := time.Now().UTC().Truncate(day).Add(-2 * day)
	yesterday := time.Now().UTC().Truncate(day).Add(-day)
	today := time.Now().UTC().Truncate(day)

	ago9dAS := NewMockUnitSummaryAllocationSet(ago9d, day)
	ago9dAS.Insert(NewMockUnitSummaryAllocation("4", ago9d, day, nil))
	ago8dAS := NewMockUnitSummaryAllocationSet(ago8d, day)
	ago8dAS.Insert(NewMockUnitSummaryAllocation("4", ago8d, day, nil))
	ago7dAS := NewMockUnitSummaryAllocationSet(ago7d, day)
	ago7dAS.Insert(NewMockUnitSummaryAllocation("4", ago7d, day, nil))
	ago6dAS := NewMockUnitSummaryAllocationSet(ago6d, day)
	ago6dAS.Insert(NewMockUnitSummaryAllocation("4", ago6d, day, nil))
	ago5dAS := NewMockUnitSummaryAllocationSet(ago5d, day)
	ago5dAS.Insert(NewMockUnitSummaryAllocation("4", ago5d, day, nil))
	ago4dAS := NewMockUnitSummaryAllocationSet(ago4d, day)
	ago4dAS.Insert(NewMockUnitSummaryAllocation("4", ago4d, day, nil))
	ago3dAS := NewMockUnitSummaryAllocationSet(ago3d, day)
	ago3dAS.Insert(NewMockUnitSummaryAllocation("4", ago3d, day, nil))
	ago2dAS := NewMockUnitSummaryAllocationSet(ago2d, day)
	ago2dAS.Insert(NewMockUnitSummaryAllocation("4", ago2d, day, nil))
	yesterdayAS := NewMockUnitSummaryAllocationSet(yesterday, day)
	yesterdayAS.Insert(NewMockUnitSummaryAllocation("", yesterday, day, nil))
	todayAS := NewMockUnitSummaryAllocationSet(today, day)
	todayAS.Insert(NewMockUnitSummaryAllocation("4", today, day, nil))

	asr := NewSummaryAllocationSetRange(ago9dAS, ago8dAS, ago7dAS, ago6dAS, ago5dAS, ago4dAS, ago3dAS, ago2dAS, yesterdayAS, todayAS)
	asr, err := asr.Accumulate(AccumulateOptionWeek)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 2 && len(asr.SummaryAllocationSets) != 3 {
		t.Fatalf("expected 2 allocation sets, got:%d", len(asr.SummaryAllocationSets))
	}

	for _, as := range asr.SummaryAllocationSets {
		if as.Window.Duration() < time.Hour*24 || as.Window.Duration() > time.Hour*24*7 {
			t.Fatalf("expected window duration to be between 1 and 7 days, got:%s", as.Window.Duration().String())
		}
	}
}

func TestSummaryAllocationSetRange_AccumulateBy_Month(t *testing.T) {
	prevMonth1stDay := time.Date(2020, 01, 29, 0, 0, 0, 0, time.UTC)
	prevMonth2ndDay := time.Date(2020, 01, 30, 0, 0, 0, 0, time.UTC)
	prevMonth3ndDay := time.Date(2020, 01, 31, 0, 0, 0, 0, time.UTC)
	nextMonth1stDay := time.Date(2020, 02, 01, 0, 0, 0, 0, time.UTC)

	prev1AS := NewMockUnitSummaryAllocationSet(prevMonth1stDay, day)
	prev1AS.Insert(NewMockUnitSummaryAllocation("", prevMonth1stDay, day, nil))
	prev2AS := NewMockUnitSummaryAllocationSet(prevMonth2ndDay, day)
	prev2AS.Insert(NewMockUnitSummaryAllocation("", prevMonth2ndDay, day, nil))
	prev3AS := NewMockUnitSummaryAllocationSet(prevMonth3ndDay, day)
	prev3AS.Insert(NewMockUnitSummaryAllocation("", prevMonth3ndDay, day, nil))
	nextAS := NewMockUnitSummaryAllocationSet(nextMonth1stDay, day)
	nextAS.Insert(NewMockUnitSummaryAllocation("", nextMonth1stDay, day, nil))
	asr := NewSummaryAllocationSetRange(prev1AS, prev2AS, prev3AS, nextAS)
	asr, err := asr.Accumulate(AccumulateOptionMonth)
	if err != nil {
		t.Fatalf("unexpected error calling accumulateBy: %s", err)
	}

	if len(asr.SummaryAllocationSets) != 2 {
		t.Fatalf("expected 2 allocation sets, got:%d", len(asr.SummaryAllocationSets))
	}

	for _, as := range asr.SummaryAllocationSets {
		if as.Window.Duration() < time.Hour*24 || as.Window.Duration() > time.Hour*24*31 {
			t.Fatalf("expected window duration to be between 1 and 7 days, got:%s", as.Window.Duration().String())
		}
	}
}

// TestSummaryAllocation_GPUEfficiency covers the nil and zero guards, the
// single-allocation ratio fallback, and the observed-cost accumulators.
func TestSummaryAllocation_GPUEfficiency(t *testing.T) {
	f := func(v float64) *float64 { return &v }

	cases := map[string]struct {
		sa   *SummaryAllocation
		want float64
	}{
		"nil summary allocation":      {sa: nil, want: 0},
		"nil gpu fields":              {sa: &SummaryAllocation{GPUCost: 10}, want: 0},
		"nil request":                 {sa: &SummaryAllocation{GPUCost: 10, GPUUsageAverage: f(0.5)}, want: 0},
		"nil usage":                   {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(1)}, want: 0},
		"partial usage":               {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(1), GPUUsageAverage: f(0.25)}, want: 0.25},
		"full usage":                  {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(1), GPUUsageAverage: f(1)}, want: 1},
		"fractional request":          {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(0.5), GPUUsageAverage: f(0.25)}, want: 0.5},
		"zero request and no cost":    {sa: &SummaryAllocation{GPURequestAverage: f(0), GPUUsageAverage: f(0.5)}, want: 0},
		"zero usage and no cost":      {sa: &SummaryAllocation{GPURequestAverage: f(1), GPUUsageAverage: f(0)}, want: 0},
		"idle gpu with cost":          {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(1), GPUUsageAverage: f(0)}, want: 0},
		"idle shared gpu":             {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(0.5), GPUUsageAverage: f(0)}, want: 0},
		"zero request with usage":     {sa: &SummaryAllocation{GPUCost: 10, GPURequestAverage: f(0), GPUUsageAverage: f(0.5)}, want: 1},
		"idle allocation":             {sa: &SummaryAllocation{Name: "cluster1/__idle__", GPUCost: 10, GPURequestAverage: f(1), GPUUsageAverage: f(1)}, want: 0},
		"observed accumulators win":   {sa: &SummaryAllocation{GPUCost: 100, GPURequestAverage: f(1), GPUUsageAverage: f(0.5), gpuObserved: true, gpuObservedCost: 100, gpuObservedCostEfficiency: 10}, want: 0.1},
		"unobserved cost is excluded": {sa: &SummaryAllocation{GPUCost: 100, gpuObserved: true, gpuObservedCost: 10, gpuObservedCostEfficiency: 10}, want: 1},
		"observed zero cost":          {sa: &SummaryAllocation{GPUCost: 100, GPURequestAverage: f(1), GPUUsageAverage: f(0.25), gpuObserved: true}, want: 0},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := tc.sa.GPUEfficiency(); !util.IsApproximately(got, tc.want) {
				t.Errorf("GPUEfficiency() = %f, want %f", got, tc.want)
			}
		})
	}
}

func TestNewSummaryAllocation_GPUEfficiency(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	s := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	e := s.Add(time.Hour)

	gpuAlloc := func(request, usage *float64) *GPUAllocation {
		return &GPUAllocation{GPURequestAverage: request, GPUUsageAverage: usage}
	}
	alloc := func(cost, adjustment float64, gpu *GPUAllocation) *Allocation {
		return &Allocation{
			Name:              "cluster1/namespace1/pod1/container1",
			Properties:        &AllocationProperties{},
			Start:             s,
			End:               e,
			GPUCost:           cost,
			GPUCostAdjustment: adjustment,
			GPUAllocation:     gpu,
		}
	}

	cases := map[string]struct {
		alloc          *Allocation
		reconcile      bool
		wantGPUCost    float64
		wantObserved   float64
		wantWeighted   float64
		wantEfficiency float64
	}{
		"unobserved nil gpu allocation": {
			alloc:          alloc(90, 0, nil),
			reconcile:      true,
			wantGPUCost:    90,
			wantObserved:   0,
			wantWeighted:   0,
			wantEfficiency: 0,
		},
		"unobserved nil usage": {
			alloc:          alloc(90, 0, gpuAlloc(f(1), nil)),
			reconcile:      true,
			wantGPUCost:    90,
			wantObserved:   0,
			wantWeighted:   0,
			wantEfficiency: 0,
		},
		"observed idle gpu": {
			alloc:          alloc(10, 0, gpuAlloc(f(1), f(0))),
			reconcile:      true,
			wantGPUCost:    10,
			wantObserved:   10,
			wantWeighted:   0,
			wantEfficiency: 0,
		},
		"observed busy gpu": {
			alloc:          alloc(10, 0, gpuAlloc(f(1), f(1))),
			reconcile:      true,
			wantGPUCost:    10,
			wantObserved:   10,
			wantWeighted:   10,
			wantEfficiency: 1,
		},
		"observed partial gpu": {
			alloc:          alloc(10, 0, gpuAlloc(f(2), f(1))),
			reconcile:      true,
			wantGPUCost:    10,
			wantObserved:   10,
			wantWeighted:   5,
			wantEfficiency: 0.5,
		},
		"observed usage without request": {
			alloc:          alloc(10, 0, gpuAlloc(f(0), f(0.5))),
			reconcile:      true,
			wantGPUCost:    10,
			wantObserved:   10,
			wantWeighted:   10,
			wantEfficiency: 1,
		},
		"observed nil request excluded": {
			alloc:          alloc(10, 0, gpuAlloc(nil, f(0.5))),
			reconcile:      true,
			wantGPUCost:    10,
			wantObserved:   0,
			wantWeighted:   0,
			wantEfficiency: 0,
		},
		"reconcile applies adjustment": {
			alloc:          alloc(10, -2, gpuAlloc(f(1), f(1))),
			reconcile:      true,
			wantGPUCost:    8,
			wantObserved:   8,
			wantWeighted:   8,
			wantEfficiency: 1,
		},
		"no reconcile reverts adjustment": {
			alloc:          alloc(10, -2, gpuAlloc(f(1), f(1))),
			reconcile:      false,
			wantGPUCost:    10,
			wantObserved:   10,
			wantWeighted:   10,
			wantEfficiency: 1,
		},
		"observed gpu with zero cost": {
			alloc:          alloc(0, 0, gpuAlloc(f(1), f(0.5))),
			reconcile:      true,
			wantGPUCost:    0,
			wantObserved:   0,
			wantWeighted:   0,
			wantEfficiency: 0,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			sa := NewSummaryAllocation(tc.alloc, tc.reconcile, tc.reconcile)
			if !util.IsApproximately(sa.GPUCost, tc.wantGPUCost) {
				t.Errorf("GPUCost = %f, want %f", sa.GPUCost, tc.wantGPUCost)
			}
			if !util.IsApproximately(sa.gpuObservedCost, tc.wantObserved) {
				t.Errorf("gpuObservedCost = %f, want %f", sa.gpuObservedCost, tc.wantObserved)
			}
			if !util.IsApproximately(sa.gpuObservedCostEfficiency, tc.wantWeighted) {
				t.Errorf("gpuObservedCostEfficiency = %f, want %f", sa.gpuObservedCostEfficiency, tc.wantWeighted)
			}
			if !util.IsApproximately(sa.GPUEfficiency(), tc.wantEfficiency) {
				t.Errorf("GPUEfficiency() = %f, want %f", sa.GPUEfficiency(), tc.wantEfficiency)
			}
		})
	}
}

// TestSummaryAllocation_GPUEfficiency_Grouping verifies the grouping control
// from #4269: cost-weighted GPU efficiency must be accumulated before
// grouping, idle observed GPUs must stay in the denominator, and unobserved
// GPUs must be excluded from both numerator and denominator.
func TestSummaryAllocation_GPUEfficiency_Grouping(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	s := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	e := s.Add(time.Hour)

	alloc := func(cost float64, request, usage *float64) *Allocation {
		var gpu *GPUAllocation
		if request != nil || usage != nil {
			gpu = &GPUAllocation{GPURequestAverage: request, GPUUsageAverage: usage}
		}
		return &Allocation{
			Name:          "cluster1/namespace1/pod1/container1",
			Properties:    &AllocationProperties{},
			Start:         s,
			End:           e,
			GPUCost:       cost,
			GPUAllocation: gpu,
		}
	}
	busy := func(cost float64) *SummaryAllocation {
		return NewSummaryAllocation(alloc(cost, f(1), f(1)), true, true)
	}
	idle := func(cost float64) *SummaryAllocation {
		return NewSummaryAllocation(alloc(cost, f(1), f(0)), true, true)
	}
	unobserved := func(cost float64) *SummaryAllocation {
		return NewSummaryAllocation(alloc(cost, nil, nil), true, true)
	}
	missingRequest := func(cost float64) *SummaryAllocation {
		return NewSummaryAllocation(alloc(cost, nil, f(0.5)), true, true)
	}
	zeroCostObserved := func() *SummaryAllocation {
		return NewSummaryAllocation(alloc(0, f(1), f(0.5)), true, true)
	}

	t.Run("busy 10 idle 90", func(t *testing.T) {
		sa := busy(10)
		if err := sa.Add(idle(90)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if !util.IsApproximately(sa.GPUCost, 100) {
			t.Errorf("GPUCost = %f, want 100", sa.GPUCost)
		}
		// Grouped usage over grouped request would give 1/2 = 0.5; cost
		// weighting gives 0.10.
		if !util.IsApproximately(*sa.GPURequestAverage, 2) || !util.IsApproximately(*sa.GPUUsageAverage, 1) {
			t.Errorf("unexpected GPU averages request=%f usage=%f", *sa.GPURequestAverage, *sa.GPUUsageAverage)
		}
		if got := *sa.GPUUsageAverage / *sa.GPURequestAverage; !util.IsApproximately(got, 0.5) {
			t.Errorf("unweighted GPU ratio = %f, want 0.5", got)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0.10) {
			t.Errorf("GPUEfficiency() = %f, want 0.10", got)
		}
	})

	t.Run("busy 90 idle 10", func(t *testing.T) {
		sa := busy(90)
		if err := sa.Add(idle(10)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0.90) {
			t.Errorf("GPUEfficiency() = %f, want 0.90", got)
		}
	})

	t.Run("add order does not matter", func(t *testing.T) {
		sa := idle(90)
		if err := sa.Add(busy(10)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0.10) {
			t.Errorf("GPUEfficiency() = %f, want 0.10", got)
		}
	})

	t.Run("observed idle and unobserved stay separate", func(t *testing.T) {
		sa := idle(10)
		if err := sa.Add(unobserved(90)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if !util.IsApproximately(sa.GPUCost, 100) {
			t.Errorf("GPUCost = %f, want 100", sa.GPUCost)
		}
		if !util.IsApproximately(sa.gpuObservedCost, 10) {
			t.Errorf("gpuObservedCost = %f, want 10", sa.gpuObservedCost)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0) {
			t.Errorf("GPUEfficiency() = %f, want 0", got)
		}
	})

	t.Run("unobserved excluded from denominator", func(t *testing.T) {
		sa := busy(10)
		if err := sa.Add(unobserved(90)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if !util.IsApproximately(sa.GPUCost, 100) {
			t.Errorf("GPUCost = %f, want 100", sa.GPUCost)
		}
		if !util.IsApproximately(sa.gpuObservedCost, 10) {
			t.Errorf("gpuObservedCost = %f, want 10", sa.gpuObservedCost)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 1) {
			t.Errorf("GPUEfficiency() = %f, want 1", got)
		}
	})

	t.Run("missing request is excluded", func(t *testing.T) {
		sa := busy(10)
		if err := sa.Add(missingRequest(90)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if !util.IsApproximately(sa.GPUCost, 100) {
			t.Errorf("GPUCost = %f, want 100", sa.GPUCost)
		}
		if !util.IsApproximately(sa.gpuObservedCost, 10) {
			t.Errorf("gpuObservedCost = %f, want 10", sa.gpuObservedCost)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 1) {
			t.Errorf("GPUEfficiency() = %f, want 1", got)
		}
	})

	t.Run("zero cost observed does not fall back", func(t *testing.T) {
		sa := zeroCostObserved()
		if err := sa.Add(unobserved(100)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if !util.IsApproximately(sa.GPUCost, 100) {
			t.Errorf("GPUCost = %f, want 100", sa.GPUCost)
		}
		if !util.IsApproximately(sa.gpuObservedCost, 0) {
			t.Errorf("gpuObservedCost = %f, want 0", sa.gpuObservedCost)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0) {
			t.Errorf("GPUEfficiency() = %f, want 0", got)
		}
	})

	t.Run("zero cost observed with busy observed", func(t *testing.T) {
		sa := zeroCostObserved()
		if err := sa.Add(busy(10)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 1) {
			t.Errorf("GPUEfficiency() = %f, want 1", got)
		}
	})

	t.Run("clone and equal preserve accumulators", func(t *testing.T) {
		sa := busy(10)
		if err := sa.Add(idle(90)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		clone := sa.Clone()
		if !sa.Equal(clone) {
			t.Fatalf("expected Clone to Equal original")
		}
		if got := clone.GPUEfficiency(); !util.IsApproximately(got, 0.10) {
			t.Errorf("cloned GPUEfficiency() = %f, want 0.10", got)
		}
		clone.gpuObservedCostEfficiency = 20
		if sa.Equal(clone) {
			t.Errorf("expected Equal to detect differing observed cost efficiency")
		}
		clone.gpuObservedCostEfficiency = sa.gpuObservedCostEfficiency
		clone.gpuObserved = false
		if sa.Equal(clone) {
			t.Errorf("expected Equal to detect differing observed flag")
		}
	})

	t.Run("summary allocation set insert groups accumulators", func(t *testing.T) {
		sas := &SummaryAllocationSet{
			SummaryAllocations: map[string]*SummaryAllocation{},
			Window:             NewWindow(&s, &e),
		}
		if err := sas.Insert(busy(10)); err != nil {
			t.Fatalf("Insert: %s", err)
		}
		if err := sas.Insert(idle(90)); err != nil {
			t.Fatalf("Insert: %s", err)
		}
		sa, ok := sas.SummaryAllocations["cluster1/namespace1/pod1/container1"]
		if !ok {
			t.Fatalf("expected grouped SummaryAllocation")
		}
		if got := sa.GPUEfficiency(); !util.IsApproximately(got, 0.10) {
			t.Errorf("GPUEfficiency() = %f, want 0.10", got)
		}
	})

	t.Run("gpu request average preserved across insertion orders", func(t *testing.T) {
		nonGPUFirst := unobserved(0)
		if err := nonGPUFirst.Add(busy(10)); err != nil {
			t.Fatalf("Add: %s", err)
		}
		gpuFirst := busy(10)
		if err := gpuFirst.Add(unobserved(0)); err != nil {
			t.Fatalf("Add: %s", err)
		}

		if nonGPUFirst.GPURequestAverage == nil || gpuFirst.GPURequestAverage == nil {
			t.Fatalf("expected non-nil GPURequestAverage for both orders")
		}
		if !util.IsApproximately(*nonGPUFirst.GPURequestAverage, 1) {
			t.Errorf("non-GPU first GPURequestAverage = %f, want 1", *nonGPUFirst.GPURequestAverage)
		}
		if !util.IsApproximately(*gpuFirst.GPURequestAverage, 1) {
			t.Errorf("GPU first GPURequestAverage = %f, want 1", *gpuFirst.GPURequestAverage)
		}
	})
}

func TestSummaryAllocationSetRange_AccumulateByQuarter(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	day1Start := time.Date(2025, time.March, 30, 0, 0, 0, 0, time.UTC)
	day2Start := time.Date(2025, time.March, 31, 0, 0, 0, 0, time.UTC)
	day3Start := time.Date(2025, time.April, 1, 0, 0, 0, 0, time.UTC)
	day3End := time.Date(2025, time.April, 2, 0, 0, 0, 0, time.UTC)

	makeSet := func(start, end time.Time, gpuCost float64, req, usage *float64) *SummaryAllocationSet {
		sa := NewSummaryAllocation(&Allocation{
			Name:          "cluster1/namespace1/pod1/container1",
			Properties:    &AllocationProperties{Cluster: "cluster1", Namespace: "namespace1"},
			Start:         start,
			End:           end,
			GPUCost:       gpuCost,
			GPUAllocation: &GPUAllocation{GPURequestAverage: req, GPUUsageAverage: usage},
		}, true, true)
		return &SummaryAllocationSet{
			SummaryAllocations: map[string]*SummaryAllocation{sa.Name: sa},
			Window:             NewClosedWindow(start, end),
		}
	}

	sasr := NewSummaryAllocationSetRange(
		makeSet(day1Start, day2Start, 10, f(1), f(1)),
		makeSet(day2Start, day3Start, 90, f(1), f(0)),
		makeSet(day3Start, day3End, 50, f(1), f(0.5)),
	)

	acc, err := sasr.Accumulate(AccumulateOptionQuarter)
	if err != nil {
		t.Fatalf("Accumulate(quarter): %s", err)
	}
	if len(acc.SummaryAllocationSets) != 2 {
		t.Fatalf("expected 2 quarter sets, got %d", len(acc.SummaryAllocationSets))
	}

	q1 := acc.SummaryAllocationSets[0].SummaryAllocations["cluster1/namespace1/pod1/container1"]
	if got := q1.GPUEfficiency(); !util.IsApproximately(got, 0.10) {
		t.Errorf("Q1 GPUEfficiency() = %f, want 0.10", got)
	}

	q2 := acc.SummaryAllocationSets[1].SummaryAllocations["cluster1/namespace1/pod1/container1"]
	if got := q2.GPUEfficiency(); !util.IsApproximately(got, 0.50) {
		t.Errorf("Q2 GPUEfficiency() = %f, want 0.50", got)
	}
}

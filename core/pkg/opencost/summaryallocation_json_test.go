package opencost

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
)

func TestSummaryAllocationSetRangeResponse_MarshalJSON(t *testing.T) {
	// Set a 1-day (start, end)
	s := time.Date(2023, time.March, 13, 0, 0, 0, 0, time.UTC)
	e := s.Add(timeutil.Day)

	// Set some basic numbers that can be used to asset accuracy later
	adjustment := -0.14
	bytes := 2183471523842.00
	cores := 2.78
	cost := 12.50
	gpus := 1.00

	// Test a normal allocation for numerical accuracy
	alloc := &Allocation{
		Name: "cluster/node/namespace/pod/alloc",
		Properties: &AllocationProperties{
			Cluster:   "cluster",
			Node:      "node",
			Namespace: "namespace",
			Pod:       "pod",
			Container: "alloc",
		},
		CPUCoreHours:               cores,
		CPUCoreRequestAverage:      cores,
		CPUCoreUsageAverage:        cores,
		CPUCost:                    cost,
		CPUCostAdjustment:          adjustment,
		GPUHours:                   gpus,
		GPUCost:                    cost,
		GPUCostAdjustment:          adjustment,
		NetworkTransferBytes:       bytes,
		NetworkReceiveBytes:        bytes,
		NetworkCost:                cost,
		NetworkCrossZoneCost:       cost,
		NetworkCrossRegionCost:     cost,
		NetworkInternetCost:        cost,
		NetworkCostAdjustment:      adjustment,
		LoadBalancerCost:           cost,
		LoadBalancerCostAdjustment: adjustment,
		PVs: PVAllocations{
			PVKey{Cluster: "cluster", Name: "pv"}: &PVAllocation{
				ByteHours: bytes,
				Cost:      cost,
			},
		},
		PVCostAdjustment:       adjustment,
		RAMByteHours:           bytes,
		RAMBytesRequestAverage: bytes,
		RAMBytesUsageAverage:   bytes,
		RAMCost:                cost,
		RAMCostAdjustment:      adjustment,
		SharedCost:             cost,
		ExternalCost:           cost,
	}

	// Test an allocation with NaN values for JSON marshal errors
	allocWithNaN := &Allocation{
		Name: "cluster/node/namespace/pod/nan",
		Properties: &AllocationProperties{
			Cluster:   "cluster",
			Node:      "node",
			Namespace: "namespace",
			Pod:       "pod",
			Container: "nan",
		},
		CPUCoreHours:               math.NaN(),
		CPUCoreRequestAverage:      math.NaN(),
		CPUCoreUsageAverage:        math.NaN(),
		CPUCost:                    math.NaN(),
		CPUCostAdjustment:          math.NaN(),
		GPUHours:                   gpus,
		GPUCost:                    cost,
		GPUCostAdjustment:          adjustment,
		NetworkTransferBytes:       bytes,
		NetworkReceiveBytes:        bytes,
		NetworkCost:                cost,
		NetworkCrossZoneCost:       cost,
		NetworkCrossRegionCost:     cost,
		NetworkInternetCost:        cost,
		NetworkCostAdjustment:      adjustment,
		LoadBalancerCost:           cost,
		LoadBalancerCostAdjustment: adjustment,
		PVs: PVAllocations{
			PVKey{Cluster: "cluster", Name: "pv"}: &PVAllocation{
				ByteHours: bytes,
				Cost:      cost,
			},
		},
		PVCostAdjustment:       adjustment,
		RAMByteHours:           bytes,
		RAMBytesRequestAverage: bytes,
		RAMBytesUsageAverage:   bytes,
		RAMCost:                cost,
		RAMCostAdjustment:      adjustment,
		SharedCost:             cost,
		ExternalCost:           cost,
	}

	// Convert to SummaryAllocationSetRange
	as := NewAllocationSet(s, e, alloc, allocWithNaN)
	sas := NewSummaryAllocationSet(as, nil, nil, true, true)
	sasr := NewSummaryAllocationSetRange(sas)

	// Confirm that SummaryAllocationSetRange does error because on NaN
	_, err := json.Marshal(sasr)
	if err == nil {
		t.Fatalf("expected NaN values to cause error")
	}

	// Convert to response
	sasrr := sasr.ToResponse()

	// Confirm that same SummaryAllocationSetRangeResponse does NOT error
	_, err = json.Marshal(sasrr)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSummaryAllocationResponse_GPUEfficiency(t *testing.T) {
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

	cases := map[string]struct {
		alloc *Allocation
		want  float64
	}{
		"observed busy gpu":  {alloc: alloc(10, f(1), f(1)), want: 1},
		"observed idle gpu":  {alloc: alloc(10, f(1), f(0)), want: 0},
		"unobserved gpu":     {alloc: alloc(10, nil, nil), want: 0},
		"nil request":        {alloc: alloc(10, nil, f(0.5)), want: 0},
		"zero cost observed": {alloc: alloc(0, f(1), f(0.5)), want: 0},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp := NewSummaryAllocation(tc.alloc, true, true).ToResponse()
			if resp.GPUEfficiency == nil {
				t.Fatalf("expected non-nil GPUEfficiency")
			}
			if !util.IsApproximately(*resp.GPUEfficiency, tc.want) {
				t.Errorf("GPUEfficiency = %f, want %f", *resp.GPUEfficiency, tc.want)
			}

			bs, err := json.Marshal(resp)
			if err != nil {
				t.Fatalf("json.Marshal: %s", err)
			}
			var fields map[string]any
			if err := json.Unmarshal(bs, &fields); err != nil {
				t.Fatalf("json.Unmarshal: %s", err)
			}
			if _, ok := fields["gpuEfficiency"]; !ok {
				t.Errorf("expected gpuEfficiency in JSON response")
			}
		})
	}

	t.Run("grouped response uses cost weighted efficiency", func(t *testing.T) {
		busy := NewSummaryAllocation(alloc(10, f(1), f(1)), true, true)
		idle := NewSummaryAllocation(alloc(90, f(1), f(0)), true, true)
		if err := busy.Add(idle); err != nil {
			t.Fatalf("Add: %s", err)
		}
		resp := busy.ToResponse()
		if resp.GPUEfficiency == nil || !util.IsApproximately(*resp.GPUEfficiency, 0.10) {
			t.Errorf("GPUEfficiency = %v, want 0.10", resp.GPUEfficiency)
		}
	})

	t.Run("unobserved cost does not change response efficiency", func(t *testing.T) {
		busy := NewSummaryAllocation(alloc(10, f(1), f(1)), true, true)
		unobserved := NewSummaryAllocation(alloc(90, nil, nil), true, true)
		if err := busy.Add(unobserved); err != nil {
			t.Fatalf("Add: %s", err)
		}
		resp := busy.ToResponse()
		if resp.GPUEfficiency == nil || !util.IsApproximately(*resp.GPUEfficiency, 1) {
			t.Errorf("GPUEfficiency = %v, want 1", resp.GPUEfficiency)
		}
		if resp.GPUCost == nil || !util.IsApproximately(*resp.GPUCost, 100) {
			t.Errorf("GPUCost = %v, want 100", resp.GPUCost)
		}
	})
}

func TestSummaryAllocation_MarshalJSON_GPUEfficiency(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	s := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	e := s.Add(time.Hour)

	sa := NewSummaryAllocation(&Allocation{
		Name:          "cluster1/namespace1/pod1/container1",
		Properties:    &AllocationProperties{},
		Start:         s,
		End:           e,
		GPUCost:       10,
		GPUAllocation: &GPUAllocation{GPURequestAverage: f(1), GPUUsageAverage: f(1)},
	}, true, true)

	bs, err := json.Marshal(sa)
	if err != nil {
		t.Fatalf("json.Marshal: %s", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(bs, &fields); err != nil {
		t.Fatalf("json.Unmarshal: %s", err)
	}
	if _, ok := fields["efficiency"]; !ok {
		t.Errorf("expected efficiency in raw JSON")
	}
	if _, ok := fields["gpuEfficiency"]; !ok {
		t.Errorf("expected gpuEfficiency in raw JSON")
	}
	if got := fields["gpuEfficiency"].(float64); !util.IsApproximately(got, 1) {
		t.Errorf("gpuEfficiency = %f, want 1", got)
	}

	nilBS, err := json.Marshal((*SummaryAllocation)(nil))
	if err != nil {
		t.Fatalf("json.Marshal nil: %s", err)
	}
	if string(nilBS) != "null" {
		t.Errorf("nil SummaryAllocation marshaled to %s, want null", nilBS)
	}
}

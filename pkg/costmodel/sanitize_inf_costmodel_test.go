package costmodel

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
)

func TestSingleBatchAllocation_SanitizeNestedInfPreservesScalarNaN(t *testing.T) {
	posInf := math.Inf(1)
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	as := opencost.NewAllocationSet(
		start,
		end,
		&opencost.Allocation{
			Name:    "ns/pod/container",
			CPUCost: math.NaN(),
			RawAllocationOnly: &opencost.RawAllocationOnlyData{
				GPUUsageMax: &posInf,
			},
		},
	)

	if _, err := json.Marshal(as); err == nil {
		t.Fatal("expected json.Marshal to fail on unsanitized +Inf GPUUsageMax")
	}

	as.SanitizeNestedNaN()

	alloc := as.Get("ns/pod/container")
	if alloc == nil || alloc.RawAllocationOnly == nil {
		t.Fatal("expected allocation and RawAllocationOnly to be present")
	}
	if alloc.RawAllocationOnly.GPUUsageMax != nil {
		t.Fatalf("expected GPUUsageMax to be nil after SanitizeNestedNaN, got %v", *alloc.RawAllocationOnly.GPUUsageMax)
	}
	if !math.IsNaN(alloc.CPUCost) {
		t.Fatalf("expected top-level NaN CPUCost to be preserved, got %v", alloc.CPUCost)
	}
	raw, err := json.Marshal(as)
	if err != nil {
		t.Fatalf("expected json.Marshal to succeed after SanitizeNestedNaN, got %v", err)
	}
	if !strings.Contains(string(raw), `"cpuCost":null`) {
		t.Fatalf("expected cpuCost to serialize as null, got %s", string(raw))
	}
}

func TestMultiBatchPV_SanitizeBeforeSumPreservesValidCharge(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	mid := start.Add(time.Hour)
	end := mid.Add(time.Hour)
	key := opencost.PVKey{Cluster: "c1", Name: "pv-1"}

	b1 := opencost.NewAllocationSet(start, mid, &opencost.Allocation{
		Name: "ns/pod/c",
		PVs:  opencost.PVAllocations{key: {Cost: math.Inf(1)}},
	})
	b2 := opencost.NewAllocationSet(mid, end, &opencost.Allocation{
		Name: "ns/pod/c",
		PVs:  opencost.PVAllocations{key: {Cost: 5.0}},
	})

	b1.SanitizeNestedNaN()
	b2.SanitizeNestedNaN()
	asr := opencost.NewAllocationSetRange(b1, b2)
	acc, err := asr.Accumulate(opencost.AccumulateOptionAll)
	if err != nil {
		t.Fatalf("Accumulate failed: %v", err)
	}
	set, err := acc.Get(0)
	if err != nil {
		t.Fatalf("acc.Get(0) failed: %v", err)
	}
	got := set.Get("ns/pod/c").PVs[key].Cost
	if got != 5.0 {
		t.Fatalf("expected valid batch PV cost 5.0 to be preserved, got %v", got)
	}
}

func TestPARC_ComputePercentagesSkipsNonFiniteAndSanitizes(t *testing.T) {
	parc := opencost.ProportionalAssetResourceCost{
		Name:                "node-1",
		CPUProportionalCost: math.Inf(1),
		CPUTotalCost:        10,
		RAMProportionalCost: 5,
		RAMTotalCost:        10,
	}
	opencost.ComputePercentages(&parc)
	if !math.IsInf(parc.CPUPercentage, 1) {
		t.Fatalf("expected +Inf CPUPercentage before SanitizeNaN, got %v", parc.CPUPercentage)
	}
	if parc.NodeResourceCostPercentage != 0.25 {
		t.Fatalf("expected RAM contribution 0.25 to be preserved, got %v", parc.NodeResourceCostPercentage)
	}

	parcs := opencost.ProportionalAssetResourceCosts{"node-1": parc}
	if _, err := json.Marshal(parcs); err == nil {
		t.Fatal("expected json.Marshal to fail on unsanitized +Inf CPUPercentage")
	}

	parcs.SanitizeNaN()

	if parcs["node-1"].CPUPercentage != 0 {
		t.Fatalf("expected CPUPercentage = 0 after SanitizeNaN, got %v", parcs["node-1"].CPUPercentage)
	}
	if parcs["node-1"].NodeResourceCostPercentage != 0.25 {
		t.Fatalf("expected NodeResourceCostPercentage = 0.25 after SanitizeNaN, got %v", parcs["node-1"].NodeResourceCostPercentage)
	}
	if _, err := json.Marshal(parcs); err != nil {
		t.Fatalf("expected json.Marshal to succeed after SanitizeNaN, got %v", err)
	}
}

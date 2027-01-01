package costmodel

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
)

func TestSingleBatchAllocation_SanitizeNestedInf(t *testing.T) {
	posInf := math.Inf(1)
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	as := opencost.NewAllocationSet(
		start,
		end,
		&opencost.Allocation{
			Name: "ns/pod/container",
			RawAllocationOnly: &opencost.RawAllocationOnlyData{
				GPUUsageMax: &posInf,
			},
		},
	)

	if _, err := json.Marshal(as); err == nil {
		t.Fatal("expected json.Marshal to fail on unsanitized +Inf GPUUsageMax")
	}

	as.SanitizeNaN()

	alloc := as.Get("ns/pod/container")
	if alloc == nil || alloc.RawAllocationOnly == nil {
		t.Fatal("expected allocation and RawAllocationOnly to be present")
	}
	if alloc.RawAllocationOnly.GPUUsageMax != nil {
		t.Fatalf("expected GPUUsageMax to be nil after SanitizeNaN, got %v", *alloc.RawAllocationOnly.GPUUsageMax)
	}
	if _, err := json.Marshal(as); err != nil {
		t.Fatalf("expected json.Marshal to succeed after SanitizeNaN, got %v", err)
	}
}

func TestPARC_ComputePercentagesThenSanitize(t *testing.T) {
	parc := opencost.ProportionalAssetResourceCost{
		Name:                "node-1",
		CPUProportionalCost: math.Inf(1),
		CPUTotalCost:        10,
	}
	opencost.ComputePercentages(&parc)
	if !math.IsInf(parc.CPUPercentage, 1) {
		t.Fatalf("expected +Inf CPUPercentage before SanitizeNaN, got %v", parc.CPUPercentage)
	}

	parcs := opencost.ProportionalAssetResourceCosts{"node-1": parc}
	if _, err := json.Marshal(parcs); err == nil {
		t.Fatal("expected json.Marshal to fail on unsanitized +Inf CPUPercentage")
	}

	parcs.SanitizeNaN()

	if parcs["node-1"].CPUPercentage != 0 {
		t.Fatalf("expected CPUPercentage = 0 after SanitizeNaN, got %v", parcs["node-1"].CPUPercentage)
	}
	if _, err := json.Marshal(parcs); err != nil {
		t.Fatalf("expected json.Marshal to succeed after SanitizeNaN, got %v", err)
	}
}

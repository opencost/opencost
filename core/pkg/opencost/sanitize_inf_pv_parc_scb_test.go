package opencost

import (
	"encoding/json"
	"math"
	"testing"
)

func TestPVAllocation_SanitizeNaN_Inf(t *testing.T) {
	var nilPV *PVAllocation
	nilPV.SanitizeNaN() // must not panic

	pv := &PVAllocation{
		ByteHours: math.Inf(1),
		Cost:      math.Inf(-1),
	}
	pv.SanitizeNaN()
	if pv.ByteHours != 0 || pv.Cost != 0 {
		t.Fatalf("expected zeros after SanitizeNaN, got %+v", pv)
	}
	if _, err := json.Marshal(pv); err != nil {
		t.Fatalf("json.Marshal failed after SanitizeNaN: %v", err)
	}
}

func TestProportionalAssetResourceCosts_SanitizeNaN_Inf(t *testing.T) {
	pos := math.Inf(1)
	neg := math.Inf(-1)
	parcs := ProportionalAssetResourceCosts{
		"node-1": {
			Name:                         "node-1",
			CPUPercentage:                pos,
			GPUPercentage:                neg,
			RAMPercentage:                pos,
			LoadBalancerPercentage:       neg,
			PVPercentage:                 pos,
			NodeResourceCostPercentage:   neg,
			GPUTotalCost:                 pos,
			GPUProportionalCost:          neg,
			CPUTotalCost:                 pos,
			CPUProportionalCost:          neg,
			RAMTotalCost:                 pos,
			RAMProportionalCost:          neg,
			LoadBalancerProportionalCost: pos,
			LoadBalancerTotalCost:        neg,
			PVProportionalCost:           pos,
			PVTotalCost:                  neg,
		},
	}
	parcs.SanitizeNaN()
	p := parcs["node-1"]
	fields := []float64{
		p.CPUPercentage, p.GPUPercentage, p.RAMPercentage,
		p.LoadBalancerPercentage, p.PVPercentage, p.NodeResourceCostPercentage,
		p.GPUTotalCost, p.GPUProportionalCost, p.CPUTotalCost, p.CPUProportionalCost,
		p.RAMTotalCost, p.RAMProportionalCost, p.LoadBalancerProportionalCost,
		p.LoadBalancerTotalCost, p.PVProportionalCost, p.PVTotalCost,
	}
	for i, v := range fields {
		if v != 0 {
			t.Fatalf("field[%d] = %v, want 0", i, v)
		}
	}
	if _, err := json.Marshal(parcs); err != nil {
		t.Fatalf("json.Marshal failed after SanitizeNaN: %v", err)
	}
}

func TestSharedCostBreakdowns_SanitizeNaN_Inf(t *testing.T) {
	scbs := SharedCostBreakdowns{
		"shared": {
			Name:         "shared",
			CPUCost:      math.Inf(1),
			GPUCost:      math.Inf(-1),
			RAMCost:      math.Inf(1),
			PVCost:       math.Inf(-1),
			NetworkCost:  math.Inf(1),
			LBCost:       math.Inf(-1),
			ExternalCost: math.Inf(1),
			TotalCost:    math.Inf(-1),
		},
	}
	scbs.SanitizeNaN()
	s := scbs["shared"]
	for i, v := range []float64{s.CPUCost, s.GPUCost, s.RAMCost, s.PVCost, s.NetworkCost, s.LBCost, s.ExternalCost, s.TotalCost} {
		if v != 0 {
			t.Fatalf("field[%d] = %v, want 0", i, v)
		}
	}
	if _, err := json.Marshal(scbs); err != nil {
		t.Fatalf("json.Marshal failed after SanitizeNaN: %v", err)
	}
}

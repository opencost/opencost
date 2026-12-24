package opencost

import (
	"testing"
	"time"
)

func TestSummaryAllocation_AddKeepsGPURequestAverageFromOther(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mid := start.Add(time.Hour)
	end := start.Add(2 * time.Hour)
	request := 2.0
	usage := 1.0

	lhs := &SummaryAllocation{
		Name:  "cluster/namespace/pod/container",
		Start: start,
		End:   mid,
	}
	rhs := &SummaryAllocation{
		Name:              "cluster/namespace/pod/container",
		Start:             mid,
		End:               end,
		GPURequestAverage: &request,
		GPUUsageAverage:   &usage,
	}

	if err := lhs.Add(rhs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if lhs.GPURequestAverage == nil {
		t.Fatalf("GPURequestAverage is nil after adding a SummaryAllocation with GPURequestAverage=%v", request)
	}
	if got, want := *lhs.GPURequestAverage, 1.0; got != want {
		t.Errorf("GPURequestAverage = %v, want %v", got, want)
	}
	if lhs.GPUUsageAverage == nil || *lhs.GPUUsageAverage != 0.5 {
		t.Errorf("GPUUsageAverage = %v, want 0.5", lhs.GPUUsageAverage)
	}
}

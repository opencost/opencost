package main

import (
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedZeroRequestFixturePreservesAllocationHistory(t *testing.T) {
	assertAllocationHistory(t, "../../zero-request.json", map[string]float64{
		metric.ContainerCPUAllocation:         0.25,
		metric.ContainerMemoryAllocationBytes: 805306368,
	})
}

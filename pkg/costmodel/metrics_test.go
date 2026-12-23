package costmodel

import (
	"math"
	"reflect"
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
)

func TestGPUAllocationForRequest(t *testing.T) {
	tests := []struct {
		name    string
		request float64
		node    *models.Node
		want    float64
	}{
		{
			name:    "node not found keeps the request",
			request: 1,
			node:    nil,
			want:    1,
		},
		{
			name:    "dedicated GPUs keep the request",
			request: 2,
			node:    &models.Node{GPU: "4.000000", VGPU: "4.000000"},
			want:    2,
		},
		{
			name:    "time-sliced GPU with 4 replicas",
			request: 1,
			node:    &models.Node{GPU: "1.000000", VGPU: "4.000000"},
			want:    0.25,
		},
		{
			name:    "two replicas on a node with 2 GPUs shared 8 ways",
			request: 2,
			node:    &models.Node{GPU: "2.000000", VGPU: "16.000000"},
			want:    0.25,
		},
		{
			name:    "AWS vGPU",
			request: 5,
			node:    &models.Node{GPU: "1.000000", VGPU: "10.000000"},
			want:    0.5,
		},
		{
			name:    "missing VGPU keeps the request",
			request: 1,
			node:    &models.Node{GPU: "1.000000"},
			want:    1,
		},
		{
			name:    "zero VGPU keeps the request",
			request: 1,
			node:    &models.Node{GPU: "1.000000", VGPU: "0"},
			want:    1,
		},
		{
			name:    "unparsable GPU keeps the request",
			request: 1,
			node:    &models.Node{GPU: "", VGPU: "4.000000"},
			want:    1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := gpuAllocationForRequest(tt.request, tt.node); got != tt.want {
				t.Errorf("gpuAllocationForRequest(%v) = %v, want %v", tt.request, got, tt.want)
			}
		})
	}
}

func TestNodeCostRecordedAfterZeroFirstPrice(t *testing.T) {
	prices := []float64{0, 0, 0.031, 0.031, 0.032}

	avg, count := prices[0], 1.0
	var recorded []float64
	for _, p := range prices[1:] {
		if !shouldRecordCost(p, avg) {
			continue
		}
		recorded = append(recorded, p)
		avg, count = addCostDataPoint(avg, count, p)
	}

	want := []float64{0.031, 0.031, 0.032}
	if !reflect.DeepEqual(recorded, want) {
		t.Fatalf("recorded %v, want %v", recorded, want)
	}
	if math.Abs(avg-(0.031+0.031+0.032)/3) > 1e-9 {
		t.Fatalf("average %v includes the zero prices", avg)
	}
}

func TestShouldRecordCost(t *testing.T) {
	tests := map[string]struct {
		cost, average float64
		want          bool
	}{
		"zero cost before pricing loads": {cost: 0, average: 0, want: false},
		"zero cost after real prices":    {cost: 0, average: 0.03, want: false},
		"first real price":               {cost: 0.03, average: 0, want: true},
		"normal price":                   {cost: 0.05, average: 0.04, want: true},
		"spike":                          {cost: 5, average: 0.04, want: false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := shouldRecordCost(tt.cost, tt.average); got != tt.want {
				t.Fatalf("shouldRecordCost(%v, %v) = %v, want %v", tt.cost, tt.average, got, tt.want)
			}
		})
	}
}

func TestIsCostOutlier(t *testing.T) {
	tests := map[string]struct {
		cost, average float64
		want          bool
	}{
		"zero average":          {cost: 0.05, average: 0, want: false},
		"zero cost and average": {cost: 0, average: 0, want: false},
		"normal price":          {cost: 0.05, average: 0.04, want: false},
		"just under cutoff":     {cost: 1.19, average: 0.04, want: false},
		"spike":                 {cost: 5, average: 0.04, want: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := isCostOutlier(tt.cost, tt.average); got != tt.want {
				t.Fatalf("isCostOutlier(%v, %v) = %v, want %v", tt.cost, tt.average, got, tt.want)
			}
		})
	}
}

func TestAddCostDataPoint(t *testing.T) {
	avg, count := addCostDataPoint(0, 1, 0.04)
	if avg != 0.04 || count != 1 {
		t.Fatalf("from zero average: got (%v, %v), want (0.04, 1)", avg, count)
	}
	avg, count = addCostDataPoint(0.04, 1, 0.06)
	if math.Abs(avg-0.05) > 1e-9 || count != 2 {
		t.Fatalf("got (%v, %v), want (0.05, 2)", avg, count)
	}
}

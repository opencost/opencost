package migutil

import (
	"math"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestParseResource(t *testing.T) {
	tests := []struct {
		name string
		want Profile
		ok   bool
	}{
		{"nvidia.com/mig-1g.10gb", Profile{ComputeSlices: 1, GPUInstanceSlices: 1, MemoryGB: 10}, true},
		{"nvidia.com/mig-3g.40gb", Profile{ComputeSlices: 3, GPUInstanceSlices: 3, MemoryGB: 40}, true},
		{"nvidia.com/mig-7g.80gb", Profile{ComputeSlices: 7, GPUInstanceSlices: 7, MemoryGB: 80}, true},
		{"nvidia.com/mig-1g.23gb", Profile{ComputeSlices: 1, GPUInstanceSlices: 1, MemoryGB: 23}, true},
		// compute instance profile: 1 of the 3 compute slices of a 3g instance
		{"nvidia.com/mig-1c.3g.40gb", Profile{ComputeSlices: 1, GPUInstanceSlices: 3, MemoryGB: 40}, true},
		// profiles with media extensions or other suffixes
		{"nvidia.com/mig-1g.10gb+me", Profile{ComputeSlices: 1, GPUInstanceSlices: 1, MemoryGB: 10}, true},
		{"nvidia.com/mig-1g.24gb-me", Profile{ComputeSlices: 1, GPUInstanceSlices: 1, MemoryGB: 24}, true},
		{"nvidia.com/mig-4g.96gb+me.all", Profile{ComputeSlices: 4, GPUInstanceSlices: 4, MemoryGB: 96}, true},
		{"nvidia.com/gpu", Profile{}, false},
		{"nvidia.com/gpu.shared", Profile{}, false},
		{"k8s.amazonaws.com/vgpu", Profile{}, false},
		{"nvidia.com/mig-0g.10gb", Profile{}, false},
		{"example.com/mig-1g.10gb", Profile{}, false},
	}
	for _, tt := range tests {
		got, ok := ParseResource(tt.name)
		if ok != tt.ok || got != tt.want {
			t.Errorf("ParseResource(%q) = %+v, %v; want %+v, %v", tt.name, got, ok, tt.want, tt.ok)
		}
	}
}

func TestGPUFraction(t *testing.T) {
	tests := []struct {
		resource string
		product  string
		want     float64
	}{
		{"nvidia.com/mig-1g.10gb", "NVIDIA-H100-80GB-HBM3", 1.0 / 7},
		{"nvidia.com/mig-3g.40gb", "NVIDIA-A100-SXM4-80GB", 3.0 / 7},
		{"nvidia.com/mig-7g.80gb", "NVIDIA-A100-SXM4-80GB", 1},
		{"nvidia.com/mig-1g.23gb", "NVIDIA-B200", 1.0 / 7},
		{"nvidia.com/mig-1c.3g.40gb", "NVIDIA-A100-SXM4-80GB", 1.0 / 7},
		// unknown product: 7 compute slices
		{"nvidia.com/mig-2g.20gb", "", 2.0 / 7},
		// GPUs with fewer compute slices
		{"nvidia.com/mig-1g.6gb", "NVIDIA-A30", 1.0 / 4},
		{"nvidia.com/mig-2g.12gb", "NVIDIA-A30", 2.0 / 4},
		{"nvidia.com/mig-4g.24gb", "NVIDIA-A30", 1},
		{"nvidia.com/mig-1g.24gb", "NVIDIA-RTX-PRO-6000-Blackwell-Server-Edition", 1.0 / 4},
		{"nvidia.com/mig-1g.24gb", "NVIDIA RTX PRO 5000 Blackwell", 1.0 / 2},
	}
	for _, tt := range tests {
		got, ok := GPUFraction(tt.resource, tt.product)
		if !ok || math.Abs(got-tt.want) > 1e-12 {
			t.Errorf("GPUFraction(%q, %q) = %v, %v; want %v", tt.resource, tt.product, got, ok, tt.want)
		}
	}
	if _, ok := GPUFraction("nvidia.com/gpu", "NVIDIA-A100-SXM4-80GB"); ok {
		t.Errorf("GPUFraction(nvidia.com/gpu) should not be a MIG resource")
	}
}

func TestGPUShare(t *testing.T) {
	q := resource.MustParse
	tests := []struct {
		name     string
		requests v1.ResourceList
		limits   v1.ResourceList
		product  string
		want     float64
	}{
		{"one 3g on A100", v1.ResourceList{"nvidia.com/mig-3g.40gb": q("1")}, nil, "NVIDIA-A100-SXM4-80GB", 3.0 / 7},
		{"two 1g on H100", v1.ResourceList{"nvidia.com/mig-1g.10gb": q("2")}, nil, "NVIDIA-H100-80GB-HBM3", 2.0 / 7},
		{"two profiles", v1.ResourceList{"nvidia.com/mig-1g.10gb": q("1"), "nvidia.com/mig-2g.20gb": q("1")}, nil, "NVIDIA-A100-SXM4-80GB", 3.0 / 7},
		{"limits only", nil, v1.ResourceList{"nvidia.com/mig-7g.80gb": q("1")}, "NVIDIA-A100-SXM4-80GB", 1},
		{"requests win over limits", v1.ResourceList{"nvidia.com/mig-1g.10gb": q("1")}, v1.ResourceList{"nvidia.com/mig-1g.10gb": q("1")}, "NVIDIA-A100-SXM4-80GB", 1.0 / 7},
		{"A30", v1.ResourceList{"nvidia.com/mig-1g.6gb": q("1")}, nil, "NVIDIA-A30", 1.0 / 4},
		{"full GPU is not counted here", v1.ResourceList{"nvidia.com/gpu": q("1")}, nil, "NVIDIA-A100-SXM4-80GB", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := GPUShare(tt.requests, tt.limits, map[string]string{GPUProductLabel: tt.product})
			if math.Abs(got-tt.want) > 1e-12 {
				t.Errorf("GPUShare() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGPUShareTimeSlicedMIG(t *testing.T) {
	labels := map[string]string{
		GPUProductLabel:                   "NVIDIA-A100-SXM4-80GB",
		"nvidia.com/mig-1g.10gb.replicas": "4",
		"nvidia.com/mig-3g.40gb.replicas": "1",
		"nvidia.com/mig-2g.20gb.replicas": "not-a-number",
	}
	q := resource.MustParse
	tests := []struct {
		name     string
		requests v1.ResourceList
		want     float64
	}{
		{"replicated profile", v1.ResourceList{"nvidia.com/mig-1g.10gb": q("1")}, 1.0 / 7 / 4},
		{"renamed shared profile", v1.ResourceList{"nvidia.com/mig-1g.10gb.shared": q("1")}, 1.0 / 7 / 4},
		{"one replica", v1.ResourceList{"nvidia.com/mig-3g.40gb": q("1")}, 3.0 / 7},
		{"bad label", v1.ResourceList{"nvidia.com/mig-2g.20gb": q("1")}, 2.0 / 7},
		// all 28 replicas of the seven 1g instances add up to one GPU
		{"all replicas", v1.ResourceList{"nvidia.com/mig-1g.10gb": q("28")}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := GPUShare(tt.requests, nil, labels)
			if math.Abs(got-tt.want) > 1e-12 {
				t.Errorf("GPUShare() = %v, want %v", got, tt.want)
			}
		})
	}
}

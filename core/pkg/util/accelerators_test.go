package util

import (
	"regexp"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestIsAcceleratorResourceName(t *testing.T) {
	cases := map[string]bool{
		"amd.com/gpu":               true,
		"amd_com_gpu":               true,
		"gpu.intel.com/i915":        true,
		"gpu_intel_com_i915":        true,
		"gpu.intel.com/xe":          true,
		"gpu_intel_com_xe":          true,
		"google.com/tpu":            true,
		"google_com_tpu":            true,
		"aws.amazon.com/neuron":     true,
		"aws_amazon_com_neuron":     true,
		"aws.amazon.com/neuroncore": false,
		"aws_amazon_com_neuroncore": false,
		"nvidia.com/gpu":            false, // handled separately
		"cpu":                       false,
		"":                          false,
	}
	for name, want := range cases {
		if got := IsAcceleratorResourceName(name); got != want {
			t.Errorf("IsAcceleratorResourceName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestResourceNameRegex(t *testing.T) {
	if got, want := ResourceNameRegex("nvidia.com/gpu"), "nvidia_com_gpu|nvidia[.]com/gpu"; got != want {
		t.Errorf("ResourceNameRegex(nvidia.com/gpu) = %q, want %q", got, want)
	}

	for _, name := range AcceleratorResourceNames {
		re := regexp.MustCompile("^(?:" + ResourceNameRegex(name) + ")$")
		for _, form := range []string{name, SanitizeResourceName(name)} {
			if !re.MatchString(form) {
				t.Errorf("regex for %q does not match %q", name, form)
			}
		}
	}

	re := regexp.MustCompile("^(?:" + ResourceNameRegex("aws.amazon.com/neuron") + ")$")
	for _, name := range []string{"aws_amazon_com_neuroncore", "aws.amazon.com/neuroncore", "awsxamazonxcom/neuron", "amd.com/gpu"} {
		if re.MatchString(name) {
			t.Errorf("regex for aws.amazon.com/neuron matches %q", name)
		}
	}
}

func TestAcceleratorCapacity(t *testing.T) {
	tests := []struct {
		name      string
		capacity  v1.ResourceList
		wantCount float64
		wantFound bool
	}{
		{
			name:      "AMD GPU",
			capacity:  v1.ResourceList{"amd.com/gpu": resource.MustParse("8")},
			wantCount: 8,
			wantFound: true,
		},
		{
			name:      "Intel GPU, i915 driver",
			capacity:  v1.ResourceList{"gpu.intel.com/i915": resource.MustParse("1")},
			wantCount: 1,
			wantFound: true,
		},
		{
			name:      "Intel GPU, xe driver",
			capacity:  v1.ResourceList{"gpu.intel.com/xe": resource.MustParse("2")},
			wantCount: 2,
			wantFound: true,
		},
		{
			name:      "Google Cloud TPU",
			capacity:  v1.ResourceList{"google.com/tpu": resource.MustParse("4")},
			wantCount: 4,
			wantFound: true,
		},
		{
			name: "AWS Neuron devices are counted, cores are not",
			capacity: v1.ResourceList{
				"aws.amazon.com/neuron":     resource.MustParse("16"),
				"aws.amazon.com/neuroncore": resource.MustParse("32"),
			},
			wantCount: 16,
			wantFound: true,
		},
		{
			name:      "AWS Neuron cores only",
			capacity:  v1.ResourceList{"aws.amazon.com/neuroncore": resource.MustParse("32")},
			wantCount: 0,
			wantFound: false,
		},
		{
			name: "two Intel drivers on one node are summed",
			capacity: v1.ResourceList{
				"gpu.intel.com/i915": resource.MustParse("1"),
				"gpu.intel.com/xe":   resource.MustParse("2"),
			},
			wantCount: 3,
			wantFound: true,
		},
		{
			name: "zero quantities are ignored",
			capacity: v1.ResourceList{
				"amd.com/gpu":      resource.MustParse("0"),
				"gpu.intel.com/xe": resource.MustParse("2"),
			},
			wantCount: 2,
			wantFound: true,
		},
		{
			name:      "only zero quantities",
			capacity:  v1.ResourceList{"amd.com/gpu": resource.MustParse("0")},
			wantCount: 0,
			wantFound: false,
		},
		{
			name:      "NVIDIA GPU is not counted here",
			capacity:  v1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
			wantCount: 0,
			wantFound: false,
		},
		{
			name:      "nil list",
			capacity:  nil,
			wantCount: 0,
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count, found := AcceleratorCapacity(tt.capacity)
			if count != tt.wantCount || found != tt.wantFound {
				t.Errorf("AcceleratorCapacity() = (%v, %v), want (%v, %v)", count, found, tt.wantCount, tt.wantFound)
			}
		})
	}
}

func TestAcceleratorRequest(t *testing.T) {
	tests := []struct {
		name      string
		requests  v1.ResourceList
		limits    v1.ResourceList
		wantCount float64
		wantFound bool
	}{
		{
			name:      "AMD GPU request",
			requests:  v1.ResourceList{"amd.com/gpu": resource.MustParse("2")},
			wantCount: 2,
			wantFound: true,
		},
		{
			name:      "Intel GPU, i915 driver",
			requests:  v1.ResourceList{"gpu.intel.com/i915": resource.MustParse("1")},
			wantCount: 1,
			wantFound: true,
		},
		{
			name:      "Intel GPU, xe driver",
			requests:  v1.ResourceList{"gpu.intel.com/xe": resource.MustParse("1")},
			wantCount: 1,
			wantFound: true,
		},
		{
			name:      "Google Cloud TPU, limit only",
			limits:    v1.ResourceList{"google.com/tpu": resource.MustParse("4")},
			wantCount: 4,
			wantFound: true,
		},
		{
			name:      "AWS Neuron device",
			requests:  v1.ResourceList{"aws.amazon.com/neuron": resource.MustParse("1")},
			wantCount: 1,
			wantFound: true,
		},
		{
			name:      "AWS Neuron cores only",
			requests:  v1.ResourceList{"aws.amazon.com/neuroncore": resource.MustParse("2")},
			wantCount: 0,
			wantFound: false,
		},
		{
			name: "request is preferred over limit",
			requests: v1.ResourceList{
				"amd.com/gpu": resource.MustParse("1"),
			},
			limits: v1.ResourceList{
				"amd.com/gpu": resource.MustParse("2"),
			},
			wantCount: 1,
			wantFound: true,
		},
		{
			name: "two Intel drivers are summed",
			requests: v1.ResourceList{
				"gpu.intel.com/i915": resource.MustParse("1"),
				"gpu.intel.com/xe":   resource.MustParse("2"),
			},
			wantCount: 3,
			wantFound: true,
		},
		{
			name: "sum uses each resource's limit only when its request is absent",
			requests: v1.ResourceList{
				"gpu.intel.com/i915": resource.MustParse("1"),
			},
			limits: v1.ResourceList{
				"gpu.intel.com/i915": resource.MustParse("5"),
				"gpu.intel.com/xe":   resource.MustParse("2"),
			},
			wantCount: 3,
			wantFound: true,
		},
		{
			name:      "NVIDIA GPU is not counted here",
			requests:  v1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			wantCount: 0,
			wantFound: false,
		},
		{
			name:      "no accelerator",
			requests:  v1.ResourceList{"cpu": resource.MustParse("1")},
			wantCount: 0,
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count, found := AcceleratorRequest(tt.requests, tt.limits)
			if count != tt.wantCount || found != tt.wantFound {
				t.Errorf("AcceleratorRequest() = (%v, %v), want (%v, %v)", count, found, tt.wantCount, tt.wantFound)
			}
		})
	}
}

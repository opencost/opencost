package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
)

// TestNewGPUsRequestedMetricCollectorAcceptsBothResourceLabelForms guards
// against a regression where the GPUs-requested collector only recognized
// the sanitized resource label ("nvidia_com_gpu") and silently dropped
// samples reporting the raw Kubernetes resource name ("nvidia.com/gpu").
func TestNewGPUsRequestedMetricCollectorAcceptsBothResourceLabelForms(t *testing.T) {
	now := time.Now()

	cases := []struct {
		name     string
		labels   map[string]string
		expected bool
	}{
		{
			name: "sanitized resource label is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia_com_gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "raw resource label is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "AMD GPU, sanitized label, is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "amd_com_gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "Google Cloud TPU, raw label, is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "google.com/tpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "Intel GPU, i915 driver, raw label, is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "gpu.intel.com/i915",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "Intel GPU, xe driver, sanitized label, is accepted",
			labels: map[string]string{
				source.ResourceLabel:  "gpu_intel_com_xe",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "AWS Neuron devices, raw label, are accepted",
			labels: map[string]string{
				source.ResourceLabel:  "aws.amazon.com/neuron",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: true,
		},
		{
			name: "AWS Neuron cores are not counted as devices",
			labels: map[string]string{
				source.ResourceLabel:  "aws_amazon_com_neuroncore",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "unrelated resource is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "cpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "POD container is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "POD",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "empty container is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "",
				source.NodeLabel:      "node-1",
			},
			expected: false,
		},
		{
			name: "empty node is filtered out",
			labels: map[string]string{
				source.ResourceLabel:  "nvidia.com/gpu",
				source.ContainerLabel: "app",
				source.NodeLabel:      "",
			},
			expected: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mc := NewGPUsRequestedMetricCollector()
			mc.Update(c.labels, 1, now, nil)

			got := len(mc.Get()) > 0
			if got != c.expected {
				t.Errorf("labels %v: expected recorded=%v, got %v", c.labels, c.expected, got)
			}
		})
	}
}

// TestGPUsRequestedMetricCollectorSumsResources checks that a container
// requesting two accelerator resources at the same time is recorded as
// requesting their sum, not their average.
func TestGPUsRequestedMetricCollectorSumsResources(t *testing.T) {
	base := map[string]string{
		source.NamespaceLabel: "ns",
		source.PodLabel:       "pod",
		source.UIDLabel:       "uid",
		source.ContainerLabel: "app",
		source.NodeLabel:      "node-1",
	}
	withResource := func(resource string) map[string]string {
		labels := map[string]string{source.ResourceLabel: resource}
		for k, v := range base {
			labels[k] = v
		}
		return labels
	}

	mc := NewGPUsRequestedMetricCollector()
	t0 := time.Now()
	t1 := t0.Add(time.Minute)
	for _, ts := range []time.Time{t0, t1} {
		mc.Update(withResource("gpu.intel.com/i915"), 1, ts, nil)
		mc.Update(withResource("gpu.intel.com/xe"), 2, ts, nil)
	}

	results := mc.Get()
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if got := results[0].Values[0].Value; got != 3 {
		t.Errorf("expected 3 GPUs requested, got %v", got)
	}
}

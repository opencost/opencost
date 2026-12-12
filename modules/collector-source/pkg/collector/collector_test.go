package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric/aggregator"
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

// TestPVUsedMetricCollectorsKeepOneSeriesPerPVC guards against a PVC's usage being split by
// pod. The stat summary scraper reports each PVC once per scrape and labels it with the uid of
// the first pod it finds mounting it. The kubelet lists pods in map order, so when two pods
// share a PVC that uid changes from scrape to scrape. The average and max must still cover
// every sample of the PVC.
func TestPVUsedMetricCollectorsKeepOneSeriesPerPVC(t *testing.T) {
	start := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	// used bytes of one PVC over three scrapes, each labelled with a different first pod
	samples := []struct {
		podUID string
		used   float64
	}{
		{podUID: "pod-a", used: 10},
		{podUID: "pod-b", used: 30},
		{podUID: "pod-a", used: 20},
	}

	avg := NewPVUsedAverageMetricCollector()
	mx := NewPVUsedMaxMetricCollector()
	for i, s := range samples {
		labels := map[string]string{
			source.PVCLabel:       "shared",
			source.NamespaceLabel: "ns",
			source.UIDLabel:       s.podUID,
			source.NodeUIDLabel:   "node-uid",
			source.PVCUIDLabel:    "pvc-uid",
		}
		ts := start.Add(time.Duration(i) * 30 * time.Second)
		avg.Update(labels, s.used, ts, nil)
		mx.Update(labels, s.used, ts, nil)
	}

	for _, c := range []struct {
		name string
		mc   interface {
			Get() []*aggregator.MetricResult
		}
		want float64
	}{
		{name: "average", mc: avg, want: 20},
		{name: "max", mc: mx, want: 30},
	} {
		results := c.mc.Get()
		if len(results) != 1 {
			t.Fatalf("%s: expected 1 result for the PVC, got %d", c.name, len(results))
		}
		if got := results[0].Values[0].Value; got != c.want {
			t.Errorf("%s: expected %v, got %v", c.name, c.want, got)
		}
	}
}

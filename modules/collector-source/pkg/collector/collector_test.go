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
// every sample of the PVC, while different PVCs stay in separate series.
func TestPVUsedMetricCollectorsKeepOneSeriesPerPVC(t *testing.T) {
	start := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	// used bytes per scrape. ns/shared is labelled with a different first pod across scrapes;
	// other/shared has the same claim name in another namespace, and ns/solo is another claim
	// in the same namespace.
	samples := []struct {
		namespace, pvc, podUID string
		used                   float64
	}{
		{namespace: "ns", pvc: "shared", podUID: "pod-a", used: 10},
		{namespace: "ns", pvc: "shared", podUID: "pod-b", used: 30},
		{namespace: "ns", pvc: "shared", podUID: "pod-a", used: 20},
		{namespace: "other", pvc: "shared", podUID: "pod-c", used: 100},
		{namespace: "ns", pvc: "solo", podUID: "pod-d", used: 5},
		{namespace: "ns", pvc: "solo", podUID: "pod-d", used: 7},
	}

	avg := NewPVUsedAverageMetricCollector()
	mx := NewPVUsedMaxMetricCollector()
	for i, s := range samples {
		labels := map[string]string{
			source.PVCLabel:       s.pvc,
			source.NamespaceLabel: s.namespace,
			source.UIDLabel:       s.podUID,
			source.NodeUIDLabel:   "node-uid",
			source.PVCUIDLabel:    "pvc-uid-" + s.namespace + "-" + s.pvc,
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
		want map[string]float64 // by namespace/pvc
	}{
		{name: "average", mc: avg, want: map[string]float64{"ns/shared": 20, "other/shared": 100, "ns/solo": 6}},
		{name: "max", mc: mx, want: map[string]float64{"ns/shared": 30, "other/shared": 100, "ns/solo": 7}},
	} {
		got := map[string]float64{}
		for _, r := range c.mc.Get() {
			key := r.MetricLabels[source.NamespaceLabel] + "/" + r.MetricLabels[source.PVCLabel]
			if _, dup := got[key]; dup {
				t.Errorf("%s: more than one result for %s", c.name, key)
			}
			got[key] = r.Values[0].Value
		}
		if len(got) != len(c.want) {
			t.Errorf("%s: expected %d results, got %d: %v", c.name, len(c.want), len(got), got)
		}
		for key, want := range c.want {
			if v, ok := got[key]; !ok {
				t.Errorf("%s: no result for %s", c.name, key)
			} else if v != want {
				t.Errorf("%s: %s expected %v, got %v", c.name, key, want, v)
			}
		}
	}
}

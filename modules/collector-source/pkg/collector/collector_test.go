package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

// TestLocalStorageUsedMaxIsNodeSum guards against the Max collectors taking the
// largest single container instead of the largest per-timestamp sum over all
// containers on the node, which made Max smaller than Average.
func TestLocalStorageUsedMaxIsNodeSum(t *testing.T) {
	const gib = float64(1 << 30)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name    string
		scrapes [][]float64 // container usage in GiB, one slice per scrape
		wantAvg float64
		wantMax float64
	}{
		{"three equal containers", [][]float64{{10, 10, 10}, {10, 10, 10}}, 30, 30},
		{"peak in first scrape", [][]float64{{10, 10, 10}, {6, 6, 6}}, 24, 30},
	}

	for _, c := range cases {
		for _, km := range []bool{false, true} {
			avg, max := NewLocalStorageUsedAverageMetricCollector(), NewLocalStorageUsedMaxMetricCollector()
			if km {
				avg, max = NewKMLocalStorageUsedAverageMetricCollector(), NewKMLocalStorageUsedMaxMetricCollector()
			}
			for i, scrape := range c.scrapes {
				ts := t0.Add(time.Duration(i) * 30 * time.Second)
				for j, v := range scrape {
					labels := map[string]string{
						source.InstanceLabel:  "node-1",
						source.DeviceLabel:    "/dev/sda1",
						source.NodeUIDLabel:   "node-uid-1",
						source.ContainerLabel: string(rune('a' + j)),
					}
					avg.Update(labels, v*gib, ts, nil)
					max.Update(labels, v*gib, ts, nil)
				}
			}

			want := map[string]float64{"avg": c.wantAvg, "max": c.wantMax}
			for name, got := range map[string]*metric.MetricCollector{"avg": avg, "max": max} {
				res := got.Get()
				if len(res) != 1 || len(res[0].Values) != 1 {
					t.Fatalf("%s km=%v %s: expected one result, got %v", c.name, km, name, res)
				}
				if res[0].Values[0].Value != want[name]*gib {
					t.Errorf("%s km=%v %s: expected %v GiB, got %v GiB", c.name, km, name, want[name], res[0].Values[0].Value/gib)
				}
			}
		}
	}
}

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

// TestNewDCGMInfoMetricCollectorKeepsDeviceModelAndHostname guards against a
// regression where the DCGM info collector only kept the UUID label, so the
// decoded device, model name and hostname were empty.
func TestNewDCGMInfoMetricCollectorKeepsDeviceModelAndHostname(t *testing.T) {
	now := time.Now()

	store := NewOpenCostMetricStore()
	store.Update(metric.DCGMFIDEVDECUTIL, map[string]string{
		source.UUIDLabel:      "GPU-1",
		source.DeviceLabel:    "nvidia0",
		source.ModelNameLabel: "Tesla T4",
		source.HostNameLabel:  "node-1",
	}, 0, now, nil)
	store.Update(metric.DCGMFIDEVDECUTIL, map[string]string{
		source.UUIDLabel:      "GPU-2",
		source.DeviceLabel:    "nvidia1",
		source.ModelNameLabel: "Tesla V100",
		source.HostNameLabel:  "node-2",
	}, 0, now, nil)

	results, err := store.Query(metric.DCGMInfoID)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected one result per GPU, got %d", len(results))
	}

	expected := map[string]source.DCGMDeviceInfoResult{
		"GPU-1": {UUID: "GPU-1", Device: "nvidia0", ModelName: "Tesla T4", HostName: "node-1"},
		"GPU-2": {UUID: "GPU-2", Device: "nvidia1", ModelName: "Tesla V100", HostName: "node-2"},
	}
	for _, r := range results {
		got := source.DecodeDCGMDeviceInfoResult(r.ToQueryResult())
		want, ok := expected[got.UUID]
		if !ok {
			t.Fatalf("unexpected UUID %q", got.UUID)
		}
		if *got != want {
			t.Errorf("UUID %s: expected %+v, got %+v", got.UUID, want, *got)
		}
	}
}

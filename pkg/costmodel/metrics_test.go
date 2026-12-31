package costmodel

import (
	"slices"
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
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

func TestRecordNodeGPU(t *testing.T) {
	newGauge := func(name string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name}, []string{"node"})
	}
	values := func(vec *prometheus.GaugeVec) []float64 {
		t.Helper()
		ch := make(chan prometheus.Metric, 10)
		vec.Collect(ch)
		close(ch)
		var got []float64
		for m := range ch {
			var out dto.Metric
			if err := m.Write(&out); err != nil {
				t.Fatalf("writing metric: %v", err)
			}
			got = append(got, out.GetGauge().GetValue())
		}
		return got
	}

	cmme := &CostModelMetricsEmitter{
		GPUCountRecorder: newGauge("node_gpu_count"),
		GPUPriceRecorder: newGauge("node_gpu_hourly_cost"),
	}

	// The same node, in order: its device plugin has not started, then runs, then stops.
	steps := []struct {
		name      string
		count     float64
		cost      float64
		wantPrice []float64
	}{
		{"no GPU yet", 0, 0, nil},
		{"GPUs appear", 2, 0.95, []float64{0.95}},
		{"GPUs with a price of 0", 2, 0, []float64{0}},
		{"GPUs are gone", 0, 0, nil},
		{"no GPU, but the provider knows a price", 0, 0.95, nil},
	}
	for _, s := range steps {
		cmme.recordNodeGPU(s.count, s.cost, "node-1")

		if got := values(cmme.GPUCountRecorder); !slices.Equal(got, []float64{s.count}) {
			t.Errorf("%s: node_gpu_count = %v, want [%v]", s.name, got, s.count)
		}
		if got := values(cmme.GPUPriceRecorder); !slices.Equal(got, s.wantPrice) {
			t.Errorf("%s: node_gpu_hourly_cost = %v, want %v", s.name, got, s.wantPrice)
		}
	}
}

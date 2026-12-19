package costmodel

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
)

func TestGetNodeLabels(t *testing.T) {
	nodes := []*clustercache.Node{
		{Name: "gpu", Labels: map[string]string{"nvidia.com/gpu.product": "NVIDIA-A30"}},
		{Name: "cpu", Labels: map[string]string{}},
	}
	got := getNodeLabels(nodes)
	if got["gpu"]["nvidia.com/gpu.product"] != "NVIDIA-A30" || len(got["cpu"]) != 0 || len(got) != 2 {
		t.Errorf("getNodeLabels() = %v", got)
	}
}

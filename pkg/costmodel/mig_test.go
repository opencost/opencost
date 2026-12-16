package costmodel

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
)

func TestGetNodeGPUProducts(t *testing.T) {
	nodes := []*clustercache.Node{
		{Name: "gpu", Labels: map[string]string{"nvidia.com/gpu.product": "NVIDIA-A30"}},
		{Name: "cpu", Labels: map[string]string{}},
	}
	got := getNodeGPUProducts(nodes)
	if got["gpu"] != "NVIDIA-A30" || got["cpu"] != "" || len(got) != 2 {
		t.Errorf("getNodeGPUProducts() = %v", got)
	}
}

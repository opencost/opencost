package costmodel

import (
	"strconv"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Shared GPUs and MIG slices can be listed under names other than nvidia.com/gpu. The node must still get the prices per
// CPU, GiB and GPU from the custom price list, not one CPU's price spread over the whole node.
func TestCustomProviderNodeWithoutGPUCapacityUsesCustomPrices(t *testing.T) {
	for name, tc := range map[string]struct {
		labels   map[string]string
		capacity v1.ResourceList
		gpus     float64
		skipped  bool // the custom provider must give this node no GPU price
	}{
		"shared GPUs, renamed": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "10"},
			capacity: v1.ResourceList{"nvidia.com/gpu.shared": resource.MustParse("80")},
			gpus:     8,
		},
		"shared GPUs, renamed, nvidia.com/gpu listed as 0": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "10"},
			capacity: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("0"), "nvidia.com/gpu.shared": resource.MustParse("80")},
			gpus:     8,
		},
		"shared GPUs, not renamed": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "10"},
			capacity: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("80")},
			gpus:     8,
		},
		"MIG slices, mixed strategy": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "0"},
			capacity: v1.ResourceList{"nvidia.com/mig-1g.10gb": resource.MustParse("56")},
			gpus:     8,
		},
		"labels with no GPUs": {
			labels: map[string]string{"nvidia.com/gpu.count": "0", "nvidia.com/gpu.replicas": "0"},
		},
		"labels left on a node that lists no NVIDIA GPUs": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "10"},
			capacity: v1.ResourceList{"amd.com/gpu": resource.MustParse("4")},
			skipped:  true,
		},
		"spot node with shared GPUs, renamed": {
			labels:   map[string]string{"nvidia.com/gpu.count": "8", "nvidia.com/gpu.replicas": "10", "life": "spot"},
			capacity: v1.ResourceList{"nvidia.com/gpu.shared": resource.MustParse("80")},
			skipped:  true,
		},
		"count label without replicas label": {
			labels: map[string]string{"nvidia.com/gpu.count": "8"},
		},
		"no GPU": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())
			confMan := config.NewConfigFileManager(storage.NewFileStorage("/"))
			customProvider := &provider.CustomProvider{Config: provider.NewProviderConfig(confMan, "default.json")}
			_, err := customProvider.Config.UpdateFromMap(map[string]string{"CPU": "2", "RAM": "0.5", "GPU": "3", "spotLabel": "life", "spotLabelValue": "spot"})
			require.NoError(t, err)
			require.NoError(t, customProvider.DownloadPricingData())

			capacity := v1.ResourceList{v1.ResourceCPU: resource.MustParse("64"), v1.ResourceMemory: resource.MustParse("512Gi")}
			for k, v := range tc.capacity {
				capacity[k] = v
			}
			clusterNode := &clustercache.Node{Name: "node", Labels: tc.labels, Status: v1.NodeStatus{Capacity: capacity}}
			if tc.skipped {
				key := customProvider.GetKey(tc.labels, clusterNode)
				assert.Empty(t, key.GPUType())
				priced, _, err := customProvider.NodePricing(key)
				require.NoError(t, err)
				assert.Empty(t, priced.GPUCost)
				assert.NotEqual(t, "0.0", priced.VCPUCost)
				return
			}
			costModel := &CostModel{
				Provider: customProvider,
				Cache:    &clustercache.MockClusterCache{Nodes: []*clustercache.Node{clusterNode}},
			}
			nodes, err := costModel.GetNodeCost()
			require.NoError(t, err)

			node := nodes["node"]
			require.NotNil(t, node)
			assert.Equal(t, "2", node.VCPUCost, "price per CPU")
			assert.Equal(t, "0.5", node.RAMCost, "price per GiB")
			if tc.gpus == 0 {
				assert.Empty(t, node.GPU)
				assert.Empty(t, node.GPUCost)
				return
			}
			assert.Equal(t, "3", node.GPUCost, "price per GPU")
			gpus, err := strconv.ParseFloat(node.GPU, 64)
			require.NoError(t, err)
			assert.Equal(t, tc.gpus, gpus, "physical GPUs")
		})
	}
}

package costmodel

import (
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/util/migutil"
)

// getNodeGPUProducts maps node names to their nvidia.com/gpu.product label.
func getNodeGPUProducts(nodes []*clustercache.Node) map[string]string {
	products := make(map[string]string, len(nodes))
	for _, node := range nodes {
		products[node.Name] = node.Labels[migutil.GPUProductLabel]
	}
	return products
}

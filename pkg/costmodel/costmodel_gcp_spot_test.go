package costmodel

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/gcp"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type gcpSpotConfig struct{ pricing models.CustomPricing }

func (c *gcpSpotConfig) GetCustomPricingData() (*models.CustomPricing, error) { return &c.pricing, nil }
func (c *gcpSpotConfig) ConfigFileManager() *config.ConfigFileManager         { return nil }
func (c *gcpSpotConfig) Update(func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return &c.pricing, nil
}
func (c *gcpSpotConfig) UpdateFromMap(map[string]string) (*models.CustomPricing, error) {
	return &c.pricing, nil
}

// A spot GCP node that isn't in the price list gets the default spot rates. A node with a GPU doesn't, whether the
// GPU shows in GKE's label or only in the node's capacity: the cost model has to price its GPU too.
func TestGetNodeCost_GCPSpotDefaults(t *testing.T) {
	const gkeGPU = "cloud.google.com/gke-accelerator"
	price := func(gpus int64, labels map[string]string) *models.Node {
		all := map[string]string{
			"topology.kubernetes.io/region":    "us-central1",
			"node.kubernetes.io/instance-type": "n1-standard-8",
			"cloud.google.com/gke-spot":        "true",
		}
		for k, v := range labels {
			all[k] = v
		}
		capacity := v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("8"),
			v1.ResourceMemory: resource.MustParse("30Gi"),
		}
		if gpus > 0 {
			capacity["nvidia.com/gpu"] = *resource.NewQuantity(gpus, resource.DecimalSI)
		}
		cm := &CostModel{
			Provider: &gcp.GCP{Config: &gcpSpotConfig{models.CustomPricing{
				CPU: "0.031611", RAM: "0.004237", GPU: "0.95", SpotCPU: "0.01779", SpotRAM: "0.002382",
			}}},
			Cache: &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
				{Name: "node", Labels: all, Status: v1.NodeStatus{Capacity: capacity}},
			}},
		}
		nodes, err := cm.GetNodeCost()
		require.NoError(t, err)
		return nodes["node"]
	}

	noGPU := price(0, nil)
	assert.Equal(t, "0.01779", noGPU.VCPUCost)
	assert.Equal(t, "0.002382", noGPU.RAMCost)

	labeled := price(1, map[string]string{gkeGPU: "nvidia-tesla-t4"})
	t.Logf("labeled   cpu %s ram %s gpu %s", labeled.VCPUCost, labeled.RAMCost, labeled.GPUCost)
	for name, n := range map[string]*models.Node{
		"capacity":    price(1, nil),
		"time-sliced": price(4, map[string]string{"nvidia.com/gpu.replicas": "4", "nvidia.com/gpu.count": "1"}),
	} {
		t.Logf("%-11s cpu %s ram %s gpu %s", name, n.VCPUCost, n.RAMCost, n.GPUCost)
		assert.Equal(t, labeled.VCPUCost, n.VCPUCost, name)
		assert.Equal(t, labeled.RAMCost, n.RAMCost, name)
		assert.Equal(t, labeled.GPUCost, n.GPUCost, name)
	}
}

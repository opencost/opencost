package gcp

import (
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
)

type spotRatesConfig struct {
	mockConfig
	pricing models.CustomPricing
}

func (c *spotRatesConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return &c.pricing, nil
}

// A spot node whose vCPU and RAM are not in the price list gets the default spot rates, not the on-demand ones.
func TestGCP_NodePricing_SpotDefaults(t *testing.T) {
	rates := models.CustomPricing{CPU: "0.03", RAM: "0.004", SpotCPU: "0.01", SpotRAM: "0.002"}
	gpuOnly := &models.Node{GPUCost: "0.3352", GPU: "1", GPUName: "nvidia-l4"}
	inList := &models.Node{VCPUCost: "0.017", RAMCost: "0.0023", UsageType: "preemptible"}
	pricing := map[string]*GCPPricing{
		"us-central1,g2standard,preemptible,gpu": {Node: gpuOnly},
		"us-central1,g2standard,ondemand,gpu":    {Node: gpuOnly},
		"us-central1,n1standard,preemptible":     {Node: inList},
	}

	for name, tc := range map[string]struct {
		instanceType, gpu string
		spot              bool
		pricing           models.CustomPricing
		want              *models.Node // nil: no price, the cost model falls back to its defaults
	}{
		"spot, machine not in the list": {"c3-standard-8", "", true, rates,
			&models.Node{VCPUCost: "0.01", RAMCost: "0.002", UsageType: "preemptible", BaseCPUPrice: "0.03", UsesBaseCPUPrice: true}},
		"spot, only the GPU in the list": {"g2-standard-8", "nvidia-l4", true, rates,
			&models.Node{VCPUCost: "0.01", RAMCost: "0.002", UsageType: "preemptible", UsesBaseCPUPrice: true, GPUCost: "0.3352", GPU: "1", GPUName: "nvidia-l4"}},
		"spot, machine in the list":                {"n1-standard-8", "", true, rates, inList},
		"on demand, machine not in the list":       {"c3-standard-8", "", false, rates, nil},
		"on demand, only the GPU in the list":      {"g2-standard-8", "nvidia-l4", false, rates, gpuOnly},
		"spot GPU node with no price at all":       {"a3-highgpu-8g", "nvidia-h100-80gb", true, rates, nil},
		"spot, no spot rates in the configuration": {"c3-standard-8", "", true, models.CustomPricing{CPU: "0.03", RAM: "0.004"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			labels := map[string]string{
				"topology.kubernetes.io/region":    "us-central1",
				"node.kubernetes.io/instance-type": tc.instanceType,
			}
			if tc.gpu != "" {
				labels[GKE_GPU_TAG] = tc.gpu
			}
			if tc.spot {
				labels[GKESpotLabel] = "true"
			}
			g := &GCP{Config: &spotRatesConfig{pricing: tc.pricing}, Pricing: pricing}
			node, _, err := g.NodePricing(g.GetKey(labels, nil))
			assert.Equal(t, tc.want == nil, err != nil, "error: %v", err)
			assert.Equal(t, tc.want, node)
		})
	}
	assert.Empty(t, gpuOnly.VCPUCost, "the price list's own entry must not change")
}

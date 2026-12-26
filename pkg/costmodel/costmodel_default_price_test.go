package costmodel

import (
	"errors"
	"strconv"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// unpricedProvider answers NodePricing the way a cloud provider does: with a node, or with an error when its price
// list has nothing for it.
type unpricedProvider struct {
	*provider.CustomProvider
	node       *models.Node
	gpuPricing string
	defaultGPU string
}

func (p *unpricedProvider) NodePricing(models.Key) (*models.Node, models.PricingMetadata, error) {
	if p.node == nil {
		return nil, models.PricingMetadata{}, errors.New("no pricing data found")
	}
	return p.node, models.PricingMetadata{}, nil
}

func (p *unpricedProvider) GpuPricing(map[string]string) (string, error) { return p.gpuPricing, nil }

func (p *unpricedProvider) GetConfig() (*models.CustomPricing, error) {
	return &models.CustomPricing{CPU: "0.031611", RAM: "0.004237", GPU: p.defaultGPU}, nil
}

// A node without a price gets the default rates. They are rates per vCPU, per GiB and per GPU, so having a GPU must
// add the GPU's cost to the node, never make its vCPUs and memory cheaper.
func TestGetNodeCost_GPUNodeWithoutPrice(t *testing.T) {
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())
	confMan := config.NewConfigFileManager(storage.NewFileStorage("/"))
	custom := &provider.CustomProvider{Config: provider.NewProviderConfig(confMan, "default.json")}
	require.NoError(t, custom.DownloadPricingData())

	const vcpus, gib, gpus = 208, 1872, 8

	for name, tc := range map[string]struct {
		provider      unpricedProvider
		noGPU         bool
		annotations   map[string]string
		cpu, ram, gpu float64
	}{
		"no price, no GPU": {
			provider: unpricedProvider{defaultGPU: "0.95"}, noGPU: true,
			cpu: 0.031611, ram: 0.004237,
		},
		"no price, 8 GPUs": {
			provider: unpricedProvider{defaultGPU: "0.95"},
			cpu:      0.031611, ram: 0.004237, gpu: 0.95,
		},
		"no price, 8 GPUs, no default GPU price": {
			provider: unpricedProvider{},
			cpu:      0.031611, ram: 0.004237, gpu: 0,
		},
		"no price, 8 GPUs priced by label": {
			provider: unpricedProvider{defaultGPU: "0.95", gpuPricing: "3"},
			cpu:      0.031611, ram: 0.004237, gpu: 3,
		},
		"no price, 8 GPUs, vCPU price from annotation": {
			provider:    unpricedProvider{defaultGPU: "0.95"},
			annotations: map[string]string{annotationNodeCPUCost: "0.05"},
			cpu:         0.05, ram: 0.004237, gpu: 0.95,
		},
	} {
		t.Run(name, func(t *testing.T) {
			node := getGPUTestNode(t, custom, tc.provider, tc.annotations, vcpus, gib, gpus, tc.noGPU)
			assert.InDelta(t, tc.cpu, parsePrice(t, node.VCPUCost), 1e-6, "vCPU")
			assert.InDelta(t, tc.ram, parsePrice(t, node.RAMCost), 1e-6, "RAM")
			assert.InDelta(t, tc.gpu, parsePrice(t, node.GPUCost), 1e-6, "GPU")
		})
	}

	// A node with a price for the whole machine still has that price split over its vCPUs, memory and GPUs.
	for name, priced := range map[string]*models.Node{
		"price in Cost":     {Cost: "40"},
		"price in VCPUCost": {VCPUCost: "40"},
	} {
		t.Run(name, func(t *testing.T) {
			node := getGPUTestNode(t, custom, unpricedProvider{defaultGPU: "0.95", node: priced}, nil, vcpus, gib, gpus, false)
			total := vcpus*parsePrice(t, node.VCPUCost) + gib*parsePrice(t, node.RAMCost) + gpus*parsePrice(t, node.GPUCost)
			assert.InDelta(t, 40, total, 0.01)
		})
	}
}

func getGPUTestNode(t *testing.T, custom *provider.CustomProvider, p unpricedProvider, annotations map[string]string, vcpus, gib, gpus int64, noGPU bool) *models.Node {
	t.Helper()
	p.CustomProvider = custom
	capacity := v1.ResourceList{
		v1.ResourceCPU:    *resource.NewQuantity(vcpus, resource.DecimalSI),
		v1.ResourceMemory: *resource.NewQuantity(gib*1024*1024*1024, resource.BinarySI),
	}
	if !noGPU {
		capacity["nvidia.com/gpu"] = *resource.NewQuantity(gpus, resource.DecimalSI)
	}
	cm := &CostModel{
		Provider: &p,
		Cache: &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
			{Name: "node", Annotations: annotations, Status: v1.NodeStatus{Capacity: capacity}},
		}},
	}
	nodes, err := cm.GetNodeCost()
	require.NoError(t, err)
	require.Contains(t, nodes, "node")
	return nodes["node"]
}

// parsePrice reads a price the way the metrics exporter does: an empty price is 0.
func parsePrice(t *testing.T, s string) float64 {
	t.Helper()
	if s == "" {
		return 0
	}
	f, err := strconv.ParseFloat(s, 64)
	require.NoError(t, err)
	return f
}

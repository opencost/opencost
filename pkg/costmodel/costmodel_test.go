package costmodel

import (
	"math"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/opencost/opencost/core/pkg/clustercache"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/azure"
	"github.com/opencost/opencost/pkg/cloud/gcp"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestIsValidNodeName(t *testing.T) {
	tests := []string{
		"ip-10-1-2-3.ec2.internal",
		"node-1",
		"another.test.node",
		"10-55.23-10",
		"s21",
		"s1",
		"s",
	}

	for _, test := range tests {
		if !isValidNodeName(test) {
			t.Errorf("Expected %s to be a valid node name", test)
		}
	}

	chars := "abcdefghijklmnopqrstuvwxyz"
	longName := ""
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := 0; i < 255; i++ {
		longName += string(chars[r.Intn(len(chars))])
	}

	fails := []string{
		longName,
		"192.168.1.1:80",
		"10.0.0.1:443",
		"127.0.0.1:8080",
		"172.16.254.1:22",
		"0.0.0.0:5000",
		"::1:80",
		"2001:db8::1:443",
		"2001:0db8:85a3:0000:0000:8a2e:0370:7334:8080",
		"fe80::1:22",
		"10.1.2.3:10240",
		":::80",
		"node$-15",
		"not:valid",
		".hello-world",
		"hello-world.",
		"i--",
	}

	for _, fail := range fails {
		if isValidNodeName(fail) {
			t.Errorf("Expected %s to be an invalid node name", fail)
		}
	}
}

func TestGetGPUCount(t *testing.T) {
	tests := []struct {
		name          string
		node          *clustercache.Node
		expectedGPU   float64
		expectedVGPU  float64
		expectedError bool
	}{
		{
			name: "Standard NVIDIA GPU",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("2"),
					},
				},
			},
			expectedGPU:  2.0,
			expectedVGPU: 2.0,
		},
		{
			name: "NVIDIA GPU with GFD - renameByDefault=true",
			node: &clustercache.Node{
				Labels: map[string]string{
					"nvidia.com/gpu.replicas": "4",
					"nvidia.com/gpu.count":    "1",
				},
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"nvidia.com/gpu.shared": resource.MustParse("4"),
					},
				},
			},
			expectedGPU:  1.0,
			expectedVGPU: 4.0,
		},
		{
			name: "NVIDIA GPU with GFD - renameByDefault=false",
			node: &clustercache.Node{
				Labels: map[string]string{
					"nvidia.com/gpu.replicas": "4",
					"nvidia.com/gpu.count":    "1",
				},
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("4"),
					},
				},
			},
			expectedGPU:  1.0,
			expectedVGPU: 4.0,
		},
		{
			name: "AMD GPU",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"amd.com/gpu": resource.MustParse("8"),
					},
				},
			},
			expectedGPU:  8.0,
			expectedVGPU: 8.0,
		},
		{
			name: "Intel GPU (xe driver)",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"gpu.intel.com/xe": resource.MustParse("2"),
					},
				},
			},
			expectedGPU:  2.0,
			expectedVGPU: 2.0,
		},
		{
			name: "Google Cloud TPU",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"google.com/tpu": resource.MustParse("4"),
					},
				},
			},
			expectedGPU:  4.0,
			expectedVGPU: 4.0,
		},
		{
			name: "AWS Neuron is not counted yet",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"aws.amazon.com/neuron":     resource.MustParse("1"),
						"aws.amazon.com/neuroncore": resource.MustParse("2"),
					},
				},
			},
			expectedGPU:  -1.0,
			expectedVGPU: -1.0,
		},
		{
			name: "Intel GPU (i915 driver)",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"gpu.intel.com/i915": resource.MustParse("1"),
					},
				},
			},
			expectedGPU:  1.0,
			expectedVGPU: 1.0,
		},
		{
			name: "Intel GPUs on both drivers are summed",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"gpu.intel.com/i915": resource.MustParse("1"),
						"gpu.intel.com/xe":   resource.MustParse("2"),
					},
				},
			},
			expectedGPU:  3.0,
			expectedVGPU: 3.0,
		},
		{
			name: "NVIDIA takes precedence over other vendors on one node",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("2"),
						"amd.com/gpu":    resource.MustParse("8"),
					},
				},
			},
			expectedGPU:  2.0,
			expectedVGPU: 2.0,
		},
		{
			name: "Accelerator resource advertised with zero devices",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{
						"amd.com/gpu": resource.MustParse("0"),
					},
				},
			},
			expectedGPU:  -1.0,
			expectedVGPU: -1.0,
		},
		{
			name: "No GPU",
			node: &clustercache.Node{
				Status: v1.NodeStatus{
					Capacity: v1.ResourceList{},
				},
			},
			expectedGPU:  -1.0,
			expectedVGPU: -1.0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gpu, vgpu, err := getGPUCount(nil, tt.node)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expectedGPU, gpu)
				assert.Equal(t, tt.expectedVGPU, vgpu)
			}
		})
	}
}

func Test_CostData_GetController_CronJob(t *testing.T) {
	cases := []struct {
		name string
		cd   CostData

		expectedName          string
		expectedKind          string
		expectedHasController bool
	}{
		{
			name: "batch/v1beta1 CronJob Job name",
			cd: CostData{
				// batch/v1beta1 CronJobs create Jobs with a 10 character
				// timestamp appended to the end of the name.
				//
				// It looks like this:
				// CronJob: cronjob-1
				// Job: cronjob-1-1651057200
				// Pod: cronjob-1-1651057200-mf5c9
				Jobs: []string{"cronjob-1-1651057200"},
			},

			expectedName:          "cronjob-1",
			expectedKind:          "job",
			expectedHasController: true,
		},
		{
			name: "batch/v1 CronJob Job name",
			cd: CostData{
				// batch/v1CronJobs create Jobs with an 8 character timestamp
				// appended to the end of the name.
				//
				// It looks like this:
				// CronJob: cj-v1
				// Job: cj-v1-27517770
				// Pod: cj-v1-27517770-xkrgn
				Jobs: []string{"cj-v1-27517770"},
			},

			expectedName:          "cj-v1",
			expectedKind:          "job",
			expectedHasController: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			name, kind, hasController := c.cd.GetController()

			if name != c.expectedName {
				t.Errorf("Name mismatch. Expected: %s. Got: %s", c.expectedName, name)
			}
			if kind != c.expectedKind {
				t.Errorf("Kind mismatch. Expected: %s. Got: %s", c.expectedKind, kind)
			}
			if hasController != c.expectedHasController {
				t.Errorf("HasController mismatch. Expected: %t. Got: %t", c.expectedHasController, hasController)
			}
		})
	}
}

func TestGetContainerAllocation(t *testing.T) {
	cases := []struct {
		name           string
		req            *util.Vector
		used           *util.Vector
		allocationType string
		expected       []*util.Vector
	}{
		{
			name: "request > usage",
			req: &util.Vector{
				Value:     100,
				Timestamp: 1672531200,
			},
			used: &util.Vector{
				Value:     50,
				Timestamp: 1672531200,
			},
			allocationType: "RAM",
			expected: []*util.Vector{
				{
					Value:     100,
					Timestamp: 1672531200,
				},
			},
		},
		{
			name: "usage > request",
			req: &util.Vector{
				Value:     50,
				Timestamp: 1672531200,
			},
			used: &util.Vector{
				Value:     100,
				Timestamp: 1672531200,
			},
			allocationType: "RAM",
			expected: []*util.Vector{
				{
					Value:     100,
					Timestamp: 1672531200,
				},
			},
		},
		{
			name: "only request is non-nil",
			req: &util.Vector{
				Value:     100,
				Timestamp: 1672531200,
			},
			used:           nil,
			allocationType: "CPU",
			expected: []*util.Vector{
				{
					Value:     100,
					Timestamp: 1672531200,
				},
			},
		},
		{
			name: "only used is non-nil",
			req:  nil,
			used: &util.Vector{
				Value:     100,
				Timestamp: 1672531200,
			},
			allocationType: "CPU",
			expected: []*util.Vector{
				{
					Value:     100,
					Timestamp: 1672531200,
				},
			},
		},
		{
			name:           "both req and used are nil",
			req:            nil,
			used:           nil,
			allocationType: "GPU",
			expected: []*util.Vector{
				{
					Value:     0,
					Timestamp: float64(time.Now().UTC().Unix()),
				},
			},
		},
		{
			name: "NaN in request value",
			req: &util.Vector{
				Value:     math.NaN(),
				Timestamp: 1672531200,
			},
			used: &util.Vector{
				Value:     50,
				Timestamp: 1672531200,
			},
			allocationType: "RAM",
			expected: []*util.Vector{
				{
					Value:     50,
					Timestamp: 1672531200,
				},
			},
		},
		{
			name: "NaN in used value",
			req: &util.Vector{
				Value:     100,
				Timestamp: 1672531200,
			},
			used: &util.Vector{
				Value:     math.NaN(),
				Timestamp: 1672531200,
			},
			allocationType: "CPU",
			expected: []*util.Vector{
				{
					Value:     100,
					Timestamp: 1672531200,
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// For the nil case, the timestamp is dynamic, so we need to handle it separately
			if tc.name == "both req and used are nil" {
				result := getContainerAllocation(tc.req, tc.used, tc.allocationType)
				if result[0].Value != 0 {
					t.Errorf("Expected value to be 0, but got %f", result[0].Value)
				}
				if time.Now().UTC().Unix()-int64(result[0].Timestamp) > 5 {
					t.Errorf("Expected timestamp to be recent, but it was not")
				}
				return
			}
			result := getContainerAllocation(tc.req, tc.used, tc.allocationType)
			if diff := cmp.Diff(tc.expected, result); diff != "" {
				t.Errorf("getContainerAllocation() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestStorageCostAnnotations(t *testing.T) {
	t.Parallel()

	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))

	customProvider := &provider.CSVProvider{
		CSVLocation: "../../configs/pricing_schema_pv.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../configs/default.json"),
		},
	}
	err := customProvider.DownloadPricingData()
	assert.NoError(t, err)

	costModel := &CostModel{
		Provider: customProvider,
	}

	providerConfig, err := customProvider.GetConfig()
	assert.NoError(t, err)
	assert.NotNil(t, providerConfig)

	type testCase struct {
		name         string
		pv           *models.PV
		pvc          *clustercache.PersistentVolume
		expectedCost string
	}

	testCases := []testCase{
		{
			name: "Cost from provider",
			pv:   &models.PV{},
			pvc: &clustercache.PersistentVolume{
				Name: "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d",
			},
			expectedCost: "0.1337",
		},
		{
			name: "Cost from custom provider config",
			pv:   &models.PV{},
			pvc: &clustercache.PersistentVolume{
				Name: "fake-name",
			},
			expectedCost: providerConfig.Storage,
		},
		{
			name: "Cost from annotations",
			pv:   &models.PV{},
			pvc: &clustercache.PersistentVolume{
				Name: "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d",
				Annotations: map[string]string{
					annotationStorageCost: "123.123",
				},
			},
			expectedCost: "123.123",
		},
		{
			name: "Cost from storage class and with no annotations",
			pv: &models.PV{
				Parameters: map[string]string{
					annotationStorageCost: "123.124",
				},
			},
			pvc: &clustercache.PersistentVolume{
				Name: "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d",
			},
			expectedCost: "123.124",
		},
		{
			name: "Cost from storage class and with annotations",
			pv: &models.PV{
				Parameters: map[string]string{
					annotationStorageCost: "123.124",
				},
			},
			pvc: &clustercache.PersistentVolume{
				Name: "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d",
				Annotations: map[string]string{
					annotationStorageCost: "123.125",
				},
			},
			expectedCost: "123.125",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			err := costModel.GetPVCost(testCase.pv, testCase.pvc, "default-region")
			assert.NoError(t, err)

			assert.Equal(t, testCase.expectedCost, testCase.pv.Cost)
		})
	}
}

func TestNodeCostAnnotations(t *testing.T) {
	t.Parallel()

	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))

	customProvider := &provider.CSVProvider{
		CSVLocation: "../../configs/pricing_schema_region.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../configs/default.json"),
		},
	}
	err := customProvider.DownloadPricingData()
	assert.NoError(t, err)

	costModel := &CostModel{
		Provider: customProvider,
		Cache: &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
			{
				Name: "test-node-001",
				Labels: map[string]string{
					"topology.kubernetes.io/region": "regionone",
				},
			},
			{
				Name: "test-node-002",
				Labels: map[string]string{
					"topology.kubernetes.io/region": "regionone",
				},
				Annotations: map[string]string{
					"opencost.io/node-cpu-hourly-cost": "111",
					"opencost.io/node-ram-hourly-cost": "222",
					"opencost.io/node-gpu-hourly-cost": "333",
				},
			},
		}},
	}
	assert.NotNil(t, costModel)

	providerConfig, err := customProvider.GetConfig()
	assert.NoError(t, err)
	assert.NotNil(t, providerConfig)

	nodeCost, err := costModel.GetNodeCost()
	assert.NoError(t, err)
	assert.NotNil(t, nodeCost)
	assert.NotEmpty(t, nodeCost)

	type testCase struct {
		node     string
		VCPUCost string
		RAMCost  string
		GPUCost  string
	}
	testCases := []testCase{
		{
			node:     "test-node-001",
			VCPUCost: "+Inf",
			RAMCost:  "+Inf",
			GPUCost:  "",
		},
		{
			node:     "test-node-002",
			VCPUCost: "111",
			RAMCost:  "222",
			GPUCost:  "333",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.node, func(t *testing.T) {
			t.Parallel()

			nodeCost, ok := nodeCost[tc.node]
			require.True(t, ok)

			assert.Equal(t, tc.VCPUCost, nodeCost.VCPUCost)
			assert.Equal(t, tc.RAMCost, nodeCost.RAMCost)
			assert.Equal(t, tc.GPUCost, nodeCost.GPUCost)
		})
	}
}

// Some providers (e.g. GCP, Azure, Alibaba) return the *models.Node held in their
// pricing cache, shared by every node with the same pricing key. A cost annotation
// on one node must not change the price of the others, and must stop applying
// once removed.
func TestNodeCostAnnotationsDoNotLeakThroughProviderCache(t *testing.T) {
	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))
	annotations := map[string]string{
		"opencost.io/node-cpu-hourly-cost": "111",
		"opencost.io/node-ram-hourly-cost": "222",
		"opencost.io/node-gpu-hourly-cost": "333",
	}
	nodeLabels := func(region, instanceType string) map[string]string {
		return map[string]string{
			"topology.kubernetes.io/region":    region,
			"node.kubernetes.io/instance-type": instanceType,
		}
	}

	testCases := []struct {
		name     string
		provider func(cached *models.Node) models.Provider
		labelsA  map[string]string
		labelsB  map[string]string
	}{
		{
			name: "gcp-shared-family",
			provider: func(cached *models.Node) models.Provider {
				// BaseCPUPrice is left empty on purpose: GCP NodePricing copies it
				// into the cached node itself, which the cache check below would
				// report for a reason unrelated to annotations.
				return &gcp.GCP{
					Config:           provider.NewProviderConfig(confMan, "../../configs/default.json"),
					Pricing:          map[string]*gcp.GCPPricing{"us-central1,n1standard,ondemand": {Node: cached}},
					ValidPricingKeys: map[string]bool{"us-central1,n1standard,ondemand": true},
				}
			},
			labelsA: nodeLabels("us-central1", "n1-standard-4"),
			labelsB: nodeLabels("us-central1", "n1-highmem-8"),
		},
		{
			name: "azure-same-size",
			provider: func(cached *models.Node) models.Provider {
				return &azure.Azure{
					Config:  provider.NewProviderConfig(confMan, "../../configs/default.json"),
					Pricing: map[string]*azure.AzurePricing{"eastus,Standard_D4s_v3,ondemand": {Node: cached}},
				}
			},
			labelsA: nodeLabels("eastus", "Standard_D4s_v3"),
			labelsB: nodeLabels("eastus", "Standard_D4s_v3"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cached := &models.Node{VCPUCost: "0.031611", RAMCost: "0.004237"}
			original := *cached
			cm := &CostModel{
				Provider: tc.provider(cached),
				Cache: &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
					{Name: "node-a", Labels: tc.labelsA, Annotations: annotations},
					{Name: "node-b", Labels: tc.labelsB},
				}},
			}

			nodes, err := cm.GetNodeCost()
			require.NoError(t, err)
			assert.Equal(t, "111", nodes["node-a"].VCPUCost)
			assert.Equal(t, "222", nodes["node-a"].RAMCost)
			assert.Equal(t, "333", nodes["node-a"].GPUCost)
			assert.Equal(t, "0.031611", nodes["node-b"].VCPUCost)
			assert.Equal(t, "0.004237", nodes["node-b"].RAMCost)
			assert.Equal(t, "", nodes["node-b"].GPUCost)
			assert.Equal(t, original, *cached, "provider pricing cache was modified")

			// Remove the annotations: node-a goes back to the provider price.
			cm.Cache = &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
				{Name: "node-a", Labels: tc.labelsA},
			}}
			nodes, err = cm.GetNodeCost()
			require.NoError(t, err)
			assert.Equal(t, "0.031611", nodes["node-a"].VCPUCost)
			assert.Equal(t, "0.004237", nodes["node-a"].RAMCost)
			assert.Equal(t, "", nodes["node-a"].GPUCost)
		})
	}
}

func TestCustomProviderGPUNodeUsesDefaultHourlyPricing(t *testing.T) {
	configPath := t.TempDir()
	t.Setenv(coreenv.ConfigPathEnvVar, configPath)

	confMan := config.NewConfigFileManager(storage.NewFileStorage("/"))
	customProvider := &provider.CustomProvider{
		Config: provider.NewProviderConfig(confMan, "default.json"),
	}
	err := customProvider.DownloadPricingData()
	require.NoError(t, err)

	cfg, err := customProvider.GetConfig()
	require.NoError(t, err)

	tests := []struct {
		name     string
		gpus     v1.ResourceList
		expected string
	}{
		{name: "NVIDIA", gpus: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}, expected: "2.000000"},
		{name: "AMD", gpus: v1.ResourceList{"amd.com/gpu": resource.MustParse("2")}, expected: "2.000000"},
		{name: "Intel, both drivers", gpus: v1.ResourceList{
			"gpu.intel.com/i915": resource.MustParse("1"),
			"gpu.intel.com/xe":   resource.MustParse("2"),
		}, expected: "3.000000"},
		{name: "Google Cloud TPU", gpus: v1.ResourceList{"google.com/tpu": resource.MustParse("4")}, expected: "4.000000"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			capacity := v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("16"),
				v1.ResourceMemory: resource.MustParse("128Gi"),
			}
			for name, q := range tt.gpus {
				capacity[name] = q
			}

			costModel := &CostModel{
				Provider: customProvider,
				Cache: &clustercache.MockClusterCache{
					Nodes: []*clustercache.Node{
						{
							Name: "on-prem-gpu-node",
							Labels: map[string]string{
								"kubernetes.io/arch": "amd64",
							},
							Status: v1.NodeStatus{Capacity: capacity},
						},
					},
				},
			}

			nodeCost, err := costModel.GetNodeCost()
			require.NoError(t, err)

			node, ok := nodeCost["on-prem-gpu-node"]
			require.True(t, ok)

			// The configured hourly prices are used as they are, not
			// redistributed by the "GPU without cost" path.
			assert.Equal(t, cfg.CPU, node.VCPUCost)
			assert.Equal(t, cfg.RAM, node.RAMCost)
			assert.Equal(t, cfg.GPU, node.GPUCost)
			assert.Equal(t, tt.expected, node.GPU)
			assert.Empty(t, node.ProviderID)
		})
	}
}

// TestAcceleratorNodeWithoutProviderGPUPriceSplitsNodeCost pins how the price of
// a node with non-NVIDIA accelerators is split when the provider publishes no
// GPU price. Once the accelerators are counted, the node takes the "GPU without
// cost" path in GetNodeCost: the node price is split across CPU, RAM and GPU by
// the default price ratios (configs/default.json: CPU 0.031611, RAM 0.004237,
// GPU 0.95). Before accelerators were counted, the same node was split across
// CPU and RAM only, so GPU requests were charged nothing.
func TestAcceleratorNodeWithoutProviderGPUPriceSplitsNodeCost(t *testing.T) {
	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))
	labels := map[string]string{
		"topology.kubernetes.io/region":    "eastus",
		"node.kubernetes.io/instance-type": "Standard_ND96isr_MI300X_v5",
	}
	newCostModel := func(capacity v1.ResourceList) *CostModel {
		return &CostModel{
			Provider: &azure.Azure{
				Config: provider.NewProviderConfig(confMan, "../../configs/default.json"),
				Pricing: map[string]*azure.AzurePricing{
					// Illustrative node price; no GPU price, as for a VM size
					// whose price includes its accelerators.
					"eastus,Standard_ND96isr_MI300X_v5,ondemand": {Node: &models.Node{Cost: "10"}},
				},
			},
			Cache: &clustercache.MockClusterCache{Nodes: []*clustercache.Node{
				{Name: "node", Labels: labels, Status: v1.NodeStatus{Capacity: capacity}},
			}},
		}
	}
	base := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("8"),
		v1.ResourceMemory: resource.MustParse("64Gi"),
	}

	t.Run("AMD GPUs counted: node price split across CPU, RAM and GPU", func(t *testing.T) {
		capacity := base.DeepCopy()
		capacity["amd.com/gpu"] = resource.MustParse("2")

		nodes, err := newCostModel(capacity).GetNodeCost()
		require.NoError(t, err)
		node := nodes["node"]
		require.NotNil(t, node)

		assert.Equal(t, "2.000000", node.GPU)
		assert.Equal(t, "0.130405", node.VCPUCost) // per core
		assert.Equal(t, "0.017479", node.RAMCost)  // per GiB
		assert.Equal(t, "3.919051", node.GPUCost)  // per GPU

		// 8 cores (1.04) + 64 GiB (1.12) + 2 GPUs (7.84) add back up to the node price.
		total := 8*parseFloat(t, node.VCPUCost) + 64*parseFloat(t, node.RAMCost) + 2*parseFloat(t, node.GPUCost)
		assert.InDelta(t, 10.0, total, 0.001)
	})

	t.Run("no accelerators: node price split across CPU and RAM", func(t *testing.T) {
		nodes, err := newCostModel(base.DeepCopy()).GetNodeCost()
		require.NoError(t, err)
		node := nodes["node"]
		require.NotNil(t, node)

		assert.Equal(t, "", node.GPUCost)
		assert.Equal(t, "0.603199", node.VCPUCost)
		assert.Equal(t, "0.080850", node.RAMCost)
	})
}

func parseFloat(t *testing.T, s string) float64 {
	t.Helper()
	f, err := strconv.ParseFloat(s, 64)
	require.NoError(t, err)
	return f
}

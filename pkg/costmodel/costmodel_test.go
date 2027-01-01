package costmodel

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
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

// A pv row that carries a Region is keyed by region and InstanceID, so pricing a
// volume in that region must find it. The region-qualified row wins over a
// region-less one, which is the precedence nodePricing already uses for nodes.
func TestPVCostFromCSVWithRegion(t *testing.T) {
	t.Parallel()

	const header = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version\n"
	csvData := header +
		"2019-04-17 23:34:22 UTC,pv-regional,regionone,pv,metadata.name,,0.50,\n" +
		"2019-04-17 23:34:22 UTC,pv-regional,regiontwo,pv,metadata.name,,0.75,\n" +
		"2019-04-17 23:34:22 UTC,pv-regional,,pv,metadata.name,,0.10,\n" +
		"2019-04-17 23:34:22 UTC,pv-global,,pv,metadata.name,,0.25,\n"

	csvPath := filepath.Join(t.TempDir(), "pricing.csv")
	if err := os.WriteFile(csvPath, []byte(csvData), 0o600); err != nil {
		t.Fatalf("failed to write CSV: %s", err)
	}

	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))
	csvProvider := &provider.CSVProvider{
		CSVLocation: csvPath,
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../configs/default.json"),
		},
	}
	if err := csvProvider.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}
	costModel := &CostModel{Provider: csvProvider}

	testCases := []struct {
		name          string
		pvName        string
		region        string
		defaultRegion string
		wantCost      string
	}{
		{name: "region from the volume label wins over the region-less row", pvName: "pv-regional", region: "regionone", defaultRegion: "regiontwo", wantCost: "0.50"},
		{name: "other region from the volume label", pvName: "pv-regional", region: "regiontwo", defaultRegion: "regionone", wantCost: "0.75"},
		{name: "default region when the volume has no label", pvName: "pv-regional", defaultRegion: "regiontwo", wantCost: "0.75"},
		{name: "region-less row when there is no region at all", pvName: "pv-regional", wantCost: "0.10"},
		{name: "region-less row is the fallback for an ID with no regional row", pvName: "pv-global", region: "regionone", defaultRegion: "regionone", wantCost: "0.25"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			kpv := &clustercache.PersistentVolume{}
			kpv.Name = testCase.pvName
			if testCase.region != "" {
				kpv.Labels = map[string]string{v1.LabelTopologyRegion: testCase.region}
			}

			pv := &models.PV{}
			err := costModel.GetPVCost(pv, kpv, testCase.defaultRegion)
			assert.NoError(t, err)
			assert.Equal(t, testCase.wantCost, pv.Cost)
		})
	}
}

// An InstanceID read from an annotation can contain a comma, so it must not be
// mistaken for a region prefix and matched against another row.
func TestPVCostFromCSVWithCommaInAnnotationID(t *testing.T) {
	t.Parallel()

	const header = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version\n"
	csvData := header +
		"2019-04-17 23:34:22 UTC,node-a,regionone,node,metadata.name,,0.10,\n" +
		"2019-04-17 23:34:22 UTC,fast,,pv,metadata.annotations.tier,,0.90,\n"

	csvPath := filepath.Join(t.TempDir(), "pricing.csv")
	if err := os.WriteFile(csvPath, []byte(csvData), 0o600); err != nil {
		t.Fatalf("failed to write CSV: %s", err)
	}

	confMan := config.NewConfigFileManager(storage.NewFileStorage("../../"))
	csvProvider := &provider.CSVProvider{
		CSVLocation: csvPath,
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../configs/default.json"),
		},
	}
	if err := csvProvider.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}
	costModel := &CostModel{Provider: csvProvider}

	providerConfig, err := csvProvider.GetConfig()
	assert.NoError(t, err)

	testCases := []struct {
		name     string
		region   string
		wantCost string
	}{
		{name: "no region on the volume", wantCost: providerConfig.Storage},
		{name: "region on the volume", region: "regionone", wantCost: providerConfig.Storage},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			kpv := &clustercache.PersistentVolume{}
			kpv.Name = "unlisted-pv"
			kpv.Annotations = map[string]string{"tier": "tier,fast"}
			if testCase.region != "" {
				kpv.Labels = map[string]string{v1.LabelTopologyRegion: testCase.region}
			}

			pv := &models.PV{}
			err := costModel.GetPVCost(pv, kpv, "")
			assert.NoError(t, err)
			assert.Equal(t, testCase.wantCost, pv.Cost)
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

	costModel := &CostModel{
		Provider: customProvider,
		Cache: &clustercache.MockClusterCache{
			Nodes: []*clustercache.Node{
				{
					Name: "on-prem-gpu-node",
					Labels: map[string]string{
						"kubernetes.io/arch": "amd64",
					},
					Status: v1.NodeStatus{
						Capacity: v1.ResourceList{
							v1.ResourceCPU:    resource.MustParse("16"),
							v1.ResourceMemory: resource.MustParse("128Gi"),
							"nvidia.com/gpu":  resource.MustParse("2"),
						},
					},
				},
			},
		},
	}

	nodeCost, err := costModel.GetNodeCost()
	require.NoError(t, err)

	node, ok := nodeCost["on-prem-gpu-node"]
	require.True(t, ok)

	assert.Equal(t, cfg.CPU, node.VCPUCost)
	assert.Equal(t, cfg.RAM, node.RAMCost)
	assert.Equal(t, cfg.GPU, node.GPUCost)
	assert.Equal(t, "2.000000", node.GPU)
	assert.Empty(t, node.ProviderID)
}

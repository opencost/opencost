package provider_test

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/storage"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/opencost/opencost/pkg/costmodel"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	providerIDMap = "spec.providerID"
	nameMap       = "metadata.name"
	labelMapFoo   = "metadata.labels.foo"
)

func TestRegionValueFromMapField(t *testing.T) {
	wantRegion := "useast"
	wantpid := strings.ToLower("/subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/MC_test_test_eastus/providers/Microsoft.Compute/virtualMachines/aks-agentpool-20139558-0")
	providerIDWant := wantRegion + "," + wantpid

	n := &clustercache.Node{}
	n.SpecProviderID = "azure:///subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/MC_test_test_eastus/providers/Microsoft.Compute/virtualMachines/aks-agentpool-20139558-0"
	n.Labels = make(map[string]string)
	n.Labels[v1.LabelTopologyRegion] = wantRegion
	got := provider.NodeValueFromMapField(providerIDMap, n, true)
	if got != providerIDWant {
		t.Errorf("Assert on '%s' want '%s' got '%s'", providerIDMap, providerIDWant, got)
	}

}
func TestTransformedValueFromMapField(t *testing.T) {
	providerIDWant := "i-05445591e0d182d42"
	n := &clustercache.Node{}
	n.SpecProviderID = "aws:///us-east-1a/i-05445591e0d182d42"
	got := provider.NodeValueFromMapField(providerIDMap, n, false)
	if got != providerIDWant {
		t.Errorf("Assert on '%s' want '%s' got '%s'", providerIDMap, providerIDWant, got)
	}

	providerIDWant2 := strings.ToLower("/subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/MC_test_test_eastus/providers/Microsoft.Compute/virtualMachines/aks-agentpool-20139558-0")
	n2 := &clustercache.Node{}
	n2.SpecProviderID = "azure:///subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/MC_test_test_eastus/providers/Microsoft.Compute/virtualMachines/aks-agentpool-20139558-0"
	got2 := provider.NodeValueFromMapField(providerIDMap, n2, false)
	if got2 != providerIDWant2 {
		t.Errorf("Assert on '%s' want '%s' got '%s'", providerIDMap, providerIDWant2, got2)
	}

	providerIDWant3 := strings.ToLower("/subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/mc_testspot_testspot_eastus/providers/Microsoft.Compute/virtualMachineScaleSets/aks-nodepool1-19213364-vmss/virtualMachines/0")
	n3 := &clustercache.Node{}
	n3.SpecProviderID = "azure:///subscriptions/0bd50fdf-c923-4e1e-850c-196dd3dcc5d3/resourceGroups/mc_testspot_testspot_eastus/providers/Microsoft.Compute/virtualMachineScaleSets/aks-nodepool1-19213364-vmss/virtualMachines/0"
	got3 := provider.NodeValueFromMapField(providerIDMap, n3, false)
	if got3 != providerIDWant3 {
		t.Errorf("Assert on '%s' want '%s' got '%s'", providerIDMap, providerIDWant3, got3)
	}
}

func TestNodeValueFromMapField(t *testing.T) {
	providerIDWant := "providerid"
	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	labelFooWant := "labelfoo"

	n := &clustercache.Node{}
	n.SpecProviderID = providerIDWant
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = labelFooWant

	got := provider.NodeValueFromMapField(providerIDMap, n, false)
	if got != providerIDWant {
		t.Errorf("Assert on '%s' want '%s' got '%s'", providerIDMap, providerIDWant, got)
	}

	got = provider.NodeValueFromMapField(nameMap, n, false)
	if got != nameWant {
		t.Errorf("Assert on '%s' want '%s' got '%s'", nameMap, nameWant, got)
	}

	got = provider.NodeValueFromMapField(labelMapFoo, n, false)
	if got != labelFooWant {
		t.Errorf("Assert on '%s' want '%s' got '%s'", labelMapFoo, labelFooWant, got)
	}

}

func TestPVPriceFromCSV(t *testing.T) {
	nameWant := "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d"
	pv := &clustercache.PersistentVolume{}
	pv.Name = nameWant

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	wantPrice := "0.1337"
	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_pv.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetPVKey(pv, make(map[string]string), "")
	resPV, err := c.PVPricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resPV.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

}

func TestPVPriceFromCSVStorageClass(t *testing.T) {
	nameWant := "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d"
	storageClassWant := "storageclass0"
	pv := &clustercache.PersistentVolume{}
	pv.Name = nameWant
	pv.Spec.StorageClassName = storageClassWant

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	wantPrice := "0.1338"
	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_pv_storageclass.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetPVKey(pv, make(map[string]string), "")
	resPV, err := c.PVPricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resPV.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

}

func TestNodePriceFromCSVWithGPU(t *testing.T) {
	providerIDWant := "providerid"
	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	labelFooWant := "labelfoo"
	wantGPU := "2"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.SpecProviderID = providerIDWant
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = labelFooWant
	n.Labels["nvidia.com/gpu_type"] = "Quadro_RTX_4000"
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}
	wantPrice := "1.633700"

	n2 := &clustercache.Node{}
	n2.SpecProviderID = providerIDWant
	n2.Name = nameWant
	n2.Labels = make(map[string]string)
	n2.Labels["foo"] = labelFooWant
	n2.Labels["gpu.nvidia.com/class"] = "Quadro_RTX_4001"
	n2.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}
	wantPrice2 := "1.733700"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}

	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotGPU := resN.GPU
		gotPrice := resN.Cost
		if gotGPU != wantGPU {
			t.Errorf("Wanted gpu count '%s' got gpu count '%s'", wantGPU, gotGPU)
		}
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}

	}

	k2 := c.GetKey(n2.Labels, n2)
	resN2, _, err := c.NodePricing(k2)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotGPU := resN2.GPU
		gotPrice := resN2.Cost
		if gotGPU != wantGPU {
			t.Errorf("Wanted gpu count '%s' got gpu count '%s'", wantGPU, gotGPU)
		}
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice2, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}

	}

}

func TestNodePriceFromCSVWithGPULabels(t *testing.T) {
	const defaultConfigJson = `{"provider":"base","description":"Default prices based on GCP us-central1","CPU":"0.021811","spotCPU":"0.006543","RAM":"0.002923","spotRAM":"0.000877","GPU":"0.95","spotGPU":"0.308","storage":"0.00005479452","zoneNetworkEgress":"0.01","regionNetworkEgress":"0.01","internetNetworkEgress":"0.12","firstFiveForwardingRulesCost":"","additionalForwardingRuleCost":"","LBIngressDataCost":"","athenaBucketName":"","athenaRegion":"","athenaDatabase":"","athenaCatalog":"","athenaTable":"","athenaWorkgroup":"","masterPayerARN":"","customPricesEnabled":"false","azureSubscriptionID":"","azureClientID":"","azureClientSecret":"","azureTenantID":"","azureBillingRegion":"","azureBillingAccount":"","azureOfferDurableID":"","azureStorageSubscriptionID":"","azureStorageAccount":"","azureStorageAccessKey":"","azureStorageContainer":"","azureContainerPath":"","azureCloud":"","currencyCode":"","discount":"","negotiatedDiscount":"","clusterName":"","defaultLBPrice":""}`

	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	wantGPUCost := "0.75"

	tempPath := t.TempDir()
	currentPath, err := filepath.Abs(".")
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get absolute path for current dir: '%s' - Error: %s - Skipping test.", currentPath, err))
		return
	}

	configPath, err := filepath.Rel(currentPath, tempPath)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get relative path for temp dir: '%s' - Error: %s - Skipping test.", tempPath, err))
		return
	}

	err = os.WriteFile(filepath.Join(configPath, "default.json"), []byte(defaultConfigJson), 0644)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to write temporary json config file: '%s' - Error: %s - Skipping test.", filepath.Join(configPath, "default.json"), err))
		return
	}

	t.Logf("Setting Config Path to: %s", configPath)
	t.Setenv(env.ConfigPathEnvVar, configPath)

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.SpecProviderID = "providerid"
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = "labelfoo"
	n.Labels["nvidia.com/gpu_type"] = "Quadro_RTX_4000"
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_gpu_labels.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "default.json"),
		},
	}

	c.DownloadPricingData()

	fc := &clustercache.MockClusterCache{Nodes: []*clustercache.Node{n}}
	fm := FakeClusterMap{}
	d, _ := time.ParseDuration("1m")

	model := costmodel.NewCostModel("cluster-uid", nil, c, fc, fm, d)

	nodeMap, err := model.GetNodeCost()
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		if node, ok := nodeMap[nameWant]; ok {
			if node.GPUCost != wantGPUCost {
				t.Errorf("Wanted gpu cost '%v' got gpu cost '%v'", wantGPUCost, node.GPUCost)
			}
		} else {
			t.Errorf("Node %s not found in node map", nameWant)
		}
	}
}

func TestRKE2NodePriceFromCSVWithGPULabels(t *testing.T) {
	const defaultConfigJson = `{"provider":"base","description":"Default prices based on GCP us-central1","CPU":"0.021811","spotCPU":"0.006543","RAM":"0.002923","spotRAM":"0.000877","GPU":"0.95","spotGPU":"0.308","storage":"0.00005479452","zoneNetworkEgress":"0.01","regionNetworkEgress":"0.01","internetNetworkEgress":"0.12","firstFiveForwardingRulesCost":"","additionalForwardingRuleCost":"","LBIngressDataCost":"","athenaBucketName":"","athenaRegion":"","athenaDatabase":"","athenaCatalog":"","athenaTable":"","athenaWorkgroup":"","masterPayerARN":"","customPricesEnabled":"false","azureSubscriptionID":"","azureClientID":"","azureClientSecret":"","azureTenantID":"","azureBillingRegion":"","azureBillingAccount":"","azureOfferDurableID":"","azureStorageSubscriptionID":"","azureStorageAccount":"","azureStorageAccessKey":"","azureStorageContainer":"","azureContainerPath":"","azureCloud":"","currencyCode":"","discount":"","negotiatedDiscount":"","clusterName":"","defaultLBPrice":""}`

	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	wantGPUCost := "0.750000"

	tempPath := t.TempDir()
	currentPath, err := filepath.Abs(".")
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get absolute path for current dir: '%s' - Error: %s - Skipping test.", currentPath, err))
		return
	}

	configPath, err := filepath.Rel(currentPath, tempPath)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get relative path for temp dir: '%s' - Error: %s - Skipping test.", tempPath, err))
		return
	}

	err = os.WriteFile(filepath.Join(configPath, "default.json"), []byte(defaultConfigJson), 0644)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to write temporary json config file: '%s' - Error: %s - Skipping test.", filepath.Join(configPath, "default.json"), err))
		return
	}

	t.Logf("Setting Config Path to: %s", configPath)
	t.Setenv(env.ConfigPathEnvVar, configPath)

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.SpecProviderID = "providerid"
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = "labelfoo"
	n.Labels["nvidia.com/gpu_type"] = "Quadro_RTX_4000"
	n.Labels[v1.LabelInstanceTypeStable] = "rke2"
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_gpu_labels.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "default.json"),
		},
	}

	c.DownloadPricingData()

	fc := &clustercache.MockClusterCache{Nodes: []*clustercache.Node{n}}
	fm := FakeClusterMap{}
	d, _ := time.ParseDuration("1m")

	model := costmodel.NewCostModel("cluster-uid", nil, c, fc, fm, d)

	nodeMap, err := model.GetNodeCost()
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		if node, ok := nodeMap[nameWant]; ok {
			if node.GPUCost != wantGPUCost {
				t.Errorf("Wanted gpu cost '%v' got gpu cost '%v'", wantGPUCost, node.GPUCost)
			}
		} else {
			t.Errorf("Node %s not found in node map", nameWant)
		}
	}
}

func TestNodePriceFromCSVSpecialChar(t *testing.T) {
	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["<http://metadata.label.servers.com/label|metadata.label.servers.com/label>"] = nameWant

	wantPrice := "0.133700"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_special_char.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}
}

func TestNodePriceFromCSV(t *testing.T) {
	providerIDWant := "providerid"
	nameWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	labelFooWant := "labelfoo"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.SpecProviderID = providerIDWant
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = labelFooWant

	wantPrice := "0.133700"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

	unknownN := &clustercache.Node{}
	unknownN.SpecProviderID = providerIDWant
	unknownN.Name = "unknownname"
	unknownN.Labels = make(map[string]string)
	unknownN.Labels["foo"] = labelFooWant
	unknownN.Labels[v1.LabelTopologyRegion] = "fakeregion"
	k2 := c.GetKey(unknownN.Labels, unknownN)
	resN2, _, _ := c.NodePricing(k2)
	if resN2 != nil {
		t.Errorf("CSV provider should return nil on missing node")
	}

	c2 := &provider.CSVProvider{
		CSVLocation: "../../../configs/fake.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	k3 := c.GetKey(n.Labels, n)
	resN3, _, _ := c2.NodePricing(k3)
	if resN3 != nil {
		t.Errorf("CSV provider should return nil on missing csv")
	}
}

func TestNodePriceFromCSVWithRegion(t *testing.T) {
	providerIDWant := "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	nameWant := "foo"
	labelFooWant := "labelfoo"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.SpecProviderID = providerIDWant
	n.Name = nameWant
	n.Labels = make(map[string]string)
	n.Labels["foo"] = labelFooWant
	n.Labels[v1.LabelTopologyRegion] = "regionone"
	wantPrice := "0.133700"

	n2 := &clustercache.Node{}
	n2.SpecProviderID = providerIDWant
	n2.Name = nameWant
	n2.Labels = make(map[string]string)
	n2.Labels["foo"] = labelFooWant
	n2.Labels[v1.LabelTopologyRegion] = "regiontwo"
	wantPrice2 := "0.133800"

	n3 := &clustercache.Node{}
	n3.SpecProviderID = providerIDWant
	n3.Name = nameWant
	n3.Labels = make(map[string]string)
	n3.Labels["foo"] = labelFooWant
	n3.Labels[v1.LabelTopologyRegion] = "fakeregion"
	wantPrice3 := "0.1339"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_region.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}
	k2 := c.GetKey(n2.Labels, n2)
	resN2, _, err := c.NodePricing(k2)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN2.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice2, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}
	k3 := c.GetKey(n3.Labels, n3)
	resN3, _, err := c.NodePricing(k3)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN3.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice3, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

	unknownN := &clustercache.Node{}
	unknownN.SpecProviderID = "fake providerID"
	unknownN.Name = "unknownname"
	unknownN.Labels = make(map[string]string)
	unknownN.Labels[v1.LabelTopologyRegion] = "fakeregion"
	unknownN.Labels["foo"] = labelFooWant
	k4 := c.GetKey(unknownN.Labels, unknownN)
	resN4, _, _ := c.NodePricing(k4)
	if resN4 != nil {
		t.Errorf("CSV provider should return nil on missing node, instead returned %+v", resN4)
	}

	c2 := &provider.CSVProvider{
		CSVLocation: "../../../configs/fake.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	k5 := c.GetKey(n.Labels, n)
	resN5, _, _ := c2.NodePricing(k5)
	if resN5 != nil {
		t.Errorf("CSV provider should return nil on missing csv")
	}
}

// A node that is not listed in the CSV is priced by its class (region and
// instance type). When several nodes of the same class are listed, the class
// price must be the average of their prices.
func TestNodeClassPriceFromCSVAveragesNodes(t *testing.T) {
	const header = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version\n"
	csvData := header +
		"2019-04-17 23:34:22 UTC,node-a,regionone,node,metadata.name,type-small,0.10,\n" +
		"2019-04-17 23:34:22 UTC,node-b,regionone,node,metadata.name,type-small,0.20,\n" +
		"2019-04-17 23:34:22 UTC,node-c,regionone,node,metadata.name,type-small,0.60,\n" +
		"2019-04-17 23:34:22 UTC,node-d,regionone,node,metadata.name,type-large,0.90,\n"

	csvPath := filepath.Join(t.TempDir(), "pricing.csv")
	if err := os.WriteFile(csvPath, []byte(csvData), 0o600); err != nil {
		t.Fatalf("failed to write CSV: %s", err)
	}

	c := &provider.CSVProvider{CSVLocation: csvPath}
	if err := c.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}

	testCases := []struct {
		instanceType string
		wantPrice    float64
		wantCount    float64
	}{
		{instanceType: "type-small", wantPrice: 0.30, wantCount: 3},
		{instanceType: "type-large", wantPrice: 0.90, wantCount: 1},
	}

	for _, tc := range testCases {
		t.Run(tc.instanceType, func(t *testing.T) {
			// This node is not in the CSV, so only its class can match.
			n := &clustercache.Node{}
			n.Name = "node-not-in-csv"
			n.Labels = map[string]string{
				v1.LabelTopologyRegion:     "regionone",
				v1.LabelInstanceTypeStable: tc.instanceType,
			}

			res, _, err := c.NodePricing(c.GetKey(n.Labels, n))
			if err != nil {
				t.Fatalf("NodePricing: %s", err)
			}
			gotPrice, err := strconv.ParseFloat(res.Cost, 64)
			if err != nil {
				t.Fatalf("failed to parse price '%s': %s", res.Cost, err)
			}
			if math.Abs(gotPrice-tc.wantPrice) > 1e-6 {
				t.Errorf("Wanted class price '%f' got price '%f'", tc.wantPrice, gotPrice)
			}

			classKey := "regionone," + tc.instanceType + ",node"
			if gotCount := c.NodeClassCount[classKey]; gotCount != tc.wantCount {
				t.Errorf("Wanted %f nodes in class '%s' got %f", tc.wantCount, classKey, gotCount)
			}
		})
	}
}

// A GPU row that carries a Region is keyed by region and GPU type, so pricing a
// node that has that GPU must find it. The region-qualified row wins over a
// region-less one, which is the precedence nodePricing already uses for nodes.
func TestNodePriceFromCSVWithRegionAndGPU(t *testing.T) {
	const header = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version\n"
	csvData := header +
		"2019-04-17 23:34:22 UTC,node-a,regionone,node,metadata.name,,0.10,\n" +
		"2019-04-17 23:34:22 UTC,node-a,regiontwo,node,metadata.name,,0.20,\n" +
		"2019-04-17 23:34:22 UTC,Quadro_RTX_4000,regionone,gpu,nvidia.com/gpu_type,,0.75,\n" +
		"2019-04-17 23:34:22 UTC,Quadro_RTX_4000,regiontwo,gpu,nvidia.com/gpu_type,,1.50,\n"

	csvPath := filepath.Join(t.TempDir(), "pricing.csv")
	if err := os.WriteFile(csvPath, []byte(csvData), 0o600); err != nil {
		t.Fatalf("failed to write CSV: %s", err)
	}

	c := &provider.CSVProvider{CSVLocation: csvPath}
	if err := c.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}

	testCases := []struct {
		region      string
		wantGPUCost float64
		wantCost    float64 // the node's price plus its two GPUs
	}{
		{region: "regionone", wantGPUCost: 0.75, wantCost: 0.10 + 2*0.75},
		{region: "regiontwo", wantGPUCost: 1.50, wantCost: 0.20 + 2*1.50},
	}

	for _, tc := range testCases {
		t.Run(tc.region, func(t *testing.T) {
			n := &clustercache.Node{}
			n.Name = "node-a"
			n.Labels = map[string]string{
				v1.LabelTopologyRegion: tc.region,
				"nvidia.com/gpu_type":  "Quadro_RTX_4000",
			}
			n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}

			node, _, err := c.NodePricing(c.GetKey(n.Labels, n))
			if err != nil {
				t.Fatalf("NodePricing: %s", err)
			}
			gotGPUCost, err := strconv.ParseFloat(node.GPUCost, 64)
			if err != nil {
				t.Fatalf("failed to parse gpu cost '%s': %s", node.GPUCost, err)
			}
			if math.Abs(gotGPUCost-tc.wantGPUCost) > 1e-6 {
				t.Errorf("Wanted gpu cost '%f' got gpu cost '%f'", tc.wantGPUCost, gotGPUCost)
			}
			gotCost, err := strconv.ParseFloat(node.Cost, 64)
			if err != nil {
				t.Fatalf("failed to parse price '%s': %s", node.Cost, err)
			}
			if math.Abs(gotCost-tc.wantCost) > 1e-6 {
				t.Errorf("Wanted price '%f' got price '%f'", tc.wantCost, gotCost)
			}
		})
	}
}

type FakeClusterMap struct {
	clusters.ClusterMap
}

func TestNodePriceFromCSVWithBadConfig(t *testing.T) {
	const invalidConfigJson = `{
		"provider":"base",
		"description":"Default prices based on GCP us-central1",
		"CPU":"0.031611",
		"spotCPU":"0.006655",
		"RAM":"0.004237",
		"spotRAM":"0.000892",
		"GPU":"0.95",
		"spotGPU":"0.308",
		"storage":"0.00005479452",
		"zoneNetworkEgress":"0.01",
		"regionNetworkEgress":"0.01",
		"internetNetworkEgress":"0.12",
		"firstFiveForwardingRulesCost":"",
		"additionalForwardingRuleCost":"",
		"LBIngressDataCost":"",
		"athenaBucketName":"",
		"athenaRegion":"",
		"athenaDatabase":"",
		"athenaTable":"",
		"athenaWorkgroup":"",
		"masterPayerARN":"",
		"customPricesEnabled":"false",
		"azureSubscriptionID":"",
		"azureClientID":"",
		"azureClientSecret":"",
		"azureTenantID":"",
		"azureBillingRegion":"",
		"azureOfferDurableID":"",
		"azureStorageSubscriptionID":"",
		"azureStorageAccount":"",
		"azureStorageAccessKey":"",
		"azureStorageContainer":"",
		"azureContainerPath":"",
		"azureCloud":"",
		"currencyCode":"",
		"discount":"",
		"negotiatedDiscount":"",
		"clusterName":""
	}`

	tempPath := t.TempDir()
	currentPath, err := filepath.Abs(".")
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get absolute path for current dir: '%s' - Error: %s - Skipping test.", currentPath, err))
		return
	}

	configPath, err := filepath.Rel(currentPath, tempPath)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to get relative path for temp dir: '%s' - Error: %s - Skipping test.", tempPath, err))
		return
	}

	err = os.WriteFile(filepath.Join(configPath, "invalid.json"), []byte(invalidConfigJson), 0644)
	if err != nil {
		t.Skip(fmt.Sprintf("Unable to write temporary json config file: '%s' - Error: %s - Skipping test.", filepath.Join(configPath, "invalid.json"), err))
		return
	}

	t.Logf("Setting Config Path to: %s", configPath)
	t.Setenv(env.ConfigPathEnvVar, configPath)

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_case.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "invalid.json"),
		},
	}
	c.DownloadPricingData()

	n := &clustercache.Node{}
	n.SpecProviderID = "fake"
	n.Name = "nameWant"
	n.Labels = make(map[string]string)
	n.Labels["foo"] = "labelFooWant"
	n.Labels[v1.LabelTopologyRegion] = "regionone"

	fc := &clustercache.MockClusterCache{Nodes: []*clustercache.Node{n}}
	fm := FakeClusterMap{}
	d, _ := time.ParseDuration("1m")

	model := costmodel.NewCostModel("cluster-uid", nil, c, fc, fm, d)

	_, err = model.GetNodeCost()
	if err != nil {
		t.Errorf("Error in node pricing: %s", err)
	}
}

func TestSourceMatchesFromCSV(t *testing.T) {
	os.Setenv(env.ConfigPathEnvVar, "../../../configs")

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_case.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "default.json"),
		},
	}
	c.DownloadPricingData()

	n := &clustercache.Node{}
	n.SpecProviderID = "fake"
	n.Name = "nameWant"
	n.Labels = make(map[string]string)
	n.Labels["foo"] = "labelFooWant"
	n.Labels[v1.LabelTopologyRegion] = "regionone"

	n2 := &clustercache.Node{}
	n2.SpecProviderID = "azure:///subscriptions/123a7sd-asd-1234-578a9-123abcdef/resourceGroups/case_12_STaGe_TeSt7/providers/Microsoft.Compute/virtualMachineScaleSets/vmss-agent-worker0-12stagetest7-ezggnore/virtualMachines/7"
	n2.Labels = make(map[string]string)
	n2.Labels[v1.LabelTopologyRegion] = "eastus2"
	n2.Labels["foo"] = "labelFooWant"

	k := c.GetKey(n2.Labels, n2)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		wantPrice := "0.13370357"
		gotPrice := resN.Cost
		if gotPrice != wantPrice {
			t.Errorf("Wanted price '%s' got price '%s'", wantPrice, gotPrice)
		}
	}

	n3 := &clustercache.Node{}
	n3.SpecProviderID = "fake"
	n3.Name = "nameWant"
	n3.Labels = make(map[string]string)
	n3.Labels[v1.LabelTopologyRegion] = "eastus2"
	n3.Labels[v1.LabelInstanceTypeStable] = "Standard_F32s_v2"

	fc := &clustercache.MockClusterCache{Nodes: []*clustercache.Node{n, n2, n3}}
	fm := FakeClusterMap{}
	d, _ := time.ParseDuration("1m")

	model := costmodel.NewCostModel("cluster-uid", nil, c, fc, fm, d)

	_, err = model.GetNodeCost()
	if err != nil {
		t.Errorf("Error in node pricing: %s", err)
	}
	p, err := model.GetPricingSourceCounts()
	if err != nil {
		t.Errorf("Error in pricing source counts: %s", err)
	} else if p.TotalNodes != 3 {
		t.Errorf("Wanted 3 nodes got %d", p.TotalNodes)
	}
	if p.PricingTypeCounts[""] != 1 {
		t.Errorf("Wanted 1 default match got %d: %+v", p.PricingTypeCounts[""], p.PricingTypeCounts)
	}
	if p.PricingTypeCounts["csvExact"] != 1 {
		t.Errorf("Wanted 1 exact match got %d: %+v", p.PricingTypeCounts["csvExact"], p.PricingTypeCounts)
	}
	if p.PricingTypeCounts["csvClass"] != 1 {
		t.Errorf("Wanted 1 class match got %d: %+v", p.PricingTypeCounts["csvClass"], p.PricingTypeCounts)
	}

}

func TestNodePriceFromCSVWithCase(t *testing.T) {
	n := &clustercache.Node{}
	n.SpecProviderID = "azure:///subscriptions/123a7sd-asd-1234-578a9-123abcdef/resourceGroups/case_12_STaGe_TeSt7/providers/Microsoft.Compute/virtualMachineScaleSets/vmss-agent-worker0-12stagetest7-ezggnore/virtualMachines/7"
	n.Labels = make(map[string]string)
	n.Labels[v1.LabelTopologyRegion] = "eastus2"
	wantPrice := "0.13370357"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_case.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}

	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

}

func TestNodePriceFromCSVMixed(t *testing.T) {
	labelFooWant := "OnDemand"

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	n := &clustercache.Node{}
	n.Labels = make(map[string]string)
	n.Labels["TestClusterUsage"] = labelFooWant
	n.Labels["nvidia.com/gpu_type"] = "a100-ondemand"
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}
	wantPrice := "1.904110"

	labelFooWant2 := "Reserved"
	n2 := &clustercache.Node{}
	n2.Labels = make(map[string]string)
	n2.Labels["TestClusterUsage"] = labelFooWant2
	n2.Labels["nvidia.com/gpu_type"] = "a100-reserved"
	n2.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(1, 0)}

	wantPrice2 := "1.654795"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_mixed_gpu_ondemand.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()
	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}
	k2 := c.GetKey(n2.Labels, n2)
	resN2, _, err2 := c.NodePricing(k2)
	if err2 != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN2.Cost
		wantPriceFloat, _ := strconv.ParseFloat(wantPrice2, 64)
		gotPriceFloat, _ := strconv.ParseFloat(gotPrice, 64)
		if gotPriceFloat != wantPriceFloat {
			t.Errorf("Wanted price '%f' got price '%f'", wantPriceFloat, gotPriceFloat)
		}
	}

}

func TestNodePriceFromCSVByClass(t *testing.T) {
	n := &clustercache.Node{}
	n.SpecProviderID = "fakeproviderid"
	n.Labels = make(map[string]string)
	n.Labels[v1.LabelTopologyRegion] = "eastus2"
	n.Labels[v1.LabelInstanceTypeStable] = "Standard_F32s_v2"
	wantpricefloat := 0.13370357
	wantPrice := fmt.Sprintf("%f", (math.Round(wantpricefloat*1000000) / 1000000))

	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_case.csv",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}

	c.DownloadPricingData()

	k := c.GetKey(n.Labels, n)
	resN, _, err := c.NodePricing(k)
	if err != nil {
		t.Errorf("Error in NodePricing: %s", err.Error())
	} else {
		gotPrice := resN.Cost
		if gotPrice != wantPrice {
			t.Errorf("Wanted price '%s' got price '%s'", wantPrice, gotPrice)
		}
	}

	n2 := &clustercache.Node{}
	n2.SpecProviderID = "fakeproviderid"
	n2.Labels = make(map[string]string)
	n2.Labels[v1.LabelTopologyRegion] = "fakeregion"
	n2.Labels[v1.LabelInstanceTypeStable] = "Standard_F32s_v2"
	k2 := c.GetKey(n2.Labels, n)

	c.DownloadPricingData()
	resN2, _, err := c.NodePricing(k2)

	if resN2 != nil {
		t.Errorf("CSV provider should return nil on missing node, instead returned %+v", resN2)
	}

}

func TestPVPricing_CaseInsensitive(t *testing.T) {
	confMan := config.NewConfigFileManager(storage.NewFileStorage("./"))
	wantPrice := "0.1337"

	c := &provider.CSVProvider{
		CSVLocation: "../../../configs/pricing_schema_pv.csv",
		PVMapField:  "metadata.name",
		CustomProvider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(confMan, "../../../configs/default.json"),
		},
	}
	c.DownloadPricingData()

	t.Run("UppercaseInput", func(t *testing.T) {
		pv := &clustercache.PersistentVolume{}
		pv.Name = "PVC-08e1f205-d7a9-4430-90fc-7b3965a18c4D"

		key := c.GetPVKey(pv, make(map[string]string), "")
		resPV, err := c.PVPricing(key)
		if err != nil {
			t.Errorf("Error in PVPricing: %s", err.Error())
		} else {
			gotPrice := resPV.Cost
			if gotPrice != wantPrice {
				t.Errorf("Wanted price '%s' got price '%s'", wantPrice, gotPrice)
			}
		}
	})

	t.Run("LowercaseInput", func(t *testing.T) {
		pv := &clustercache.PersistentVolume{}
		pv.Name = "pvc-08e1f205-d7a9-4430-90fc-7b3965a18c4d"

		key := c.GetPVKey(pv, make(map[string]string), "")
		resPV, err := c.PVPricing(key)
		if err != nil {
			t.Errorf("Error in PVPricing: %s", err.Error())
		} else {
			gotPrice := resPV.Cost
			if gotPrice != wantPrice {
				t.Errorf("Wanted price '%s' got price '%s'", wantPrice, gotPrice)
			}
		}
	})
}

const csvPricingHeader = "EndTimestamp,InstanceID,Region,AssetClass,InstanceIDField,InstanceType,MarketPriceHourly,Version"

func writePricingCSV(t *testing.T, csvData string) string {
	t.Helper()
	csvPath := filepath.Join(t.TempDir(), "pricing.csv")
	if err := os.WriteFile(csvPath, []byte(csvData), 0o600); err != nil {
		t.Fatalf("failed to write CSV: %s", err)
	}
	return csvPath
}

func nodePriceFromCSV(t *testing.T, c *provider.CSVProvider, n *clustercache.Node) (string, bool) {
	t.Helper()
	node, _, err := c.NodePricing(c.GetKey(n.Labels, n))
	if err != nil {
		return "", false
	}
	return node.Cost, true
}

// The first line of a pricing CSV holds the column titles. It must be skipped,
// not read as a price: otherwise its "Region" title makes the provider key nodes
// by region even when no row has a region, and a "region,instanceid" entry shows
// up in the node prices.
func TestCSVHeaderRowIsNotReadAsPrice(t *testing.T) {
	const row = "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n"

	testCases := []struct {
		name    string
		csvData string
	}{
		{name: "header", csvData: csvPricingHeader + "\n" + row},
		{name: "lower case header", csvData: strings.ToLower(csvPricingHeader) + "\n" + row},
		{name: "header with spaces", csvData: strings.ReplaceAll(csvPricingHeader, ",", ", ") + "\n" + row},
		{name: "header with byte order mark", csvData: "\ufeff" + csvPricingHeader + "\n" + row},
		{name: "header with CRLF", csvData: csvPricingHeader + "\r\n" + strings.TrimSuffix(row, "\n") + "\r\n"},
		{name: "comment before header", csvData: "# custom prices\n" + csvPricingHeader + "\n" + row},
		{name: "header repeated", csvData: csvPricingHeader + "\n" + row + csvPricingHeader + "\n"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := &provider.CSVProvider{CSVLocation: writePricingCSV(t, tc.csvData)}
			if err := c.DownloadPricingData(); err != nil {
				t.Fatalf("DownloadPricingData: %s", err)
			}

			if c.UsesRegion {
				t.Errorf("UsesRegion is true, but no row has a region")
			}
			if len(c.Pricing) != 1 {
				t.Errorf("Wanted 1 node price, got %d: %v", len(c.Pricing), c.Pricing)
			}

			n := &clustercache.Node{}
			n.Name = "node-a"
			n.Labels = map[string]string{v1.LabelTopologyRegion: "regionone"}
			if got := c.GetKey(n.Labels, n).ID(); got != "node-a" {
				t.Errorf("Wanted key 'node-a', got '%s'", got)
			}
			if got, ok := nodePriceFromCSV(t, c, n); !ok || got != "0.10" {
				t.Errorf("Wanted price '0.10', got '%s' (found: %t)", got, ok)
			}
		})
	}
}

// A CSV that has region rows still keys nodes by region.
func TestCSVWithRegionUsesRegion(t *testing.T) {
	c := &provider.CSVProvider{CSVLocation: "../../../configs/pricing_schema_region.csv"}
	if err := c.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}
	if !c.UsesRegion {
		t.Fatalf("UsesRegion is false, but the CSV has region rows")
	}

	n := &clustercache.Node{}
	n.SpecProviderID = "gke-standard-cluster-1-pool-1-91dc432d-cg69"
	n.Labels = map[string]string{v1.LabelTopologyRegion: "regiontwo"}
	if got, ok := nodePriceFromCSV(t, c, n); !ok || got != "0.1338" {
		t.Errorf("Wanted price '0.1338', got '%s' (found: %t)", got, ok)
	}
}

// A CSV without a header row is read as before: every line is a price.
func TestCSVWithoutHeaderRow(t *testing.T) {
	csvData := "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n" +
		"2019-04-17 23:34:22 UTC,node-b,regionone,node,metadata.name,,0.20,\n"

	c := &provider.CSVProvider{CSVLocation: writePricingCSV(t, csvData)}
	if err := c.DownloadPricingData(); err != nil {
		t.Fatalf("DownloadPricingData: %s", err)
	}
	if len(c.Pricing) != 2 {
		t.Errorf("Wanted 2 node prices, got %d: %v", len(c.Pricing), c.Pricing)
	}
	if !c.UsesRegion {
		t.Errorf("UsesRegion is false, but a row has a region")
	}

	n := &clustercache.Node{}
	n.Name = "node-b"
	n.Labels = map[string]string{v1.LabelTopologyRegion: "regionone"}
	if got, ok := nodePriceFromCSV(t, c, n); !ok || got != "0.20" {
		t.Errorf("Wanted price '0.20', got '%s' (found: %t)", got, ok)
	}
}

// A CSV that only prices persistent volumes is loaded, with or without a
// header row.
func TestCSVWithOnlyPVRows(t *testing.T) {
	const row = "2019-04-17 23:34:22 UTC,pv-a,,pv,metadata.name,,0.1337,\n"

	testCases := []struct {
		name    string
		csvData string
	}{
		{name: "with header", csvData: csvPricingHeader + "\n" + row},
		{name: "without header", csvData: row},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := &provider.CSVProvider{CSVLocation: writePricingCSV(t, tc.csvData)}
			if err := c.DownloadPricingData(); err != nil {
				t.Fatalf("DownloadPricingData: %s", err)
			}

			pv := &clustercache.PersistentVolume{}
			pv.Name = "pv-a"
			resPV, err := c.PVPricing(c.GetPVKey(pv, map[string]string{}, ""))
			if err != nil {
				t.Fatalf("PVPricing: %s", err)
			}
			if resPV.Cost != "0.1337" {
				t.Errorf("Wanted price '0.1337', got '%s'", resPV.Cost)
			}
		})
	}
}

// UsesRegion follows the prices that are left after a reload: a reload that
// replaces or clears them recomputes it, and a reload that keeps them keeps it.
func TestCSVReloadUpdatesUsesRegion(t *testing.T) {
	const regionCSV = csvPricingHeader + "\n" +
		"2019-04-17 23:34:22 UTC,node-a,regionone,node,metadata.name,,0.10,\n"

	n := &clustercache.Node{}
	n.Name = "node-a"
	n.Labels = map[string]string{v1.LabelTopologyRegion: "regionone"}

	testCases := []struct {
		name           string
		reloadFrom     func(t *testing.T) string
		wantUsesRegion bool
		wantKey        string
		wantPrice      string // empty when the reload leaves no price for the node
	}{
		{
			name: "CSV without regions",
			reloadFrom: func(t *testing.T) string {
				return writePricingCSV(t, csvPricingHeader+"\n"+"2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.30,\n")
			},
			wantUsesRegion: false,
			wantKey:        "node-a",
			wantPrice:      "0.30",
		},
		{
			name:           "missing file",
			reloadFrom:     func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing.csv") },
			wantUsesRegion: false,
			wantKey:        "node-a",
		},
		{
			name:           "invalid s3 URI",
			reloadFrom:     func(t *testing.T) string { return "s3://bucket-without-key" },
			wantUsesRegion: false,
			wantKey:        "node-a",
		},
		{
			name:           "empty file",
			reloadFrom:     func(t *testing.T) string { return writePricingCSV(t, "") },
			wantUsesRegion: true,
			wantKey:        "regionone,node-a",
			wantPrice:      "0.10",
		},
		{
			name:           "header only",
			reloadFrom:     func(t *testing.T) string { return writePricingCSV(t, csvPricingHeader+"\n") },
			wantUsesRegion: true,
			wantKey:        "regionone,node-a",
			wantPrice:      "0.10",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := &provider.CSVProvider{CSVLocation: writePricingCSV(t, regionCSV)}
			if err := c.DownloadPricingData(); err != nil {
				t.Fatalf("DownloadPricingData: %s", err)
			}
			if !c.UsesRegion {
				t.Fatalf("UsesRegion is false after loading a CSV with regions")
			}

			c.CSVLocation = tc.reloadFrom(t)
			_ = c.DownloadPricingData() // the invalid s3 URI returns an error

			if c.UsesRegion != tc.wantUsesRegion {
				t.Errorf("Wanted UsesRegion %t, got %t", tc.wantUsesRegion, c.UsesRegion)
			}
			if got := c.GetKey(n.Labels, n).ID(); got != tc.wantKey {
				t.Errorf("Wanted key '%s', got '%s'", tc.wantKey, got)
			}
			got, ok := nodePriceFromCSV(t, c, n)
			if tc.wantPrice == "" && ok {
				t.Errorf("Wanted no price, got '%s'", got)
			}
			if tc.wantPrice != "" && got != tc.wantPrice {
				t.Errorf("Wanted price '%s', got '%s' (found: %t)", tc.wantPrice, got, ok)
			}
		})
	}
}

// A reload that keeps the previous prices also keeps the labels used to find a
// node's GPU type, so the node is still charged for its GPUs.
func TestCSVReloadKeepsGPUPrice(t *testing.T) {
	const nodeRow = "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n"
	const gpuRow = "2019-04-17 23:34:22 UTC,gpu-a,,gpu,nvidia.com/gpu_type,,0.75,\n"

	n := &clustercache.Node{}
	n.Name = "node-a"
	n.Labels = map[string]string{"nvidia.com/gpu_type": "gpu-a"}
	n.Status.Capacity = v1.ResourceList{"nvidia.com/gpu": *resource.NewScaledQuantity(2, 0)}

	testCases := []struct {
		name        string
		reloadFrom  func(t *testing.T) string
		wantGPUType string
		wantPrice   string // empty when the reload leaves no price for the node
	}{
		{
			name:        "empty file",
			reloadFrom:  func(t *testing.T) string { return writePricingCSV(t, "") },
			wantGPUType: "gpu-a",
			wantPrice:   "1.600000",
		},
		{
			name:        "header only",
			reloadFrom:  func(t *testing.T) string { return writePricingCSV(t, csvPricingHeader+"\n") },
			wantGPUType: "gpu-a",
			wantPrice:   "1.600000",
		},
		{
			name:       "CSV without GPU rows",
			reloadFrom: func(t *testing.T) string { return writePricingCSV(t, csvPricingHeader+"\n"+nodeRow) },
			wantPrice:  "0.10",
		},
		{
			name:       "missing file",
			reloadFrom: func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing.csv") },
		},
		{
			name:       "invalid s3 URI",
			reloadFrom: func(t *testing.T) string { return "s3://bucket-without-key" },
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := &provider.CSVProvider{CSVLocation: writePricingCSV(t, csvPricingHeader+"\n"+nodeRow+gpuRow)}
			if err := c.DownloadPricingData(); err != nil {
				t.Fatalf("DownloadPricingData: %s", err)
			}
			if got, ok := nodePriceFromCSV(t, c, n); !ok || got != "1.600000" {
				t.Fatalf("Wanted price '1.600000' before the reload, got '%s' (found: %t)", got, ok)
			}

			c.CSVLocation = tc.reloadFrom(t)
			_ = c.DownloadPricingData() // the invalid s3 URI returns an error

			if got := c.GetKey(n.Labels, n).GPUType(); got != tc.wantGPUType {
				t.Errorf("Wanted GPU type '%s', got '%s'", tc.wantGPUType, got)
			}
			got, ok := nodePriceFromCSV(t, c, n)
			if ok != (tc.wantPrice != "") || got != tc.wantPrice {
				t.Errorf("Wanted price '%s', got '%s' (found: %t)", tc.wantPrice, got, ok)
			}
		})
	}
}

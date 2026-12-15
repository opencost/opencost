package magalu

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const testCatalog = `[
 {"product":"Virtual_Machines","skus":[{"sku_external_name":"VM-SE","flavor_name":"vm.small","region":"SE1","hourly_price":"1.25","price_unit":"instances*seconds","vcpu":2,"ram":{"value":4,"unit":"GB"},"disk":{"value":40,"unit":"GB"},"gpu":null}]},
 {"product":"Containers_Kubernetes","skus":[{"sku_external_name":"K8S-NE","flavor_name":"k8s.small","region":"NE1","hourly_price":"2.5","price_unit":"instances*seconds","vcpu":4,"ram":{"value":8,"unit":"GB"},"disk":{"value":80,"unit":"GB"},"gpu":null}]},
 {"product":"Block_Storage","skus":[{"sku_external_name":"VOL-SE","flavor_name":"cloud_nvme5k","region":"SE1","hourly_price":"0.002","price_unit":"gibibytes*seconds"}]}
]`

func TestParseCatalogAndPricing(t *testing.T) {
	c, err := parseCatalog([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	m := &Magalu{catalog: c}
	node, metadata, err := m.NodePricing(testNodeKey("br-se1", "vm.small", ""))
	if err != nil {
		t.Fatal(err)
	}
	if node.Cost != "1.25" || node.Region != "br-se1" || node.ProviderID != "VM-SE" || node.GPU != "" {
		t.Fatalf("unexpected node price: %+v", node)
	}
	c.nodes[0].GPU = 1
	node, _, err = m.NodePricing(testNodeKey("br-se1", "vm.small", ""))
	if err != nil || node.GPU != "1" {
		t.Fatalf("GPU node price: node=%+v err=%v", node, err)
	}
	if metadata.Currency != "BRL" {
		t.Fatalf("currency = %q, want BRL", metadata.Currency)
	}
	byProviderID := nodeKey{labels: map[string]string{"topology.kubernetes.io/region": "br-se1"}, node: &clustercache.Node{SpecProviderID: "VM-SE"}}
	node, _, err = m.NodePricing(byProviderID)
	if err != nil || node.ProviderID != "VM-SE" {
		t.Fatalf("exact provider ID match failed: node=%+v err=%v", node, err)
	}
	node, _, err = m.NodePricing(testNodeKey("br-ne1", "k8s.small", ""))
	if err != nil {
		t.Fatal(err)
	}
	if node.Cost != "2.5" || node.ProviderID != "K8S-NE" {
		t.Fatalf("unexpected managed node price: %+v", node)
	}
	pv, err := m.PVPricing(volumeKey{class: "fast", region: "br-se1", volumeType: "cloud_nvme5k"})
	if err != nil {
		t.Fatal(err)
	}
	if pv.Cost != "0.002" || pv.ProviderID != "VOL-SE" {
		t.Fatalf("unexpected volume price: %+v", pv)
	}
}

func TestNodePricingRejectsMissingOrAmbiguousMatches(t *testing.T) {
	c, err := parseCatalog([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	c.nodes = append(c.nodes, nodePrice{SKU: "VM-SE-2", Flavor: "vm.small", Region: "br-se1", Hourly: 2})
	m := &Magalu{catalog: c}
	if _, _, err := m.NodePricing(testNodeKey("br-se1", "vm.small", "")); err == nil || !strings.Contains(err.Error(), "found 2") {
		t.Fatalf("expected ambiguity error, got %v", err)
	}
	if _, _, err := m.NodePricing(testNodeKey("br-se1", "missing", "")); err == nil {
		t.Fatal("expected missing node SKU error")
	}
	if _, err := m.PVPricing(volumeKey{class: "fast", region: "br-ne1", volumeType: "missing"}); err == nil {
		t.Fatal("expected missing volume SKU error")
	}
}

func TestGetKeyUsesSKUAndNodeCapacity(t *testing.T) {
	c, err := parseCatalog([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	c.nodes = append(c.nodes, nodePrice{SKU: "VM-OTHER", Flavor: "vm.small", Region: "br-se1", Hourly: 2, VCPU: 2, RAM: 4})
	m := &Magalu{catalog: c}
	labels := map[string]string{
		"topology.kubernetes.io/region":    "SE1",
		"node.kubernetes.io/instance-type": "vm.small",
		"magalu.cloud/sku":                 "VM-SE",
	}
	key := m.GetKey(labels, &clustercache.Node{SpecProviderID: "VM-OTHER"})
	if key.ID() != "VM-SE" {
		t.Fatalf("key ID = %q, want label SKU", key.ID())
	}
	priced, _, err := m.NodePricing(key)
	if err != nil || priced.ProviderID != "VM-SE" {
		t.Fatalf("SKU should take precedence over ambiguous flavor: node=%+v err=%v", priced, err)
	}

	capacity := v1.ResourceList{"cpu": resource.MustParse("2"), "memory": resource.MustParse("4Gi")}
	key = m.GetKey(map[string]string{
		"topology.kubernetes.io/region":    "br-se1-a",
		"node.kubernetes.io/instance-type": "unknown",
	}, &clustercache.Node{Status: v1.NodeStatus{Capacity: capacity}})
	if key.Features() != "br-se1,unknown,,2,4.000" {
		t.Fatalf("capacity key features = %q", key.Features())
	}
	c.nodes = c.nodes[:len(c.nodes)-1]
	priced, _, err = m.NodePricing(key)
	if err != nil || priced.ProviderID != "VM-SE" {
		t.Fatalf("CPU/RAM fallback failed: node=%+v err=%v", priced, err)
	}
}

func TestPVPricingZoneAndDuplicateSKUs(t *testing.T) {
	c := &catalog{volumes: []volumePrice{
		{SKU: "BRSE102006001G", Type: "cloud_nvme20k", Region: "br-se1", Hourly: 0.00121917808219176},
		{SKU: "BR41000002000B020K1GB", Type: "cloud_nvme20k", Region: "br-se1", Hourly: 0.0012191796},
	}}
	m := &Magalu{catalog: c}
	for _, zone := range []string{"br-se1-a", "br-se1-b", "br-se1-c"} {
		pv, err := m.PVPricing(volumeKey{class: "mgc", region: zone, volumeType: "cloud_nvme20k"})
		if err != nil || pv.ProviderID != "BR41000002000B020K1GB" {
			t.Fatalf("zone %s: pv=%+v err=%v", zone, pv, err)
		}
	}
	if got := normalizeRegion("br-ne1-b"); got != "br-ne1" {
		t.Fatalf("normalizeRegion(br-ne1-b) = %q", got)
	}
	if _, err := m.PVPricing(volumeKey{region: "br-ne1-a", volumeType: "cloud_nvme20k"}); err == nil {
		t.Fatal("expected missing regional SKU error")
	}
	c.volumes = append(c.volumes, volumePrice{SKU: "OTHER1GB", Type: "cloud_nvme20k", Region: "br-se1", Hourly: 0.002})
	if _, err := m.PVPricing(volumeKey{region: "br-se1-a", volumeType: "cloud_nvme20k"}); err == nil || !strings.Contains(err.Error(), "found 2") {
		t.Fatalf("expected ambiguous current SKU error, got %v", err)
	}
}

func TestPricingSourceSummaryIsSerializable(t *testing.T) {
	m := &Magalu{}
	if summary := m.PricingSourceSummary(); summary != nil {
		t.Fatalf("summary before catalog load = %#v, want nil", summary)
	}
	c, err := parseCatalog([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	m.catalog = c
	data, err := json.Marshal(m.PricingSourceSummary())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"nodes"`) || !strings.Contains(string(data), `"volumes"`) || !strings.Contains(string(data), `"VM-SE"`) || !strings.Contains(string(data), `"VOL-SE"`) {
		t.Fatalf("pricing summary omitted catalog data: %s", data)
	}
}

func TestGetPVKeyPreservesCSIHandle(t *testing.T) {
	m := &Magalu{}
	pv := &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{
		StorageClassName:       "fast",
		PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: "br-se1/disk-123"}},
	}}
	key := m.GetPVKey(pv, nil, "br-ne1")
	if key.ID() != "br-se1/disk-123" {
		t.Fatalf("PV key ID = %q, want CSI volume handle", key.ID())
	}
}

func TestGetPVKeyRegionAndVolumeType(t *testing.T) {
	m := &Magalu{}
	for _, tc := range []struct {
		name, handle, volumeType, wantRegion, wantType string
	}{
		{"CSI region", "br-se1/disk-123", "cloud_nvme20k", "br-se1", "cloud_nvme20k"},
		{"short CSI region", "NE1/disk-456", "", "br-ne1", "cloud_nvme5k"},
		{"unknown CSI region", "disk-789", "", "br-ne1", "cloud_nvme5k"},
		{"no CSI handle", "", "", "br-ne1", "cloud_nvme5k"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv := &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{StorageClassName: "fast"}}
			if tc.handle != "" {
				pv.Spec.CSI = &v1.CSIPersistentVolumeSource{VolumeHandle: tc.handle}
			}
			key := m.GetPVKey(pv, map[string]string{"type": tc.volumeType}, "br-ne1")
			if key.ID() != tc.handle || key.GetStorageClass() != "fast" || key.Features() != tc.wantRegion+","+tc.wantType {
				t.Fatalf("PV key: ID=%q class=%q features=%q", key.ID(), key.GetStorageClass(), key.Features())
			}
		})
	}
}

func TestNetworkAndLoadBalancerPricing(t *testing.T) {
	pricing := &models.CustomPricing{
		ZoneNetworkEgress:     "0",
		RegionNetworkEgress:   "0.01",
		InternetNetworkEgress: "0.02",
		NatGatewayEgress:      "0.03",
		NatGatewayIngress:     "0.04",
		DefaultLBPrice:        "0.125",
	}
	m := &Magalu{Config: staticProviderConfig{pricing: pricing}}

	network, err := m.NetworkPricing()
	if err != nil {
		t.Fatal(err)
	}
	if network.ZoneNetworkEgressCost != 0 || network.RegionNetworkEgressCost != 0.01 || network.InternetNetworkEgressCost != 0.02 || network.NatGatewayEgressCost != 0.03 || network.NatGatewayIngressCost != 0.04 {
		t.Fatalf("unexpected network pricing: %+v", network)
	}
	lb, err := m.LoadBalancerPricing()
	if err != nil {
		t.Fatal(err)
	}
	if lb.Cost != 0.125 {
		t.Fatalf("load balancer cost = %v, want 0.125", lb.Cost)
	}

	pricing.DefaultLBPrice = "0"
	pricing.ZoneNetworkEgress = "0"
	network, err = m.NetworkPricing()
	if err != nil || network.ZoneNetworkEgressCost != 0 {
		t.Fatalf("zero network rate: network=%+v err=%v", network, err)
	}
	lb, err = m.LoadBalancerPricing()
	if err != nil || lb.Cost != 0 {
		t.Fatalf("zero load balancer rate: lb=%+v err=%v", lb, err)
	}

	m.Config = staticProviderConfig{pricing: &models.CustomPricing{}}
	network, err = m.NetworkPricing()
	if err != nil || network.ZoneNetworkEgressCost != 0 || network.RegionNetworkEgressCost != 0 || network.InternetNetworkEgressCost != 0 || network.NatGatewayEgressCost != 0 || network.NatGatewayIngressCost != 0 {
		t.Fatalf("omitted network rates should default to zero: network=%+v err=%v", network, err)
	}
	lb, err = m.LoadBalancerPricing()
	if err != nil || lb.Cost != 0 {
		t.Fatalf("omitted load balancer rate should default to zero: lb=%+v err=%v", lb, err)
	}
}

func TestNetworkAndLoadBalancerPricingRejectMalformedRates(t *testing.T) {
	pricing := &models.CustomPricing{
		ZoneNetworkEgress:     "invalid",
		RegionNetworkEgress:   "0",
		InternetNetworkEgress: "0",
		NatGatewayEgress:      "0",
		NatGatewayIngress:     "0",
		DefaultLBPrice:        "invalid",
	}
	m := &Magalu{Config: staticProviderConfig{pricing: pricing}}
	if _, err := m.NetworkPricing(); err == nil {
		t.Fatal("expected malformed network rate error")
	}
	if _, err := m.LoadBalancerPricing(); err == nil {
		t.Fatal("expected malformed load balancer rate error")
	}
}

type staticProviderConfig struct{ pricing *models.CustomPricing }

func TestGetConfigDoesNotMutateSharedPricing(t *testing.T) {
	shared := &models.CustomPricing{}
	m := &Magalu{Config: staticProviderConfig{pricing: shared}}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := m.GetConfig()
			if err != nil || c.CurrencyCode != "BRL" || c.Discount != "0%" || c.NatGatewayEgress != "0" {
				t.Errorf("Magalu getter defaults: config=%+v err=%v", c, err)
			}
		}()
	}
	wg.Wait()
	if shared.CurrencyCode != "" || shared.Discount != "" || shared.NatGatewayEgress != "" {
		t.Fatalf("GetConfig modified cached pricing: %+v", shared)
	}
}

func (c staticProviderConfig) ConfigFileManager() *config.ConfigFileManager { return nil }
func (c staticProviderConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return c.pricing, nil
}
func (c staticProviderConfig) Update(update func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return c.pricing, update(c.pricing)
}
func (c staticProviderConfig) UpdateFromMap(map[string]string) (*models.CustomPricing, error) {
	return c.pricing, nil
}

func TestDownloadPricingDataRetainsLastValidCatalog(t *testing.T) {
	status := http.StatusOK
	body := testCatalog
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header), Request: req}, nil
	})}
	m := &Magalu{client: client, catalogURL: "https://catalog.invalid/skus"}
	if err := m.DownloadPricingData(); err != nil {
		t.Fatal(err)
	}
	loaded := m.catalog
	status = http.StatusServiceUnavailable
	if err := m.DownloadPricingData(); err == nil {
		t.Fatal("expected refresh failure")
	}
	if m.catalog != loaded || !m.PricingSourceStatus()[MagaluCatalogPricing].Available {
		t.Fatal("last valid catalog was not retained")
	}
	status, body = http.StatusOK, "{"
	if err := m.DownloadPricingData(); err == nil {
		t.Fatal("expected malformed catalog error")
	}
	if m.catalog != loaded || !m.PricingSourceStatus()[MagaluCatalogPricing].Available {
		t.Fatal("malformed refresh replaced the last valid catalog")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestCatalogRejectsIncompleteData(t *testing.T) {
	if _, err := parseCatalog([]byte(`[]`)); err == nil {
		t.Fatal("expected empty catalog error")
	}
	if _, err := parseCatalog([]byte(`{`)); err == nil {
		t.Fatal("expected malformed catalog error")
	}
}

func TestCatalogSkipsInvalidSKUs(t *testing.T) {
	var groups []skuGroup
	if err := json.Unmarshal([]byte(testCatalog), &groups); err != nil {
		t.Fatal(err)
	}
	invalidPrice := groups[0].SKUs[0]
	invalidPrice.Hourly = "NaN"
	negativePrice := groups[0].SKUs[0]
	negativePrice.Hourly = "-1"
	missingFlavor := groups[0].SKUs[0]
	missingFlavor.Flavor = ""
	groups[0].SKUs = append(groups[0].SKUs, invalidPrice, negativePrice, missingFlavor)
	wrongUnit := groups[2].SKUs[0]
	wrongUnit.PriceUnit = "instances*seconds"
	missingSKU := groups[2].SKUs[0]
	missingSKU.SKU = ""
	groups[2].SKUs = append(groups[2].SKUs, wrongUnit, missingSKU)
	data, err := json.Marshal(groups)
	if err != nil {
		t.Fatal(err)
	}
	c, err := parseCatalog(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.nodes) != 2 || len(c.volumes) != 1 {
		t.Fatalf("invalid SKUs were included: %d nodes, %d volumes", len(c.nodes), len(c.volumes))
	}
}

func TestAllNodePricingRequiresCatalog(t *testing.T) {
	m := &Magalu{}
	if nodes, err := m.AllNodePricing(); err == nil || nodes != nil {
		t.Fatalf("unloaded catalog: nodes=%v err=%v", nodes, err)
	}
	c, err := parseCatalog([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	m.catalog = c
	nodes, err := m.AllNodePricing()
	if err != nil {
		t.Fatal(err)
	}
	prices, ok := nodes.([]nodePrice)
	if !ok || len(prices) != 2 || prices[0].SKU != "VM-SE" || prices[1].SKU != "K8S-NE" {
		t.Fatalf("unexpected node prices: %v", nodes)
	}
}

func testNodeKey(region, flavor, sku string) models.Key {
	return nodeKey{labels: map[string]string{"topology.kubernetes.io/region": region, "node.kubernetes.io/instance-type": flavor, "magalu.cloud/sku": sku}}
}

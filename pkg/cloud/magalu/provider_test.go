package magalu

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/models"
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
	if node.Cost != "1.25" || node.Region != "br-se1" || node.ProviderID != "VM-SE" {
		t.Fatalf("unexpected node price: %+v", node)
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

func TestDownloadPricingDataRetainsLastValidCatalog(t *testing.T) {
	status := http.StatusOK
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := testCatalog
		if status != http.StatusOK {
			body = "unavailable"
		}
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
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestCatalogRejectsIncompleteData(t *testing.T) {
	if _, err := parseCatalog([]byte(`[]`)); err == nil {
		t.Fatal("expected empty catalog error")
	}
}

func testNodeKey(region, flavor, sku string) models.Key {
	return nodeKey{labels: map[string]string{"topology.kubernetes.io/region": region, "node.kubernetes.io/instance-type": flavor, "magalu.cloud/sku": sku}}
}

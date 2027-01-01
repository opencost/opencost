package otc

import (
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
)

// otcMockConfig implements models.ProviderConfig for testing RefreshCustomPricing.
type otcMockConfig struct {
	customPricing *models.CustomPricing
}

func (m *otcMockConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return m.customPricing, nil
}

func (m *otcMockConfig) Update(_ func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *otcMockConfig) UpdateFromMap(_ map[string]string) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *otcMockConfig) ConfigFileManager() *config.ConfigFileManager {
	return nil
}

func TestOTCRefreshCustomPricing(t *testing.T) {
	cp := &models.CustomPricing{
		CPU:       "0.025",
		RAM:       "0.003",
		GPU:       "1.0",
		ProjectID: "my-project",
	}
	o := &OTC{Config: &otcMockConfig{customPricing: cp}}
	if err := o.RefreshCustomPricing(); err != nil {
		t.Fatalf("OTC.RefreshCustomPricing() unexpected error: %v", err)
	}
	if o.BaseCPUPrice != cp.CPU {
		t.Errorf("BaseCPUPrice = %q, want %q", o.BaseCPUPrice, cp.CPU)
	}
	if o.BaseRAMPrice != cp.RAM {
		t.Errorf("BaseRAMPrice = %q, want %q", o.BaseRAMPrice, cp.RAM)
	}
	if o.BaseGPUPrice != cp.GPU {
		t.Errorf("BaseGPUPrice = %q, want %q", o.BaseGPUPrice, cp.GPU)
	}
	if o.projectID != cp.ProjectID {
		t.Errorf("projectID = %q, want %q", o.projectID, cp.ProjectID)
	}
}

// otcPriceAPIPage is a page of the OTC price API
// (https://calculator.otc-service.com/de/open-telekom-price-api/) with the
// columns DownloadPricingData requests. The rows and prices are taken from the
// live price list and keep its order: each flavour is listed once per region
// and once per Linux distribution, with Open Linux first.
const otcPriceAPIPage = `{"response": {
  "stats": {"currentPage": 1, "maxPages": 1, "recordsPerPage": 500},
  "result": {
    "ecs": [
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Open Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,051175 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Open Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,039917 EUR", "region": "eu-nl"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Oracle Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,068514 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Oracle Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,053441 EUR", "region": "eu-nl"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "SUSE Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,100625 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "SUSE Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,078488 EUR", "region": "eu-nl"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "SUSE for SAP", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,177675 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "SUSE for SAP", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,138587 EUR", "region": "eu-nl"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "RedHat Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,081075 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "RedHat Linux", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,063239 EUR", "region": "eu-nl"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Windows", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,092981 EUR", "region": "eu-de"},
      {"productIdParameter": "ecs", "opiFlavour": "s3.medium.1", "osUnit": "Windows", "vCpu": "1", "ram": "1 GiB", "priceAmount": "0,072525 EUR", "region": "eu-nl"}
    ],
    "evs": [
      {"productIdParameter": "evs", "opiFlavour": "vss.ssd", "priceAmount": "0,110000 EUR", "region": "eu-de"},
      {"productIdParameter": "evs", "opiFlavour": "vss.ssd", "priceAmount": "0,099000 EUR", "region": "eu-nl"}
    ]
  }
}}`

func loadTestProducts(t *testing.T, o *OTC, page string) []Product {
	t.Helper()
	data, _, err := o.loadPaginatedResponse(&http.Response{Body: io.NopCloser(strings.NewReader(page))})
	if err != nil {
		t.Fatalf("loadPaginatedResponse() unexpected error: %v", err)
	}
	var products []Product
	for _, service := range []string{"ecs", "evs"} {
		products = append(products, data[service]...)
	}
	return products
}

func TestOTCPricingFromProducts(t *testing.T) {
	o := &OTC{}
	o.Pricing = pricingFromProducts(loadTestProducts(t, o, otcPriceAPIPage))

	nodeTests := []struct {
		region, os, want string
	}{
		// Linux nodes use the Open Linux price of their own region, not the
		// price of the last distribution or region listed.
		{region: "eu-de", os: "linux", want: "0.051175"},
		{region: "eu-nl", os: "linux", want: "0.039917"},
		{region: "eu-de", os: "windows", want: "0.092981"},
		{region: "eu-nl", os: "windows", want: "0.072525"},
	}
	for _, tc := range nodeTests {
		t.Run("node "+tc.region+" "+tc.os, func(t *testing.T) {
			key := &otcKey{Labels: map[string]string{
				"topology.kubernetes.io/region":    tc.region,
				"node.kubernetes.io/instance-type": "s3.medium.1",
				"kubernetes.io/os":                 tc.os,
			}}
			node, _, err := o.NodePricing(key)
			if err != nil {
				t.Fatalf("NodePricing(%q) unexpected error: %v", key.Features(), err)
			}
			if node.Cost != tc.want {
				t.Errorf("NodePricing(%q).Cost = %q, want %q", key.Features(), node.Cost, tc.want)
			}
		})
	}

	pvTests := []struct {
		region       string
		storageClass string
		want         float64 // EUR per GB per hour: the monthly price / 730
	}{
		{region: "eu-de", storageClass: "vss.ssd", want: 0.11 / 730},
		{region: "eu-nl", storageClass: "vss.ssd", want: 0.099 / 730},
		// A storage class that is not an OTC volume type gets the SSD price
		// of its own region, or of eu-de when its region has no price.
		{region: "eu-de", storageClass: "csi-disk", want: 0.11 / 730},
		{region: "eu-nl", storageClass: "csi-disk", want: 0.099 / 730},
		{region: "eu-ch2", storageClass: "csi-disk", want: 0.11 / 730},
	}
	for _, tc := range pvTests {
		t.Run("pv "+tc.region+" "+tc.storageClass, func(t *testing.T) {
			pv := &clustercache.PersistentVolume{}
			pv.Spec.StorageClassName = tc.storageClass
			pricing, err := o.PVPricing(o.GetPVKey(pv, nil, tc.region))
			if err != nil {
				t.Fatalf("PVPricing() unexpected error: %v", err)
			}
			got, err := strconv.ParseFloat(pricing.Cost, 64)
			if err != nil {
				t.Fatalf("PVPricing().Cost = %q is not a number: %v", pricing.Cost, err)
			}
			if math.Abs(got-tc.want) > 1e-6*tc.want {
				t.Errorf("PVPricing().Cost = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOTCPricingFromProductsWithoutOpenLinux(t *testing.T) {
	// A flavour that is only listed with licensed distributions still gets a
	// Linux price: the first one listed.
	products := []Product{
		{ProductIdParameter: "ecs", OpiFlavour: "e3.large.8", OsUnit: "SUSE for SAP", PriceAmount: "0,500000 EUR", Region: "eu-de"},
		{ProductIdParameter: "ecs", OpiFlavour: "e3.large.8", OsUnit: "RedHat Linux", PriceAmount: "0,400000 EUR", Region: "eu-de"},
	}
	pricing := pricingFromProducts(products)
	got, ok := pricing["eu-de,e3.large.8,linux"]
	if !ok {
		t.Fatalf("no pricing for eu-de,e3.large.8,linux; keys: %v", pricing)
	}
	if got.NodeAttributes.Price != "0.500000" {
		t.Errorf("price = %q, want %q", got.NodeAttributes.Price, "0.500000")
	}
}

func TestOTCPricingFromProductsWithoutRegion(t *testing.T) {
	products := []Product{
		{ProductIdParameter: "ecs", OpiFlavour: "s3.medium.1", OsUnit: "Open Linux", PriceAmount: "0,051175 EUR"},
		{ProductIdParameter: "evs", OpiFlavour: "vss.ssd", PriceAmount: "0,110000 EUR"},
	}
	pricing := pricingFromProducts(products)
	for _, key := range []string{"eu-de,s3.medium.1,linux", "eu-de,vss.ssd"} {
		if _, ok := pricing[key]; !ok {
			t.Errorf("no pricing for %q; keys: %v", key, pricing)
		}
	}
}

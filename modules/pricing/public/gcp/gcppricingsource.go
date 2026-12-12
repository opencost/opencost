package gcp

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/cloud"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/pricing"
	"github.com/opencost/opencost/core/pkg/unit"
	"github.com/opencost/opencost/modules/pricing/public/httpclient"
)

var BillingAPIBaseURL = "https://cloudbilling.googleapis.com/v1/services/6F81-5844-456A/skus"

var gcpHTTPClient = httpclient.NewClient(120 * time.Second)

type GCPPricingSourceConfig struct {
	APIKey       string
	CurrencyCode string
}

type GCPPricingSource struct {
	config GCPPricingSourceConfig
}

func NewGCPPricingSource(cfg GCPPricingSourceConfig) *GCPPricingSource {
	return &GCPPricingSource{
		config: cfg,
	}
}

func (g *GCPPricingSource) GetPricing() (*pricing.PricingSet, error) {
	log.Infof("PricingSource (GCP): starting pricing download")
	start := time.Now()

	ps := &pricing.PricingSet{
		NodePricing:             []*pricing.NodePricing{},
		PersistentVolumePricing: []*pricing.PersistentVolumePricing{},
		// GKE charges $0.10/hr USD per cluster for cluster management
		ClusterPricing: []*pricing.ClusterPricing{
			{
				Properties: pricing.ClusterPricingProperties{
					Provider: cloud.ProviderGCP,
				},
				Prices: pricing.Prices{
					pricing.ResourceCluster: {
						Unit:  unit.Hour,
						Price: 0.10,
					},
				},
			},
		},
	}

	// Maps to accumulate CPU, RAM, and per-GPU costs.
	nodeCPUCosts := make(map[nodeKey]float64)
	nodeRAMCosts := make(map[nodeKey]float64)
	nodeGPUCosts := make(map[gpuKey]float64)

	// Track volume pricing
	volumeCosts := make(map[volumeKey]float64)

	pageCount := 0
	nextPageToken := ""

	for {
		pageURL := g.buildURL(nextPageToken)

		resp, err := gcpHTTPClient.Get(pageURL)
		if err != nil {
			return nil, fmt.Errorf("PricingSource (GCP): GET %s: %w", pageURL, err)
		}

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if closeErr != nil {
				log.Warnf("failed to close response body: %v", closeErr)
			}
			return nil, fmt.Errorf("PricingSource (GCP): unexpected status %d on page %d: %s", resp.StatusCode, pageCount, string(body))
		}

		nextToken, err := g.parsePage(resp.Body, nodeCPUCosts, nodeRAMCosts, nodeGPUCosts, volumeCosts)
		closeErr := resp.Body.Close()
		if closeErr != nil {
			log.Warnf("failed to close response body: %v", closeErr)
		}
		if err != nil {
			return nil, fmt.Errorf("PricingSource (GCP): parsing page %d: %w", pageCount, err)
		}

		pageCount++
		log.Debugf("PricingSource (GCP): fetched page %d, next token: %s", pageCount, nextToken)

		if nextToken == "" {
			break
		}
		nextPageToken = nextToken
	}

	// Build node pricing from accumulated CPU and RAM costs and GPU-qualified copies
	g.buildNodePricing(ps, nodeCPUCosts, nodeRAMCosts, nodeGPUCosts)

	// Build volume pricing
	g.buildVolumePricing(ps, volumeCosts)

	log.Infof("PricingSource (GCP): completed in %s — %d pages, %d node pricing, %d volume pricing",
		time.Since(start).Round(time.Second), pageCount, len(ps.NodePricing), len(ps.PersistentVolumePricing))

	return ps, nil
}

func (g *GCPPricingSource) buildURL(pageToken string) string {
	q := url.Values{}
	q.Set("key", g.config.APIKey)
	q.Set("currencyCode", g.config.CurrencyCode)
	if pageToken != "" {
		q.Set("pageToken", pageToken)
	}
	return BillingAPIBaseURL + "?" + q.Encode()
}

func (g *GCPPricingSource) parsePage(body io.Reader, nodeCPUCosts map[nodeKey]float64, nodeRAMCosts map[nodeKey]float64,
	nodeGPUCosts map[gpuKey]float64, volumeCosts map[volumeKey]float64,
) (nextPageToken string, err error) {

	data, err := io.ReadAll(body)
	if err != nil {
		return "", fmt.Errorf("reading response body: %w", err)
	}

	var page GCPPricingResponse
	if err := json.Unmarshal(data, &page); err != nil {
		return "", fmt.Errorf("unmarshalling response: %w", err)
	}

	for _, sku := range page.Skus {
		if sku.Category == nil || len(sku.PricingInfo) == 0 {
			continue
		}

		if isCommitmentOrReservedSKU(sku.Description) {
			continue
		}

		category := sku.Category
		resourceGroup := category.ResourceGroup
		usageType := strings.ToLower(category.UsageType)

		if isStorageResource(resourceGroup) {
			g.parseVolumeSKU(sku, volumeCosts)
			continue
		}

		if isComputeResource(resourceGroup) {
			g.parseComputeSKU(sku, usageType, nodeCPUCosts, nodeRAMCosts)
			continue
		}

		if isGPUResource(resourceGroup) {
			g.parseGPUSKU(sku, usageType, nodeGPUCosts)
		}
	}

	return page.NextPageToken, nil
}

func (g *GCPPricingSource) parseVolumeSKU(sku *GCPPricing, volumeCosts map[volumeKey]float64) {
	volumeType, isRegional := mapGCPVolumeType(sku.Category.ResourceGroup, sku.Description)
	if volumeType == pricing.VolumeTypeNil {
		return
	}

	// The division by 730 below assumes a per-GiB-month price, so a capacity
	// SKU in any other unit is skipped rather than mispriced.
	if !isCapacitySKU(sku) {
		return
	}

	// Get the hourly price
	hourlyPrice, err := g.extractHourlyPrice(sku)
	if err != nil || hourlyPrice == 0 {
		return
	}

	// Convert from monthly to hourly (GCP storage is priced per GB-month)
	hourlyPrice = hourlyPrice / 730.0

	// Store pricing for each region
	for _, region := range sku.ServiceRegions {
		key := volumeKey{
			Region:     region,
			VolumeType: volumeType,
			Regional:   isRegional,
		}
		volumeCosts[key] = hourlyPrice
	}
}

func (g *GCPPricingSource) parseComputeSKU(sku *GCPPricing, usageType string, nodeCPUCosts map[nodeKey]float64,
	nodeRAMCosts map[nodeKey]float64,
) {
	resourceGroup := sku.Category.ResourceGroup

	// Normalize the instance type based on description
	instanceType := normalizeInstanceType(resourceGroup, sku.Description)

	// Get hourly price
	hourlyPrice, err := g.extractHourlyPrice(sku)
	if err != nil || hourlyPrice == 0 {
		return
	}

	// Determine if this is CPU or RAM pricing
	isRAM := strings.Contains(strings.ToUpper(sku.Description), "RAM")

	// Handle E2 instance family expansion
	instanceTypes := g.expandInstanceTypes(instanceType, sku.Category.ResourceGroup)

	// Store pricing for each region and instance type
	for _, region := range sku.ServiceRegions {
		for _, instType := range instanceTypes {
			key := nodeKey{
				Region:       region,
				InstanceType: instType,
				UsageType:    usageType,
			}

			if isRAM {
				nodeRAMCosts[key] = hourlyPrice
			} else {
				nodeCPUCosts[key] = hourlyPrice
			}
		}
	}
}

// parseGPUSKU accumulates an hourly price for one GPU. The product label is
// part of the key because GPU SKUs are not tied to a single machine type.
func (g *GCPPricingSource) parseGPUSKU(sku *GCPPricing, usageType string, nodeGPUCosts map[gpuKey]float64) {
	if nodeGPUCosts == nil {
		return
	}

	product := normalizeGPUProduct(sku.Description)
	if product == "" {
		log.Debugf("PricingSource (GCP): skipping GPU SKU with unrecognized product label: %q", sku.Description)
		return
	}

	hourlyPrice, err := g.extractHourlyPrice(sku)
	if err != nil || hourlyPrice == 0 {
		return
	}

	for _, region := range sku.ServiceRegions {
		key := gpuKey{
			Region:    region,
			Product:   product,
			UsageType: usageType,
		}
		nodeGPUCosts[key] = hourlyPrice
	}
}

// expandInstanceTypes fans a single billing SKU out to all the node_pricing
// InstanceType keys it should cover. GCP bills N-series sub-families
// (highmem, highcpu) at the same per-vCPU and per-GiB-RAM rate as the
// standard variant, so a single "N2 Instance" SKU must produce rows for
// n2-standard, n2-highmem, and n2-highcpu.
func (g *GCPPricingSource) expandInstanceTypes(instanceType, resourceGroup string) []string {
	resourceGroupLower := strings.ToLower(resourceGroup)
	if resourceGroupLower != "cpu" && resourceGroupLower != "ram" {
		return []string{instanceType}
	}

	switch instanceType {
	case "e2":
		return []string{"e2-micro", "e2-small", "e2-medium", "e2-standard", "e2-highcpu", "e2-highmem", "e2-custom"}
	case "a2":
		return []string{"a2-highgpu", "a2-megagpu", "a2-ultragpu"}
	case "n1-standard":
		return []string{"n1-standard", "n1-highmem", "n1-highcpu"}
	case "n2-standard":
		return []string{"n2-standard", "n2-highmem", "n2-highcpu"}
	case "n2d-standard":
		return []string{"n2d-standard", "n2d-highmem", "n2d-highcpu"}
	case "n4-standard":
		return []string{"n4-standard", "n4-highmem", "n4-highcpu"}
	}

	return []string{instanceType}
}

// extractHourlyPrice extracts the hourly price from a GCP SKU
func (g *GCPPricingSource) extractHourlyPrice(sku *GCPPricing) (float64, error) {
	if sku == nil || len(sku.PricingInfo) == 0 || sku.PricingInfo[0] == nil || sku.PricingInfo[0].PricingExpression == nil {
		return 0, fmt.Errorf("no pricing info")
	}

	pricingInfo := sku.PricingInfo[0]
	if pricingInfo.PricingExpression == nil || len(pricingInfo.PricingExpression.TieredRates) == 0 {
		return 0, fmt.Errorf("no tiered rates")
	}

	// Get the last tier (highest usage tier, which is the standard rate)
	lastRateIndex := len(pricingInfo.PricingExpression.TieredRates) - 1
	unitPrice := pricingInfo.PricingExpression.TieredRates[lastRateIndex].UnitPrice

	// Parse the base currency units
	unitsBaseCurrency, err := strconv.Atoi(unitPrice.Units)
	if err != nil {
		return 0, fmt.Errorf("parsing base unit price: %w", err)
	}

	// Calculate hourly price: whole currency units + fractional nanos
	// As per https://cloud.google.com/billing/v1/how-tos/catalog-api
	hourlyPrice := float64(unitsBaseCurrency) + (unitPrice.Nanos * math.Pow10(-9))

	return hourlyPrice, nil
}

func (g *GCPPricingSource) buildNodePricing(ps *pricing.PricingSet, nodeCPUCosts map[nodeKey]float64,
	nodeRAMCosts map[nodeKey]float64, nodeGPUCosts map[gpuKey]float64,
) {

	// Combine CPU and RAM costs into complete node pricing
	processedKeys := make(map[nodeKey]bool)

	// Process all keys that have either CPU or RAM pricing
	allKeys := make(map[nodeKey]bool)
	for k := range nodeCPUCosts {
		allKeys[k] = true
	}
	for k := range nodeRAMCosts {
		allKeys[k] = true
	}

	for key := range allKeys {
		if processedKeys[key] {
			continue
		}
		processedKeys[key] = true

		// GCP's Cloud Billing Catalog API bills both legacy Preemptible VMs
		// and modern Spot VMs under the "Preemptible" usageType, so we map
		// that usage type to our Spot provisioning type.
		provisioning := pricing.ProvisioningOnDemand
		if strings.EqualFold(key.UsageType, "preemptible") {
			provisioning = pricing.ProvisioningSpot
		}

		cpuCost := nodeCPUCosts[key]
		ramCost := nodeRAMCosts[key]

		// Skip if we don't have both CPU and RAM costs
		if cpuCost == 0 || ramCost == 0 {
			continue
		}

		nodePricing := &pricing.NodePricing{
			Properties: pricing.NodePricingProperties{
				Provider:     cloud.ProviderGCP,
				Region:       key.Region,
				InstanceType: key.InstanceType,
				Provisioning: provisioning,
			},
			Prices: pricing.Prices{
				pricing.ResourceCPU: pricing.Price{
					Unit:  unit.VCPUHour,
					Price: cpuCost,
				},
				pricing.ResourceRAM: pricing.Price{
					Unit:  unit.GiBHour,
					Price: ramCost,
				},
			},
		}

		ps.NodePricing = append(ps.NodePricing, nodePricing)

		// A GPU-qualified record must repeat CPU/RAM pricing
		for gpuKey, gpuCost := range nodeGPUCosts {
			if gpuKey.Region != key.Region || gpuKey.UsageType != key.UsageType {
				continue
			}

			gpuNodePricing := &pricing.NodePricing{
				Properties: nodePricing.Properties,
				Prices: pricing.Prices{
					pricing.ResourceCPU: nodePricing.Prices[pricing.ResourceCPU],
					pricing.ResourceRAM: nodePricing.Prices[pricing.ResourceRAM],
					pricing.ResourceGPU: {
						Unit:  unit.GPUHour,
						Price: gpuCost,
					},
				},
			}
			gpuNodePricing.Properties.Labels = map[string]string{
				gpuProductLabel: gpuKey.Product,
			}

			ps.NodePricing = append(ps.NodePricing, gpuNodePricing)
		}
	}
}

func (g *GCPPricingSource) buildVolumePricing(
	ps *pricing.PricingSet,
	volumeCosts map[volumeKey]float64,
) {
	for key, cost := range volumeCosts {
		volumePricing := &pricing.PersistentVolumePricing{
			Properties: pricing.PersistentVolumePricingProperties{
				Provider:   cloud.ProviderGCP,
				Region:     key.Region,
				VolumeType: key.VolumeType,
				Regional:   key.Regional,
			},
			Prices: pricing.Prices{
				pricing.ResourceStorage: pricing.Price{
					Unit:  unit.GiBHour,
					Price: cost,
				},
			},
		}

		ps.PersistentVolumePricing = append(ps.PersistentVolumePricing, volumePricing)
	}
}

package magalu

import "github.com/opencost/opencost/pkg/cloud/models"

// DefaultPricing supplies BRL estimates when a catalog SKU cannot be matched.
func DefaultPricing() *models.CustomPricing {
	return &models.CustomPricing{
		Provider:              "Magalu",
		CurrencyCode:          "BRL",
		Description:           "Magalu Cloud catalog-derived allocation weights and fallback estimates in BRL; matched SKUs use live catalog prices",
		CPU:                   "0.0205479432",
		SpotCPU:               "0.0205479432",
		RAM:                   "0.0157534254",
		SpotRAM:               "0.0157534254",
		GPU:                   "6",
		SpotGPU:               "6",
		Storage:               "0.0008904096",
		ZoneNetworkEgress:     "0",
		RegionNetworkEgress:   "0",
		InternetNetworkEgress: "0",
		NatGatewayEgress:      "0",
		NatGatewayIngress:     "0",
		DefaultLBPrice:        "0",
		CustomPricesEnabled:   "false",
	}
}

// ApplyPricingDefaults fills omitted Magalu prices without replacing configured rates.
func ApplyPricingDefaults(c *models.CustomPricing) *models.CustomPricing {
	d := DefaultPricing()
	if c.Provider == "" {
		c.Provider = d.Provider
	}
	if c.Description == "" {
		c.Description = d.Description
	}
	if c.CurrencyCode == "" {
		c.CurrencyCode = d.CurrencyCode
	}
	if c.CPU == "" {
		c.CPU = d.CPU
	}
	if c.SpotCPU == "" {
		c.SpotCPU = d.SpotCPU
	}
	if c.RAM == "" {
		c.RAM = d.RAM
	}
	if c.SpotRAM == "" {
		c.SpotRAM = d.SpotRAM
	}
	if c.GPU == "" {
		c.GPU = d.GPU
	}
	if c.SpotGPU == "" {
		c.SpotGPU = d.SpotGPU
	}
	if c.Storage == "" {
		c.Storage = d.Storage
	}
	if c.ZoneNetworkEgress == "" {
		c.ZoneNetworkEgress = d.ZoneNetworkEgress
	}
	if c.RegionNetworkEgress == "" {
		c.RegionNetworkEgress = d.RegionNetworkEgress
	}
	if c.InternetNetworkEgress == "" {
		c.InternetNetworkEgress = d.InternetNetworkEgress
	}
	if c.NatGatewayEgress == "" {
		c.NatGatewayEgress = d.NatGatewayEgress
	}
	if c.NatGatewayIngress == "" {
		c.NatGatewayIngress = d.NatGatewayIngress
	}
	if c.DefaultLBPrice == "" {
		c.DefaultLBPrice = d.DefaultLBPrice
	}
	if c.CustomPricesEnabled == "" {
		c.CustomPricesEnabled = d.CustomPricesEnabled
	}
	return c
}

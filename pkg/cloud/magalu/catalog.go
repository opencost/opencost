package magalu

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const catalogURL = "https://api.magalu.cloud/sku/v0/skus"

type skuGroup struct {
	Product string       `json:"product"`
	SKUs    []catalogSKU `json:"skus"`
}

type catalogSKU struct {
	SKU       string `json:"sku_external_name"`
	Flavor    string `json:"flavor_name"`
	Region    string `json:"region"`
	Hourly    string `json:"hourly_price"`
	PriceUnit string `json:"price_unit"`
	VCPU      int    `json:"vcpu"`
	RAM       struct {
		Value float64 `json:"value"`
		Unit  string  `json:"unit"`
	} `json:"ram"`
	Disk struct {
		Value float64 `json:"value"`
		Unit  string  `json:"unit"`
	} `json:"disk"`
	GPU *int `json:"gpu"`
}

type nodePrice struct {
	SKU, Flavor, Region string
	Hourly              float64
	VCPU                int
	RAM, Disk           float64
	GPU                 int
}

type volumePrice struct {
	SKU, Type, Region string
	Hourly            float64
}

type catalog struct {
	nodes   []nodePrice
	volumes []volumePrice
}

func parseCatalog(data []byte) (*catalog, error) {
	var groups []skuGroup
	if err := json.Unmarshal(data, &groups); err != nil {
		return nil, fmt.Errorf("decode Magalu SKU catalog: %w", err)
	}
	c := &catalog{}
	for _, group := range groups {
		for _, sku := range group.SKUs {
			price, err := strconv.ParseFloat(sku.Hourly, 64)
			if err != nil || math.IsNaN(price) || math.IsInf(price, 0) || price < 0 {
				continue
			}
			region := normalizeRegion(sku.Region)
			switch group.Product {
			case "Containers_Kubernetes", "Virtual_Machines":
				if sku.SKU == "" || sku.Flavor == "" || region == "" || sku.VCPU <= 0 || sku.RAM.Value <= 0 {
					continue
				}
				gpu := 0
				if sku.GPU != nil {
					gpu = *sku.GPU
				}
				c.nodes = append(c.nodes, nodePrice{SKU: sku.SKU, Flavor: sku.Flavor, Region: region, Hourly: price, VCPU: sku.VCPU, RAM: sku.RAM.Value, Disk: sku.Disk.Value, GPU: gpu})
			case "Block_Storage":
				if sku.SKU != "" && sku.Flavor != "" && region != "" && sku.PriceUnit == "gibibytes*seconds" {
					c.volumes = append(c.volumes, volumePrice{SKU: sku.SKU, Type: sku.Flavor, Region: region, Hourly: price})
				}
			}
		}
	}
	if len(c.nodes) == 0 || len(c.volumes) == 0 {
		return nil, fmt.Errorf("Magalu SKU catalog missing node or block storage pricing")
	}
	return c, nil
}

func normalizeRegion(region string) string {
	switch strings.ToLower(region) {
	case "se1", "br-se1", "br-se1-a", "br-se1-b", "br-se1-c":
		return "br-se1"
	case "ne1", "br-ne1", "br-ne1-a", "br-ne1-b":
		return "br-ne1"
	default:
		return strings.ToLower(region)
	}
}

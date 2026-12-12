package gcp

import (
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/opencost/opencost/core/pkg/pricing"
)

// testdata/storage_skus.json holds SKUs captured verbatim from the Cloud
// Billing Catalog. Hand-written fixtures previously encoded resource group
// names the catalog does not use, which let the hyperdisk mapping pass its
// tests while producing no hyperdisk pricing at all, so these assertions run
// against real payloads instead.
func TestParseVolumeSKUsFromCatalog(t *testing.T) {
	body, err := os.Open("testdata/storage_skus.json")
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	defer body.Close()

	source := &GCPPricingSource{}
	volumeCosts := map[volumeKey]float64{}

	if _, err := source.parsePage(body, map[nodeKey]float64{}, map[nodeKey]float64{}, map[gpuKey]float64{}, volumeCosts); err != nil {
		t.Fatalf("parsePage: %v", err)
	}

	// Monthly list price in us-west1, from the same catalog.
	wantZonal := map[pricing.VolumeType]float64{
		pricing.VolumeTypePDSSD:                             0.17,
		pricing.VolumeTypePDStandard:                        0.04,
		pricing.VolumeTypePDBalanced:                        0.10,
		pricing.VolumeTypePDExtreme:                         0.125,
		pricing.VolumeTypeHyperdiskBalanced:                 0.08,
		pricing.VolumeTypeHyperdiskBalancedHighAvailability: 0.16,
		pricing.VolumeTypeHyperdiskExtreme:                  0.125,
		pricing.VolumeTypeHyperdiskThroughput:               0.005,
		pricing.VolumeTypeHyperdiskML:                       0.08,
	}

	for volumeType, monthly := range wantZonal {
		key := volumeKey{Region: "us-west1", VolumeType: volumeType}
		hourly, ok := volumeCosts[key]
		if !ok {
			t.Errorf("no us-west1 pricing for %s", volumeType)
			continue
		}
		if got := hourly * 730; got < monthly-1e-9 || got > monthly+1e-9 {
			t.Errorf("%s = $%v/GiB-mo, want $%v", volumeType, got, monthly)
		}
	}

	wantRegional := map[pricing.VolumeType]float64{
		pricing.VolumeTypePDSSD:      0.34,
		pricing.VolumeTypePDBalanced: 0.20,
	}
	for volumeType, monthly := range wantRegional {
		key := volumeKey{Region: "us-west1", VolumeType: volumeType, Regional: true}
		hourly, ok := volumeCosts[key]
		if !ok {
			t.Errorf("no us-west1 regional pricing for %s", volumeType)
			continue
		}
		if got := hourly * 730; got < monthly-1e-9 || got > monthly+1e-9 {
			t.Errorf("regional %s = $%v/GiB-mo, want $%v", volumeType, got, monthly)
		}
	}
}

// The fixture also carries SKUs that price something other than plain attached
// capacity. None of them may become volume pricing, and in particular an
// IOPS SKU must never overwrite a per-GiB capacity price.
func TestParseVolumeSKUsRejectsNonCapacity(t *testing.T) {
	rejected := []string{
		"Hyperdisk Balanced IOPS in Oregon",
		"Hyperdisk Balanced Throughput in Oregon",
		"Extreme PD IOPS",
		"Asynchronous Replication Protection - Hyperdisk Balanced Capacity in Oregon",
		"Hyperdisk Balanced Capacity Confidential Mode in Oregon",
		"Hyperdisk Balanced Storage Pools Standard Capacity - Oregon",
		"SSD backed Local Storage",
		"Hyperdisk Balanced Instant Snapshot data storage in Oregon",
	}

	for _, description := range rejected {
		t.Run(description, func(t *testing.T) {
			sku := findFixtureSKU(t, description)
			volumeType, _ := mapGCPVolumeType(sku.Category.ResourceGroup, sku.Description)
			if volumeType != pricing.VolumeTypeNil {
				t.Errorf("mapped to %s, want no volume type", volumeType)
			}
		})
	}
}

func TestParseVolumeSKU_SkipsCapacityInAnotherUnit(t *testing.T) {
	sku := findFixtureSKU(t, "Hyperdisk Balanced Capacity in Oregon")
	sku.PricingInfo[0].PricingExpression.UsageUnit = "GiBy.h"

	volumeCosts := map[volumeKey]float64{}
	(&GCPPricingSource{}).parseVolumeSKU(sku, volumeCosts)

	if len(volumeCosts) != 0 {
		t.Errorf("an hourly capacity price was stored as if monthly: %v", volumeCosts)
	}
}

var fixtureSKUs = sync.OnceValues(func() ([]*GCPPricing, error) {
	body, err := os.ReadFile("testdata/storage_skus.json")
	if err != nil {
		return nil, err
	}
	var page GCPPricingResponse
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, err
	}
	return page.Skus, nil
})

// findFixtureSKU returns a copy, so a test can change it without affecting
// the others.
func findFixtureSKU(t *testing.T, description string) *GCPPricing {
	t.Helper()

	skus, err := fixtureSKUs()
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}

	for _, sku := range skus {
		if strings.EqualFold(sku.Description, description) {
			raw, err := json.Marshal(sku)
			if err != nil {
				t.Fatalf("copy fixture SKU: %v", err)
			}
			var copied GCPPricing
			if err := json.Unmarshal(raw, &copied); err != nil {
				t.Fatalf("copy fixture SKU: %v", err)
			}
			return &copied
		}
	}
	t.Fatalf("fixture has no SKU %q", description)
	return nil
}

package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	azcloud "github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/commerce/armcommerce"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v5"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/resources/armresources"
	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/resources/armsubscriptions"
	"github.com/stretchr/testify/require"

	"github.com/opencost/opencost/core/pkg/util/mathutil"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
)

func TestParseAzureSubscriptionID(t *testing.T) {
	cases := []struct {
		input    string
		expected string
	}{
		{
			input:    "azure:///subscriptions/0badafdf-1234-abcd-wxyz-123456789/...",
			expected: "0badafdf-1234-abcd-wxyz-123456789",
		},
		{
			input:    "azure:/subscriptions/0badafdf-1234-abcd-wxyz-123456789/...",
			expected: "",
		},
		{
			input:    "azure:///subscriptions//",
			expected: "",
		},
		{
			input:    "",
			expected: "",
		},
	}

	for _, test := range cases {
		result := ParseAzureSubscriptionID(test.input)
		if result != test.expected {
			t.Errorf("Input: %s, Expected: %s, Actual: %s", test.input, test.expected, result)
		}
	}
}

func TestConvertMeterToPricings(t *testing.T) {
	regions := map[string]string{
		"useast":             "US East",
		"japanwest":          "Japan West",
		"australiasoutheast": "Australia Southeast",
		"norwaywest":         "Norway West",
	}
	baseCPUPrice := "0.30000"

	meterInfo := func(category, subcategory, name, region string, rate float64) MeterInfo {
		return MeterInfo{
			MeterCategory:    &category,
			MeterSubCategory: &subcategory,
			MeterName:        &name,
			MeterRegion:      &region,
			MeterRates:       map[string]*float64{"0": &rate},
		}
	}

	t.Run("windows", func(t *testing.T) {
		info := meterInfo("Virtual Machines", "D2 Series Windows", "D2s v3", "AU Southeast", 0.3)
		results, err := convertMeterToPricings(info, regions, baseCPUPrice)
		require.NoError(t, err)
		key := "australiasoutheast,Standard_D2s_v3,ondemand,windows"
		pricing, ok := results[key]
		require.Truef(t, ok, "expected a pricing entry under key %q", key)
		require.NotNil(t, pricing.Node)
		require.Equal(t, "ondemand", pricing.Node.UsageType)
		require.Equal(t, "0.300000", pricing.Node.Cost)
		require.Equal(t, baseCPUPrice, pricing.Node.BaseCPUPrice)
	})

	t.Run("storage", func(t *testing.T) {
		info := meterInfo("Storage", "Premium SSD Managed Disks", "P4 LRS Disk", "US East", 2000)
		results, err := convertMeterToPricings(info, regions, baseCPUPrice)
		require.NoError(t, err)

		expectedHourly := formatPrice(tierHourlyFromMonthly(2000))
		expected := map[string]*AzurePricing{
			"useast,premium_ssd,LRS,P4": {
				PV: &models.PV{Cost: expectedHourly, Class: AzureDiskPremiumSSDStorageClass, Region: "useast", Size: "P4"},
			},
		}
		require.Equal(t, expected, results)

		ensureDiskClassFallbacks(results)
		require.Equal(t, "0.085616", results["useast,premium_ssd"].PV.Cost)
	})

	t.Run("virtual machines", func(t *testing.T) {
		info := meterInfo("Virtual Machines", "Eav4/Easv4 Series", "E96a v4/E96as v4 Low Priority", "JA West", 10)
		results, err := convertMeterToPricings(info, regions, baseCPUPrice)
		require.NoError(t, err)

		expected := map[string]*AzurePricing{
			"japanwest,Standard_E96a_v4,preemptible": {
				Node: &models.Node{Cost: "10.000000", BaseCPUPrice: "0.30000", UsageType: "preemptible"},
			},
			"japanwest,Standard_E96as_v4,preemptible": {
				Node: &models.Node{Cost: "10.000000", BaseCPUPrice: "0.30000", UsageType: "preemptible"},
			},
		}
		require.Equal(t, expected, results)
	})
}

func TestSelectRetailPrice(t *testing.T) {
	cases := []struct {
		name               string
		linuxRetailPrice   string
		windowsRetailPrice string
		spotPrice          string
		windowsSpotPrice   string
		spot               bool
		isWindows          bool
		expected           string
		expectErr          bool
	}{
		{
			name:               "windows retail prefers windows price",
			linuxRetailPrice:   "1.000000",
			windowsRetailPrice: "2.000000",
			isWindows:          true,
			expected:           "2.000000",
		},
		{
			name:             "windows retail falls back to linux when windows missing",
			linuxRetailPrice: "1.000000",
			isWindows:        true,
			expected:         "1.000000",
		},
		{
			name:             "linux retail uses linux price",
			linuxRetailPrice: "1.000000",
			isWindows:        false,
			expected:         "1.000000",
		},
		{
			name:             "windows spot prefers windows spot price",
			spotPrice:        "0.500000",
			windowsSpotPrice: "0.900000",
			spot:             true,
			isWindows:        true,
			expected:         "0.900000",
		},
		{
			name:      "windows spot falls back to linux spot when windows missing",
			spotPrice: "0.500000",
			spot:      true,
			isWindows: true,
			expected:  "0.500000",
		},
		{
			name:      "linux spot uses linux spot price",
			spotPrice: "0.500000",
			spot:      true,
			isWindows: false,
			expected:  "0.500000",
		},
		{
			name:               "spot windows with no spot price falls back to retail",
			windowsRetailPrice: "2.000000",
			spot:               true,
			isWindows:          true,
			expected:           "2.000000",
		},
		{
			name:      "no price available returns error",
			isWindows: true,
			expectErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := selectRetailPrice("eastus", "Standard_D2s_v3", tc.linuxRetailPrice, tc.windowsRetailPrice, tc.spotPrice, tc.windowsSpotPrice, tc.spot, tc.isWindows)
			if tc.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, got)
		})
	}
}

func TestConvertMeterToPricings_PremiumSSDIgnoresDiskMount(t *testing.T) {
	regions := map[string]string{
		"centralus": "Central US",
	}
	baseCPUPrice := "0.30000"

	meterInfo := func(category, subcategory, name, region string, rate float64) MeterInfo {
		return MeterInfo{
			MeterCategory:    &category,
			MeterSubCategory: &subcategory,
			MeterName:        &name,
			MeterRegion:      &region,
			MeterRates:       map[string]*float64{"0": &rate},
		}
	}

	// Order matters: Disk first, Disk Mount second mirrors the Azure Rate Card
	// sort order and reproduces the overwrite bug.
	meters := []MeterInfo{
		meterInfo("Storage", "Premium SSD Managed Disks", "P4 LRS Disk", "US Central", 5.2795),
		meterInfo("Storage", "Premium SSD Managed Disks", "P4 LRS Disk Mount", "US Central", 0.32),
	}

	result := map[string]*AzurePricing{}
	for _, meter := range meters {
		pricings, err := convertMeterToPricings(meter, regions, baseCPUPrice)
		require.NoError(t, err)
		for key, pricing := range pricings {
			result[key] = pricing
		}
	}

	pricing := result["centralus,premium_ssd,LRS,P4"]
	require.NotNil(t, pricing)
	require.NotNil(t, pricing.PV)
	// Must reflect the Disk hourly price, not the Disk Mount price.
	require.Equal(t, formatPrice(tierHourlyFromMonthly(5.2795)), pricing.PV.Cost,
		"premium_ssd P4 pricing must use 'P4 LRS Disk' meter and ignore 'P4 LRS Disk Mount'")
	_, mountPresent := result["centralus,premium_ssd,LRS,P4 Mount"]
	require.False(t, mountPresent)
}

func TestRemoveManagedDiskTierEntries_KeepWindowsNodeKey(t *testing.T) {
	prices := map[string]*AzurePricing{
		"centralus,premium_ssd,LRS,P4": {
			PV: &models.PV{
				Cost:   formatPrice(tierHourlyFromMonthly(5.2795)),
				Class:  AzureDiskPremiumSSDStorageClass,
				Region: "centralus",
				Size:   "P4",
			},
		},
		"centralus,Standard_D2s_v3,ondemand,windows": {
			Node: &models.Node{
				Cost:         "0.300000",
				BaseCPUPrice: "0.30000",
				UsageType:    "ondemand",
			},
		},
	}

	removeManagedDiskTierEntries(prices)

	_, diskTierPresent := prices["centralus,premium_ssd,LRS,P4"]
	require.False(t, diskTierPresent)

	_, windowsPresent := prices["centralus,Standard_D2s_v3,ondemand,windows"]
	require.True(t, windowsPresent)
}

func TestSelectDiskTier(t *testing.T) {
	cases := []struct {
		name         string
		storageClass string
		sizeGiB      float64
		wantTier     string
		wantOK       bool
	}{
		{name: "10 gib premium maps to P3", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 10, wantTier: "P3", wantOK: true},
		{name: "32 gib premium maps to P4", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 32, wantTier: "P4", wantOK: true},
		{name: "33 gib premium maps to P6", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 33, wantTier: "P6", wantOK: true},
		{name: "100 gib premium maps to P10", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 100, wantTier: "P10", wantOK: true},
		{name: "512 gib standard ssd maps to E20", storageClass: AzureDiskStandardSSDStorageClass, sizeGiB: 512, wantTier: "E20", wantOK: true},
		{name: "64 gib hdd maps to S6", storageClass: AzureDiskStandardStorageClass, sizeGiB: 64, wantTier: "S6", wantOK: true},
		{name: "over max premium clamps to P80", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 40000, wantTier: "P80", wantOK: true},
		{name: "zero size", storageClass: AzureDiskPremiumSSDStorageClass, sizeGiB: 0, wantOK: false},
		{name: "unknown class", storageClass: "unknown", sizeGiB: 10, wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tier, ok := selectDiskTier(tc.storageClass, tc.sizeGiB)
			require.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				require.Equal(t, tc.wantTier, tier.Name)
			}
		})
	}
}

func TestAzurePVPricing_TierAware(t *testing.T) {
	az := &Azure{
		Pricing: map[string]*AzurePricing{
			"centralus,premium_ssd": {
				PV: &models.PV{Cost: "0.000226", Class: AzureDiskPremiumSSDStorageClass, Region: "centralus"},
			},
			"centralus,standard_ssd": {
				PV: &models.PV{Cost: "0.000103", Class: AzureDiskStandardSSDStorageClass, Region: "centralus"},
			},
			"centralus,Custom_LRS": {
				PV: &models.PV{Cost: "0.100000", Class: "Custom_LRS", Region: "centralus"},
			},
		},
		managedDiskTierHourly: map[string]float64{
			"centralus,premium_ssd,LRS,P3":   tierHourlyFromMonthly(2.64),
			"centralus,premium_ssd,LRS,P4":   tierHourlyFromMonthly(5.2795),
			"centralus,premium_ssd,LRS,P10":  tierHourlyFromMonthly(19.71),
			"centralus,premium_ssd,ZRS,P3":   tierHourlyFromMonthly(4.0),
			"centralus,standard_ssd,LRS,E20": tierHourlyFromMonthly(38.4),
		},
	}

	t.Run("10 gib premium uses P3 effective rate", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       10,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(2.64, 10)), pv.Cost)
		require.Equal(t, "10", pv.Size)
	})

	t.Run("10 gib premium uses P3 effective rate with CSI driver using skuname", func(t *testing.T) {
		key := &azurePvKey{
			StorageDriver: "disk.csi.azure.com",
			DefaultRegion: "centralus",
			SizeGiB:       10,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(2.64, 10)), pv.Cost)
		require.Equal(t, "10", pv.Size)
	})

	t.Run("10 gib premium uses P3 effective rate with CSI driver using skuName", func(t *testing.T) {
		key := &azurePvKey{
			StorageDriver: "disk.csi.azure.com",
			DefaultRegion: "centralus",
			SizeGiB:       10,
			StorageClassParameters: map[string]string{
				"skuName": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(2.64, 10)), pv.Cost)
		require.Equal(t, "10", pv.Size)
	})

	t.Run("100 gib premium uses P10 effective rate", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       100,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(19.71, 100)), pv.Cost)
	})

	t.Run("512 gib standard ssd uses E20", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       512,
			StorageClassParameters: map[string]string{
				"skuname": "StandardSSD_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(38.4, 512)), pv.Cost)
	})

	t.Run("premium zrs uses zrs meter", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       10,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_ZRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, formatPrice(effectiveGiBHourRate(4.0, 10)), pv.Cost)
	})

	t.Run("missing size falls back to class rate", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       0,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, "0.000226", pv.Cost)
	})

	t.Run("missing preferred tier falls back to class rate when no larger tier is available", func(t *testing.T) {
		azMissing := &Azure{
			Pricing: map[string]*AzurePricing{
				"centralus,premium_ssd": {
					PV: &models.PV{Cost: "0.000226", Class: AzureDiskPremiumSSDStorageClass, Region: "centralus"},
				},
			},
			managedDiskTierHourly: map[string]float64{
				"centralus,premium_ssd,LRS,P4": tierHourlyFromMonthly(5.2795),
			},
		}
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       100,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_LRS",
			},
		}
		key.resolveSKU()
		pv, err := azMissing.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, "0.000226", pv.Cost)
	})

	t.Run("zrs missing size falls back to lrs class rate", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       0,
			StorageClassParameters: map[string]string{
				"skuname": "Premium_ZRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, "0.000226", pv.Cost)
	})

	t.Run("unknown skuname preserves legacy lookup behavior", func(t *testing.T) {
		key := &azurePvKey{
			DefaultRegion: "centralus",
			SizeGiB:       1,
			StorageClassParameters: map[string]string{
				"skuname": "Custom_LRS",
			},
		}
		key.resolveSKU()
		pv, err := az.PVPricing(key)
		require.NoError(t, err)
		require.Equal(t, "0.100000", pv.Cost)
	})
}

func TestEnsureDiskClassFallbacks_UsesSmallestAvailableTier(t *testing.T) {
	prices := map[string]*AzurePricing{
		"useast,premium_ssd,LRS,P4": {
			PV: &models.PV{Cost: formatPrice(tierHourlyFromMonthly(5.2795)), Class: AzureDiskPremiumSSDStorageClass, Region: "useast", Size: "P4"},
		},
		"useast,premium_ssd,LRS,P10": {
			PV: &models.PV{Cost: formatPrice(tierHourlyFromMonthly(19.71)), Class: AzureDiskPremiumSSDStorageClass, Region: "useast", Size: "P10"},
		},
	}
	ensureDiskClassFallbacks(prices)
	require.NotNil(t, prices["useast,premium_ssd"])
	require.Equal(t, formatPrice(effectiveGiBHourRate(5.2795, 32)), prices["useast,premium_ssd"].PV.Cost)
}

func TestManagedDiskTierPricing_IsNotExportedInPricingMap(t *testing.T) {
	prices := map[string]*AzurePricing{
		"centralus,premium_ssd,LRS,P4": {
			PV: &models.PV{Cost: formatPrice(tierHourlyFromMonthly(5.2795)), Class: AzureDiskPremiumSSDStorageClass, Region: "centralus", Size: "P4"},
		},
		"centralus,premium_ssd": {
			PV: &models.PV{Cost: "0.000226", Class: AzureDiskPremiumSSDStorageClass, Region: "centralus"},
		},
	}

	tierHourly := collectManagedDiskTierHourly(prices)
	removeManagedDiskTierEntries(prices)

	require.Contains(t, tierHourly, "centralus,premium_ssd,LRS,P4")
	require.NotContains(t, prices, "centralus,premium_ssd,LRS,P4")
	require.Contains(t, prices, "centralus,premium_ssd")
}

func TestFindCostForDisk_TierAware(t *testing.T) {
	var loc = "centralus"
	var size int32 = 100
	az := &Azure{
		managedDiskTierHourly: map[string]float64{
			"centralus,premium_ssd,LRS,P10": tierHourlyFromMonthly(19.71),
		},
	}
	cost, err := az.findCostForDisk(&armcompute.Disk{
		Location: &loc,
		SKU: &armcompute.DiskSKU{
			Name: ptr(armcompute.DiskStorageAccountTypes("Premium_LRS")),
		},
		Properties: &armcompute.DiskProperties{
			DiskSizeGB: &size,
		},
	})
	require.NoError(t, err)
	require.InDelta(t, 19.71, cost, 0.0001)
}

func TestAzure_findCostForDisk(t *testing.T) {
	var loc string = "location"
	var size int32 = 1

	az := &Azure{
		Pricing: map[string]*AzurePricing{
			"location,nil": nil,
			"location,nilpv": {
				PV: nil,
			},
			"location,ssd": {
				PV: &models.PV{
					Cost: "1",
				},
			},
		},
	}

	testCases := []struct {
		name   string
		disk   *armcompute.Disk
		exp    float64
		expErr error
	}{
		{
			"disk is nil",
			nil,
			0.0,
			fmt.Errorf("disk is empty"),
		},
		{
			"nil location",
			&armcompute.Disk{
				Location: nil,
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("ssd")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: &size,
				},
			},
			0.0,
			fmt.Errorf("failed to find pricing for key: ,ssd"),
		},
		{
			"nil disk properties",
			&armcompute.Disk{
				Location: &loc,
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("ssd")),
				},
				Properties: nil,
			},
			0.0,
			fmt.Errorf("disk properties are nil"),
		},
		{
			"nil disk size",
			&armcompute.Disk{
				Location: &loc,
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("ssd")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: nil,
				},
			},
			0.0,
			fmt.Errorf("disk size is nil"),
		},
		{
			"sku does not exist",
			&armcompute.Disk{
				Location: &loc,
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("doesnotexist")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: &size,
				},
			},
			0.0,
			fmt.Errorf("failed to find pricing for key: location,doesnotexist"),
		},
		{
			"pricing is nil",
			&armcompute.Disk{
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("nil")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: &size,
				},
			},
			0.0,
			fmt.Errorf("failed to find pricing for key: location,nil"),
		},
		{
			"pricing.PV is nil",
			&armcompute.Disk{
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("nilpv")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: &size,
				},
			},
			0.0,
			fmt.Errorf("pricing for key 'location,nilpv' has nil PV"),
		},
		{
			"valid (ssd)",
			&armcompute.Disk{
				Location: &loc,
				SKU: &armcompute.DiskSKU{
					Name: ptr(armcompute.DiskStorageAccountTypes("ssd")),
				},
				Properties: &armcompute.DiskProperties{
					DiskSizeGB: &size,
				},
			},
			730.0,
			nil,
		},
		{
			"nil sku",
			&armcompute.Disk{
				Location:   nil,
				SKU:        nil,
				Properties: nil,
			},
			0.0,
			fmt.Errorf("disk sku is nil"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			act, actErr := az.findCostForDisk(tc.disk)
			if actErr != nil && tc.expErr == nil {
				t.Fatalf("unexpected error: %s", actErr)
			}
			if tc.expErr != nil && actErr == nil {
				t.Fatalf("missing expected error: %s", tc.expErr)
			}
			if !mathutil.Approximately(tc.exp, act) {
				t.Fatalf("expected value %f; got %f", tc.exp, act)
			}
		})
	}
}

func TestAzurePVKeyFeatures(t *testing.T) {
	tests := []struct {
		name          string
		storageDriver string
		parameters    map[string]string
		expected      string
	}{
		{
			name: "managed disk storageaccounttype premium",
			parameters: map[string]string{
				"storageaccounttype": "Premium_LRS",
			},
			expected: "eastus,premium_ssd",
		},
		{
			name: "managed disk csi skuname premium",
			parameters: map[string]string{
				"skuname": "Premium_LRS",
			},
			expected: "eastus,premium_ssd",
		},
		{
			name: "managed disk csi skuname premium zrs",
			parameters: map[string]string{
				"skuname": "Premium_ZRS",
			},
			expected: "eastus,premium_ssd",
		},
		{
			name: "managed disk csi skuname standard ssd",
			parameters: map[string]string{
				"skuname": "StandardSSD_LRS",
			},
			expected: "eastus,standard_ssd",
		},
		{
			name: "managed disk csi skuname standard hdd",
			parameters: map[string]string{
				"skuname": "Standard_LRS",
			},
			expected: "eastus,standard_hdd",
		},
		{
			name: "azure files skuName remains file pricing",
			parameters: map[string]string{
				"skuName": "Premium_LRS",
			},
			expected: "eastus,premium_smb",
		},
		{
			name: "azure files skuName standard remains file pricing",
			parameters: map[string]string{
				"skuName": "Standard_LRS",
			},
			expected: "eastus,standard_smb",
		},
		{
			name:          "azure files skuName remains file pricing with csi driver",
			storageDriver: "file.csi.azure.com",
			parameters: map[string]string{
				"skuName": "Premium_LRS",
			},
			expected: "eastus,premium_smb",
		},
		{
			name:          "azure files skuName standard remains file pricing with csi driver",
			storageDriver: "file.csi.azure.com",
			parameters: map[string]string{
				"skuName": "Standard_LRS",
			},
			expected: "eastus,standard_smb",
		},
		{
			name:          "azure files skuname remains file pricing with csi driver",
			storageDriver: "file.csi.azure.com",
			parameters: map[string]string{
				"skuname": "Premium_LRS",
			},
			expected: "eastus,premium_smb",
		},
		{
			name:          "azure files skuname standard remains file pricing with csi driver",
			storageDriver: "file.csi.azure.com",
			parameters: map[string]string{
				"skuname": "Standard_LRS",
			},
			expected: "eastus,standard_smb",
		},
		{
			name: "unknown skuname keeps raw legacy class key",
			parameters: map[string]string{
				"skuname": "Custom_LRS",
			},
			expected: "eastus,Custom_LRS",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key := &azurePvKey{
				StorageDriver:          tc.storageDriver,
				StorageClassParameters: tc.parameters,
				DefaultRegion:          "eastus",
			}

			require.Equal(t, tc.expected, key.Features())
		})
	}
}

func Test_buildAzureRetailPricesURL(t *testing.T) {
	testCases := []struct {
		name         string
		region       string
		skuName      string
		currencyCode string
		expected     string
	}{
		{
			name:         "all parameters provided",
			region:       "eastus",
			skuName:      "Standard_D8ds_v5",
			currencyCode: "USD",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='USD'&$filter=armRegionName+eq+%27eastus%27+and+armSkuName+eq+%27Standard_D8ds_v5%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "no currency code",
			region:       "westus",
			skuName:      "Standard_D4s_v3",
			currencyCode: "",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&$filter=armRegionName+eq+%27westus%27+and+armSkuName+eq+%27Standard_D4s_v3%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "no region",
			region:       "",
			skuName:      "Standard_D8s_v3",
			currencyCode: "EUR",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='EUR'&$filter=armSkuName+eq+%27Standard_D8s_v3%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "no sku name",
			region:       "northeurope",
			skuName:      "",
			currencyCode: "GBP",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='GBP'&$filter=armRegionName+eq+%27northeurope%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "only currency code",
			region:       "",
			skuName:      "",
			currencyCode: "JPY",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='JPY'&$filter=serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "no parameters",
			region:       "",
			skuName:      "",
			currencyCode: "",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&$filter=serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "region with special characters",
			region:       "south-central-us",
			skuName:      "Standard_B2s",
			currencyCode: "USD",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='USD'&$filter=armRegionName+eq+%27south-central-us%27+and+armSkuName+eq+%27Standard_B2s%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
		{
			name:         "sku name with underscores",
			region:       "eastus2",
			skuName:      "Standard_E16_v3",
			currencyCode: "CAD",
			expected:     "https://prices.azure.com/api/retail/prices?$skip=0&currencyCode='CAD'&$filter=armRegionName+eq+%27eastus2%27+and+armSkuName+eq+%27Standard_E16_v3%27+and+serviceFamily+eq+%27Compute%27+and+type+eq+%27Consumption%27+and+contains%28meterName%2C%27Low+Priority%27%29+eq+false",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := buildAzureRetailPricesURL(tc.region, tc.skuName, tc.currencyCode)
			require.Equal(t, tc.expected, result, "URL mismatch for test case: %s", tc.name)
		})
	}
}

func TestAzureKeyFeaturesOS(t *testing.T) {
	tests := []struct {
		name     string
		labels   map[string]string
		expected string
	}{
		{
			name: "windows node via kubernetes.io/os",
			labels: map[string]string{
				"kubernetes.io/os":                 "windows",
				"node.kubernetes.io/instance-type": "Standard_D4s_v3",
				"topology.kubernetes.io/region":    "eastus",
			},
			expected: "eastus,Standard_D4s_v3,ondemand,windows",
		},
		{
			name: "windows node via beta.kubernetes.io/os",
			labels: map[string]string{
				"beta.kubernetes.io/os":            "windows",
				"node.kubernetes.io/instance-type": "Standard_D4s_v3",
				"topology.kubernetes.io/region":    "eastus",
			},
			expected: "eastus,Standard_D4s_v3,ondemand,windows",
		},
		{
			name: "linux node",
			labels: map[string]string{
				"kubernetes.io/os":                 "linux",
				"node.kubernetes.io/instance-type": "Standard_D4s_v3",
				"topology.kubernetes.io/region":    "eastus",
			},
			expected: "eastus,Standard_D4s_v3,ondemand",
		},
		{
			name: "no OS label defaults to linux key",
			labels: map[string]string{
				"node.kubernetes.io/instance-type": "Standard_D4s_v3",
				"topology.kubernetes.io/region":    "eastus",
			},
			expected: "eastus,Standard_D4s_v3,ondemand",
		},
		{
			name: "windows case-insensitive",
			labels: map[string]string{
				"kubernetes.io/os":                 "Windows",
				"node.kubernetes.io/instance-type": "Standard_D4s_v3",
				"topology.kubernetes.io/region":    "eastus",
			},
			expected: "eastus,Standard_D4s_v3,ondemand,windows",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key := &azureKey{Labels: tc.labels}
			require.Equal(t, tc.expected, key.Features())
		})
	}
}

func Test_extractAzureVMRetailAndSpotPrices(t *testing.T) {
	testCases := []struct {
		name                  string
		jsonResponse          string
		expectedRetail        string
		expectedWindowsRetail string
		expectedSpot          string
		expectedWindowsSpot   string
		expectedError         bool
		expectedErrorMsg      string
	}{
		{
			name: "valid response with retail and spot prices",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"tierMinimumUnits": 0,
						"retailPrice": 0.384,
						"unitPrice": 0.384,
						"armRegionName": "eastus2",
						"location": "US East 2",
						"effectiveStartDate": "2023-01-01T00:00:00Z",
						"meterId": "abc-123",
						"meterName": "D8ds v5",
						"productId": "DZH318Z0BQ4B",
						"skuId": "DZH318Z0BQ4B/00G1",
						"productName": "Virtual Machines Ddsv5 Series",
						"skuName": "D8ds v5",
						"serviceName": "Virtual Machines",
						"serviceId": "DZH313Z7MMC8",
						"serviceFamily": "Compute",
						"unitOfMeasure": "1 Hour",
						"type": "Consumption",
						"isPrimaryMeterRegion": true,
						"armSkuName": "Standard_D8ds_v5"
					},
					{
						"currencyCode": "USD",
						"tierMinimumUnits": 0,
						"retailPrice": 0.0768,
						"unitPrice": 0.0768,
						"armRegionName": "eastus2",
						"location": "US East 2",
						"effectiveStartDate": "2023-01-01T00:00:00Z",
						"meterId": "def-456",
						"meterName": "D8ds v5 Spot",
						"productId": "DZH318Z0BQ4B",
						"skuId": "DZH318Z0BQ4B/00G2",
						"productName": "Virtual Machines Ddsv5 Series",
						"skuName": "D8ds v5 Spot",
						"serviceName": "Virtual Machines",
						"serviceId": "DZH313Z7MMC8",
						"serviceFamily": "Compute",
						"unitOfMeasure": "1 Hour",
						"type": "Consumption",
						"isPrimaryMeterRegion": true,
						"armSkuName": "Standard_D8ds_v5"
					}
				],
				"NextPageLink": "",
				"Count": 2
			}`,
			expectedRetail: "0.384000",
			expectedSpot:   "0.076800",
			expectedError:  false,
		},
		{
			name: "only retail price available",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"retailPrice": 0.192,
						"armRegionName": "westus",
						"productName": "Virtual Machines Dsv3 Series",
						"skuName": "D4s v3",
						"armSkuName": "Standard_D4s_v3"
					}
				],
				"Count": 1
			}`,
			expectedRetail: "0.192000",
			expectedSpot:   "",
			expectedError:  false,
		},
		{
			name: "only spot price available",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"retailPrice": 0.0384,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series",
						"skuName": "D4s v3 Spot",
						"armSkuName": "Standard_D4s_v3"
					}
				],
				"Count": 1
			}`,
			expectedRetail: "",
			expectedSpot:   "0.038400",
			expectedError:  false,
		},
		{
			name: "returns separate Windows and Linux prices",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"retailPrice": 0.5,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series Windows",
						"skuName": "D4s v3",
						"armSkuName": "Standard_D4s_v3"
					},
					{
						"currencyCode": "USD",
						"retailPrice": 0.192,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series",
						"skuName": "D4s v3",
						"armSkuName": "Standard_D4s_v3"
					}
				],
				"Count": 2
			}`,
			expectedRetail:        "0.192000",
			expectedWindowsRetail: "0.500000",
			expectedSpot:          "",
			expectedWindowsSpot:   "",
			expectedError:         false,
		},
		{
			name: "windows spot price available",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"retailPrice": 0.12,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series Windows",
						"skuName": "D4s v3 Spot",
						"armSkuName": "Standard_D4s_v3"
					}
				],
				"Count": 1
			}`,
			expectedRetail:        "",
			expectedWindowsRetail: "",
			expectedSpot:          "",
			expectedWindowsSpot:   "0.120000",
			expectedError:         false,
		},
		{
			name: "filters out low priority instances",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [
					{
						"currencyCode": "USD",
						"retailPrice": 0.05,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series",
						"skuName": "D4s v3 Low Priority",
						"armSkuName": "Standard_D4s_v3"
					},
					{
						"currencyCode": "USD",
						"retailPrice": 0.192,
						"armRegionName": "eastus",
						"productName": "Virtual Machines Dsv3 Series",
						"skuName": "D4s v3",
						"armSkuName": "Standard_D4s_v3"
					}
				],
				"Count": 2
			}`,
			expectedRetail: "0.192000",
			expectedSpot:   "",
			expectedError:  false,
		},
		{
			name: "empty items array",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"CustomerEntityId": "Default",
				"CustomerEntityType": "Retail",
				"Items": [],
				"Count": 0
			}`,
			expectedRetail: "",
			expectedSpot:   "",
			expectedError:  false,
		},
		{
			name: "invalid JSON",
			jsonResponse: `{
				"BillingCurrency": "USD",
				"Items": [
					{
						"retailPrice": "invalid"
					}
				]
			`,
			expectedRetail:   "",
			expectedSpot:     "",
			expectedError:    true,
			expectedErrorMsg: "error unmarshalling data",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Create a mock http.Response with the JSON response as the body
			resp := &http.Response{
				StatusCode: 200,
				Body:       io.NopCloser(bytes.NewBufferString(tc.jsonResponse)),
			}

			linuxRetail, windowsRetail, spotPrice, windowsSpotPrice, err := extractAzureVMRetailAndSpotPrices(resp)

			if tc.expectedError {
				require.Error(t, err)
				if tc.expectedErrorMsg != "" {
					require.Contains(t, err.Error(), tc.expectedErrorMsg)
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expectedRetail, linuxRetail, "Linux retail price mismatch")
				require.Equal(t, tc.expectedWindowsRetail, windowsRetail, "Windows retail price mismatch")
				require.Equal(t, tc.expectedSpot, spotPrice, "Spot price mismatch")
				require.Equal(t, tc.expectedWindowsSpot, windowsSpotPrice, "Windows spot price mismatch")
			}
		})
	}
}

// failingReader is an io.Reader that always errors, used to exercise the
// response body read-failure path in extractAzureVMRetailAndSpotPrices.
type failingReader struct{}

func (failingReader) Read(_ []byte) (int, error) {
	return 0, fmt.Errorf("simulated read failure")
}

func Test_extractAzureVMRetailAndSpotPrices_bodyReadError(t *testing.T) {
	resp := &http.Response{
		StatusCode: 200,
		Body:       io.NopCloser(failingReader{}),
	}

	_, _, _, _, err := extractAzureVMRetailAndSpotPrices(resp)

	require.Error(t, err)
	require.Contains(t, err.Error(), "error getting response")
}

// azureMockConfig implements models.ProviderConfig for testing RefreshCustomPricing.
type azureMockConfig struct {
	customPricing *models.CustomPricing
}

func (m *azureMockConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return m.customPricing, nil
}

func (m *azureMockConfig) Update(_ func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *azureMockConfig) UpdateFromMap(_ map[string]string) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *azureMockConfig) ConfigFileManager() *config.ConfigFileManager {
	return nil
}

func TestAzureRefreshCustomPricing(t *testing.T) {
	cpuPrice := "0.04"
	cp := &models.CustomPricing{CPU: cpuPrice}

	node := &AzurePricing{Node: &models.Node{BaseCPUPrice: "old"}}
	az := &Azure{
		Config:  &azureMockConfig{customPricing: cp},
		Pricing: map[string]*AzurePricing{"eastus,Standard_D2s_v3,ondemand": node},
	}

	if err := az.RefreshCustomPricing(); err != nil {
		t.Fatalf("RefreshCustomPricing() unexpected error: %v", err)
	}
	if node.Node.BaseCPUPrice != cpuPrice {
		t.Errorf("BaseCPUPrice = %q, want %q", node.Node.BaseCPUPrice, cpuPrice)
	}
}

func TestAzureRefreshCustomPricingNilNode(t *testing.T) {
	cp := &models.CustomPricing{CPU: "0.04"}
	// A Pricing entry with nil Node should not panic.
	az := &Azure{
		Config:  &azureMockConfig{customPricing: cp},
		Pricing: map[string]*AzurePricing{"key": {Node: nil}},
	}
	if err := az.RefreshCustomPricing(); err != nil {
		t.Fatalf("RefreshCustomPricing() unexpected error: %v", err)
	}
}

// fakeTransport is an azcore policy.Transporter that serves canned responses so
// the track-2 clients are tested without calling Azure.
type fakeTransport func(req *http.Request) (*http.Response, error)

func (f fakeTransport) Do(req *http.Request) (*http.Response, error) { return f(req) }

// fakeCredential is a static azcore.TokenCredential.
type fakeCredential struct{}

func (fakeCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "fake-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func jsonResp(req *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}
}

func fakeARMOptions(cfg azcloud.Configuration, rt fakeTransport) *arm.ClientOptions {
	opts := newARMClientOptions(cfg)
	opts.Transport = rt
	opts.Retry = policy.RetryOptions{MaxRetries: -1}
	opts.DisableRPRegistration = true
	return opts
}

func TestDetermineCloudByRegion(t *testing.T) {
	cases := map[string]azcloud.Configuration{
		"eastus":             azcloud.AzurePublic,
		"":                   azcloud.AzurePublic,
		"chinaeast2":         azcloud.AzureChina,
		"ChinaNorth3":        azcloud.AzureChina,
		"usgovvirginia":      azcloud.AzureGovernment,
		"usdodcentral":       azcloud.AzureGovernment,
		"USGovArizona":       azcloud.AzureGovernment,
		"westeurope":         azcloud.AzurePublic,
		"australiasoutheast": azcloud.AzurePublic,
	}
	for region, want := range cases {
		require.Equal(t, want, determineCloudByRegion(region), region)
	}
}

func TestNewARMCredential(t *testing.T) {
	t.Run("service principal uses the client secret flow", func(t *testing.T) {
		cred, err := newARMCredential("client-id", "client-secret", "00000000-0000-0000-0000-000000000000", azcloud.AzureChina)
		require.NoError(t, err)
		require.IsType(t, &azidentity.ClientSecretCredential{}, cred)
	})
	t.Run("incomplete service principal falls back to the default chain", func(t *testing.T) {
		for _, args := range [][3]string{{"", "", ""}, {"client-id", "", "tenant"}, {"client-id", "secret", ""}, {"", "secret", "tenant"}} {
			cred, err := newARMCredential(args[0], args[1], args[2], azcloud.AzurePublic)
			require.NoError(t, err)
			require.IsType(t, &azidentity.DefaultAzureCredential{}, cred)
		}
	})
	t.Run("invalid tenant is an error that does not echo the secret", func(t *testing.T) {
		_, err := newARMCredential("client-id", "s3cr3t-value", "not a tenant!", azcloud.AzurePublic)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "s3cr3t-value")
	})
}

func TestMeterInfoFromARM(t *testing.T) {
	name, region := "D2s v3", "US East"
	rate, zero := float32(0.096), float32(0)
	info := meterInfoFromARM(&armcommerce.MeterInfo{
		MeterName:   &name,
		MeterRegion: &region,
		MeterRates:  map[string]*float32{"0": &rate, "100": &zero, "skipped": nil},
	})
	require.Equal(t, &name, info.MeterName)
	require.Equal(t, &region, info.MeterRegion)
	require.Len(t, info.MeterRates, 2)
	// 0.096 as float32 widened to float64 would be 0.09600000083446503.
	require.Equal(t, 0.096, *info.MeterRates["0"])
	require.Equal(t, 0.0, *info.MeterRates["100"])
}

func TestGetRateCardMeters(t *testing.T) {
	const body = `{"Currency":"USD","Locale":"en-US","Meters":[
		{"MeterName":"D2s v3","MeterCategory":"Virtual Machines","MeterSubCategory":"Dsv3 Series","MeterRegion":"US East","Unit":"1 Hour","MeterRates":{"0":0.096}},
		null]}`

	var got *http.Request
	rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
		got = req
		return jsonResp(req, http.StatusOK, body), nil
	})
	opts := fakeARMOptions(azcloud.AzureGovernment, rt)
	client, err := armcommerce.NewRateCardClient("sub-1", fakeCredential{}, opts)
	require.NoError(t, err)

	meters, err := getRateCardMeters(context.Background(), client, "OfferDurableId eq 'MS-AZR-0003p'")
	require.NoError(t, err)
	require.Len(t, meters, 1)
	require.Equal(t, "D2s v3", *meters[0].MeterName)
	require.Equal(t, "1 Hour", *meters[0].Unit)
	require.Equal(t, 0.096, *meters[0].MeterRates["0"])

	// The sovereign cloud endpoint, subscription and filter are used, with the bearer token.
	require.Equal(t, "management.usgovcloudapi.net", got.URL.Host)
	require.Equal(t, "/subscriptions/sub-1/providers/Microsoft.Commerce/rateCard", got.URL.Path)
	require.Equal(t, "OfferDurableId eq 'MS-AZR-0003p'", got.URL.Query().Get("$filter"))
	require.Equal(t, "Bearer fake-token", got.Header.Get("Authorization"))

	t.Run("error response", func(t *testing.T) {
		rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
			return jsonResp(req, http.StatusForbidden, `{"error":{"code":"AuthorizationFailed","message":"nope"}}`), nil
		})
		client, err := armcommerce.NewRateCardClient("sub-1", fakeCredential{}, fakeARMOptions(azcloud.AzurePublic, rt))
		require.NoError(t, err)
		_, err = getRateCardMeters(context.Background(), client, "f")
		var respErr *azcore.ResponseError
		require.ErrorAs(t, err, &respErr)
		require.Equal(t, http.StatusForbidden, respErr.StatusCode)
	})
}

func newTestRegionClients(t *testing.T, rt fakeTransport) (*armsubscriptions.Client, *armresources.ProvidersClient) {
	t.Helper()
	opts := fakeARMOptions(azcloud.AzurePublic, rt)
	sClient, err := armsubscriptions.NewClient(fakeCredential{}, opts)
	require.NoError(t, err)
	pClient, err := armresources.NewProvidersClient("sub-1", fakeCredential{}, opts)
	require.NoError(t, err)
	return sClient, pClient
}

func TestGetRegions(t *testing.T) {
	const locations = `{"value":[
		{"name":"eastus","displayName":"East US"},
		{"name":"westeurope","displayName":"West Europe"},
		{"name":"norwayeast","displayName":"Norway East"},
		{"displayName":"No Name"},
		null]}`
	const compute = `{"namespace":"Microsoft.Compute","resourceTypes":[
		{"resourceType":"disks","locations":["Norway East"]},
		{"resourceType":"locations/vmSizes","locations":["East US","West Europe","Unknown Place"]}]}`
	const aks = `{"namespace":"Microsoft.ContainerService","resourceTypes":[
		{"resourceType":"managedClusters","locations":["East US"]}]}`

	var namespaces []string
	rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
		switch {
		case strings.HasSuffix(req.URL.Path, "/locations"):
			return jsonResp(req, http.StatusOK, locations), nil
		case strings.HasSuffix(req.URL.Path, "/providers/Microsoft.Compute"):
			namespaces = append(namespaces, "Microsoft.Compute")
			return jsonResp(req, http.StatusOK, compute), nil
		case strings.HasSuffix(req.URL.Path, "/providers/Microsoft.ContainerService"):
			namespaces = append(namespaces, "Microsoft.ContainerService")
			return jsonResp(req, http.StatusOK, aks), nil
		}
		return jsonResp(req, http.StatusNotFound, `{"error":{"code":"NotFound","message":"x"}}`), nil
	})
	sClient, pClient := newTestRegionClients(t, rt)

	regions, err := getRegions(context.Background(), "compute", sClient, pClient, "sub-1")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"eastus": "East US", "westeurope": "West Europe"}, regions)

	regions, err = getRegions(context.Background(), "aks", sClient, pClient, "sub-1")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"eastus": "East US"}, regions)
	require.Equal(t, []string{"Microsoft.Compute", "Microsoft.ContainerService"}, namespaces)

	t.Run("locations error", func(t *testing.T) {
		sClient, pClient := newTestRegionClients(t, func(req *http.Request) (*http.Response, error) {
			return jsonResp(req, http.StatusUnauthorized, `{"error":{"code":"InvalidAuthenticationToken","message":"bad"}}`), nil
		})
		_, err := getRegions(context.Background(), "compute", sClient, pClient, "sub-1")
		require.Error(t, err)
	})

	t.Run("provider error", func(t *testing.T) {
		sClient, pClient := newTestRegionClients(t, func(req *http.Request) (*http.Response, error) {
			if strings.HasSuffix(req.URL.Path, "/locations") {
				return jsonResp(req, http.StatusOK, locations), nil
			}
			return jsonResp(req, http.StatusInternalServerError, `{"error":{"code":"Oops","message":"x"}}`), nil
		})
		_, err := getRegions(context.Background(), "compute", sClient, pClient, "sub-1")
		require.Error(t, err)
	})
}

func TestListDisks(t *testing.T) {
	pages := map[string]string{
		"": `{"value":[
			{"name":"d1","location":"eastus","properties":{"diskState":"Unattached","diskSizeGB":10}},
			null],
			"nextLink":"https://management.azure.com/subscriptions/sub-1/providers/Microsoft.Compute/disks?page=2"}`,
		"2": `{"value":[{"name":"d2","location":"eastus","properties":{"diskState":"Attached","diskSizeGB":20}}]}`,
	}
	rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
		return jsonResp(req, http.StatusOK, pages[req.URL.Query().Get("page")]), nil
	})
	client, err := armcompute.NewDisksClient("sub-1", fakeCredential{}, fakeARMOptions(azcloud.AzurePublic, rt))
	require.NoError(t, err)

	disks, err := listDisks(context.Background(), client)
	require.NoError(t, err)
	require.Len(t, disks, 2)
	require.Equal(t, "d1", *disks[0].Name)
	require.Equal(t, "d2", *disks[1].Name)

	az := &Azure{}
	require.True(t, az.isDiskOrphaned(disks[0]))
	require.False(t, az.isDiskOrphaned(disks[1]))

	t.Run("error", func(t *testing.T) {
		rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
			return jsonResp(req, http.StatusForbidden, `{"error":{"code":"AuthorizationFailed","message":"x"}}`), nil
		})
		client, err := armcompute.NewDisksClient("sub-1", fakeCredential{}, fakeARMOptions(azcloud.AzurePublic, rt))
		require.NoError(t, err)
		_, err = listDisks(context.Background(), client)
		require.ErrorContains(t, err, "error getting disks")
	})
}

func TestIsDiskOrphaned(t *testing.T) {
	az := &Azure{}
	state := func(s armcompute.DiskState) *armcompute.Disk {
		return &armcompute.Disk{Properties: &armcompute.DiskProperties{DiskState: &s}}
	}
	require.True(t, az.isDiskOrphaned(state(armcompute.DiskStateUnattached)))
	require.True(t, az.isDiskOrphaned(state(armcompute.DiskStateReserved)))
	require.False(t, az.isDiskOrphaned(state(armcompute.DiskStateAttached)))
	require.False(t, az.isDiskOrphaned(&armcompute.Disk{}))
	require.False(t, az.isDiskOrphaned(&armcompute.Disk{Properties: &armcompute.DiskProperties{}}))
	require.False(t, az.isDiskOrphaned(nil))
}

func TestFindCostForDisk_NilSKUName(t *testing.T) {
	az := &Azure{}
	var size int32 = 1
	_, err := az.findCostForDisk(&armcompute.Disk{
		SKU:        &armcompute.DiskSKU{},
		Properties: &armcompute.DiskProperties{DiskSizeGB: &size},
	})
	require.ErrorContains(t, err, "disk sku is nil")
}

func TestConvertMeterToPricings_MissingFields(t *testing.T) {
	name := "x"
	_, err := convertMeterToPricings(MeterInfo{MeterName: &name}, nil, "0.3")
	require.ErrorContains(t, err, "missing")
}

func TestDownloadPricingData_ErrorDoesNotLeakSecret(t *testing.T) {
	const secret = "fake-client-secret-0123456789"
	az := &Azure{
		Config: &azureMockConfig{customPricing: &models.CustomPricing{
			AzureSubscriptionID: "sub-1",
			AzureClientID:       "client-id",
			AzureClientSecret:   secret,
			AzureTenantID:       "not a valid tenant!",
		}},
	}
	err := az.DownloadPricingData()
	require.Error(t, err)
	require.NotContains(t, err.Error(), secret)
	require.NotContains(t, az.rateCardPricingError.Error(), secret)
}

func TestSanitizedARMErrorHidesSecrets(t *testing.T) {
	const secret = "fake-client-secret-0123456789"
	rt := fakeTransport(func(req *http.Request) (*http.Response, error) {
		return jsonResp(req, http.StatusUnauthorized,
			`{"error":{"code":"InvalidAuth","message":"bad client_secret `+secret+` Authorization: Bearer eyJhbGciOi.eyJzdWIiOi.c2ln"}}`), nil
	})
	client, err := armcommerce.NewRateCardClient("sub-1", fakeCredential{}, fakeARMOptions(azcloud.AzurePublic, rt))
	require.NoError(t, err)
	_, err = getRateCardMeters(context.Background(), client, "f")
	require.Error(t, err)
	require.Contains(t, err.Error(), secret, "precondition: the raw SDK error carries the secret")

	safe := sanitizeError(err, secret)
	require.NotContains(t, safe.Error(), secret)
	require.NotContains(t, safe.Error(), "eyJhbGciOi")
	var respErr *azcore.ResponseError
	require.True(t, errors.As(safe, &respErr), "sanitized error still unwraps to the SDK error")
}

func TestBuildAzureRetailPricesURLEscapesInjection(t *testing.T) {
	got := buildAzureRetailPricesURL("eastus' or 1 eq 1 or 'a' eq 'a", "Standard_D2s_v3' or armSkuName ne '", "USD&$top=5")
	u, err := url.Parse(got)
	require.NoError(t, err)
	filter := u.Query().Get("$filter")
	require.Contains(t, filter, "armRegionName eq 'eastus'' or 1 eq 1 or ''a'' eq ''a'")
	require.Contains(t, filter, "armSkuName eq 'Standard_D2s_v3'' or armSkuName ne '''")
	require.Empty(t, u.Query().Get("$top"), "currency code must not add query parameters")
}

func TestODataQuote(t *testing.T) {
	require.Equal(t, "plain", odataQuote("plain"))
	require.Equal(t, "it''s", odataQuote("it's"))
}

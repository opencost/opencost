package gcp

import (
	"bytes"
	"os"
	"strconv"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
)

// test/disk_skus.json holds real us-east4 Cloud Billing Catalog SKUs: the capacity SKU of every
// supported disk type, followed by look-alikes that must not be priced as disk capacity
// (Confidential Mode, Extreme PD IOPS, storage pools, snapshots, async replication). Each
// look-alike comes after the SKU it resembles, so a match would overwrite the correct price.
// Extreme PD IOPS is priced, but per IOPS under its own key.
func TestParsePage_DiskCapacitySKUs(t *testing.T) {
	// Monthly list prices per GiB in us-east4, from the fixture.
	expectedMonthly := map[string]float64{
		"us-east4,pdstandard":          0.044,
		"us-east4,pdstandard,regional": 0.088,
		"us-east4,pdbalanced":          0.110,
		"us-east4,pdbalanced,regional": 0.220,
		"us-east4,ssd":                 0.187,
		"us-east4,ssd,regional":        0.374,
		"us-east4,pdextreme":           0.138,
		"us-east4,hyperdiskbalanced":   0.080,
		"us-east4,hyperdiskbalancedha": 0.160,
		"us-east4,hyperdiskextreme":    0.125,
		"us-east4,hyperdiskml":         0.080,
		"us-east4,hyperdiskthroughput": 0.005,
		"us-east4,pdextreme,iops":      0.072,
	}

	pvKeys := map[string]models.PVKey{}
	for k := range expectedMonthly {
		if k != "us-east4,pdextreme,iops" {
			pvKeys[k] = &pvKey{}
		}
	}
	// A requested key in a region the fixture has no SKUs for must stay unpriced.
	pvKeys["us-central1,pdbalanced"] = &pvKey{}

	fileBytes, err := os.ReadFile("./test/disk_skus.json")
	require.NoError(t, err)

	gcp := &GCP{}
	prices, _, err := gcp.parsePage(bytes.NewReader(fileBytes), map[string]models.Key{}, pvKeys)
	require.NoError(t, err)

	assert.Len(t, prices, len(expectedMonthly), "only the requested us-east4 keys should be priced")
	for key, monthly := range expectedMonthly {
		pricing, ok := prices[key]
		if !assert.True(t, ok, "no price for %s", key) {
			continue
		}
		require.NotNil(t, pricing.PV, key)
		hourly, err := strconv.ParseFloat(pricing.PV.Cost, 64)
		require.NoError(t, err, key)
		assert.InDelta(t, monthly/730, hourly, 1e-12, key)
	}
	assert.NotContains(t, prices, "us-central1,pdbalanced")
}

func TestPVKeyFeatures(t *testing.T) {
	testCases := map[string]struct {
		params map[string]string
		labels map[string]string
		exp    string
	}{
		"pd-standard":          {params: map[string]string{"type": "pd-standard"}, exp: "us-east4,pdstandard"},
		"pd-balanced":          {params: map[string]string{"type": "pd-balanced"}, exp: "us-east4,pdbalanced"},
		"pd-ssd":               {params: map[string]string{"type": "pd-ssd"}, exp: "us-east4,ssd"},
		"pd-extreme":           {params: map[string]string{"type": "pd-extreme"}, exp: "us-east4,pdextreme"},
		"hyperdisk-balanced":   {params: map[string]string{"type": "hyperdisk-balanced"}, exp: "us-east4,hyperdiskbalanced"},
		"hyperdisk-throughput": {params: map[string]string{"type": "hyperdisk-throughput"}, exp: "us-east4,hyperdiskthroughput"},
		"regional pd-balanced": {
			params: map[string]string{"type": "pd-balanced", "replication-type": "regional-pd"},
			exp:    "us-east4,pdbalanced,regional",
		},
		"regional pd-ssd": {
			params: map[string]string{"type": "pd-ssd", "replication-type": "regional-pd"},
			exp:    "us-east4,ssd,regional",
		},
		"replication-type none": {
			params: map[string]string{"type": "pd-balanced", "replication-type": "none"},
			exp:    "us-east4,pdbalanced",
		},
		// High-availability Hyperdisk is regional by definition and has a single SKU.
		"hyperdisk-balanced-high-availability": {
			params: map[string]string{"type": "hyperdisk-balanced-high-availability", "replication-type": "regional-pd"},
			exp:    "us-east4,hyperdiskbalancedha",
		},
		"region from PV label wins over default": {
			params: map[string]string{"type": "pd-balanced"},
			labels: map[string]string{"topology.kubernetes.io/region": "us-west4"},
			exp:    "us-west4,pdbalanced",
		},
		"unknown type passes through": {
			params: map[string]string{"type": "some-future-disk", "replication-type": "regional-pd"},
			exp:    "us-east4,some-future-disk,regional",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			key := &pvKey{StorageClassParameters: tc.params, Labels: tc.labels, DefaultRegion: "us-east4"}
			assert.Equal(t, tc.exp, key.Features())
		})
	}
}

func TestDiskKeyTokenFromSKU(t *testing.T) {
	testCases := map[string]struct {
		desc string
		exp  string
		ok   bool
	}{
		"global SKU without location":   {desc: "Balanced PD Capacity", exp: "pdbalanced", ok: true},
		"location suffix":               {desc: "Balanced PD Capacity in Las Vegas", exp: "pdbalanced", ok: true},
		"regional":                      {desc: "Regional SSD backed PD Capacity in Virginia", exp: "ssd,regional", ok: true},
		"malformed catalog description": {desc: "Regional Balanced PD Capacity in %!(NOVERB)%!(EXTRA string=Doha)", exp: "pdbalanced,regional", ok: true},
		"HA is not plain balanced":      {desc: "Hyperdisk Balanced High Availability Capacity in Virginia", exp: "hyperdiskbalancedha", ok: true},
		"confidential mode":             {desc: "Hyperdisk Balanced Capacity Confidential Mode in Northern Virginia"},
		"IOPS is not capacity":          {desc: "Extreme PD IOPS in Virginia"},
		"storage pools":                 {desc: "Hyperdisk Balanced Storage Pools Standard Capacity - Virginia"},
		"snapshot":                      {desc: "Storage PD Snapshot in Virginia"},
		"no regional extreme":           {desc: "Regional Extreme PD Capacity in Virginia"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			token, ok := diskKeyTokenFromSKU(tc.desc)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.exp, token)
		})
	}
}

func TestSkuHourlyPricePerGiB(t *testing.T) {
	sku := func(units string, nanos float64) *GCPPricing {
		return &GCPPricing{PricingInfo: []*PricingInfo{{PricingExpression: &PricingExpression{
			TieredRates: []*TieredRates{{UnitPrice: &UnitPriceInfo{Units: units, Nanos: nanos}}},
		}}}}
	}

	price, ok := skuHourlyPricePerGiB(sku("", 110000000))
	assert.True(t, ok)
	assert.InDelta(t, 0.110/730, price, 1e-12)

	// Whole dollars are in Units, not Nanos.
	price, ok = skuHourlyPricePerGiB(sku("1", 250000000))
	assert.True(t, ok)
	assert.InDelta(t, 1.25/730, price, 1e-12)

	_, ok = skuHourlyPricePerGiB(&GCPPricing{})
	assert.False(t, ok)
	_, ok = skuHourlyPricePerGiB(sku("not-a-number", 0))
	assert.False(t, ok)
}

func TestGCP_pvPricingKeys(t *testing.T) {
	gcp := &GCP{Clientset: &clustercache.MockClusterCache{
		StorageClasses: []*clustercache.StorageClass{{
			Name:        "standard-rwo",
			Annotations: map[string]string{"storageclass.kubernetes.io/is-default-class": "true"},
			Parameters:  map[string]string{"type": "pd-balanced"},
		}},
		PersistentVolumes: []*clustercache.PersistentVolume{
			{
				Name: "pv-default-region",
				Spec: v1.PersistentVolumeSpec{
					StorageClassName:       "standard-rwo",
					PersistentVolumeSource: v1.PersistentVolumeSource{GCEPersistentDisk: &v1.GCEPersistentDiskVolumeSource{PDName: "disk-1"}},
				},
			},
			{
				// A PV in a region with no nodes is still priced from its own label.
				Name:   "pv-labeled-region",
				Labels: map[string]string{"topology.kubernetes.io/region": "europe-west1"},
				Spec:   v1.PersistentVolumeSpec{StorageClassName: "standard-rwo"},
			},
		},
	}}

	keys := gcp.pvPricingKeys(map[string]struct{}{"us-east4": {}, "us-west4": {}}, "us-east4")

	// Every supported type in every node region: 3 types zonal + regional, 6 zonal only.
	for _, region := range []string{"us-east4", "us-west4"} {
		for _, token := range []string{
			"pdstandard", "pdstandard,regional", "pdbalanced", "pdbalanced,regional", "ssd", "ssd,regional",
			"pdextreme", "hyperdiskbalanced", "hyperdiskbalancedha", "hyperdiskextreme", "hyperdiskml", "hyperdiskthroughput",
		} {
			assert.Contains(t, keys, region+","+token)
		}
	}
	assert.Contains(t, keys, "europe-west1,pdbalanced")
	assert.Len(t, keys, 2*12+1)

	// The key of an existing PV is kept rather than replaced by a synthetic one.
	assert.Equal(t, "disk-1", keys["us-east4,pdbalanced"].ID())
}

// A PV whose disk type didn't exist in the cluster at download time is still priced
// from the billing catalog, not with the default storage price.
func TestGCP_PVPricing_DiskTypeAddedAfterDownload(t *testing.T) {
	gcp := &GCP{Clientset: &clustercache.MockClusterCache{}} // no PVs at download time

	fileBytes, err := os.ReadFile("./test/disk_skus.json")
	require.NoError(t, err)
	pricing, _, err := gcp.parsePage(bytes.NewReader(fileBytes), map[string]models.Key{},
		gcp.pvPricingKeys(map[string]struct{}{"us-east4": {}}, "us-east4"))
	require.NoError(t, err)
	gcp.Pricing = pricing

	newPV := &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{StorageClassName: "premium-rwo"}}
	pv, err := gcp.PVPricing(gcp.GetPVKey(newPV, map[string]string{"type": "pd-ssd"}, "us-east4"))
	require.NoError(t, err)
	require.NotNil(t, pv)
	hourly, err := strconv.ParseFloat(pv.Cost, 64)
	require.NoError(t, err)
	assert.InDelta(t, 0.187/730, hourly, 1e-12)
}

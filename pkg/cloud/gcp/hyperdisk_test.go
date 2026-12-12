package gcp

import (
	"maps"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
)

// Every Hyperdisk and Extreme PD SKU the live catalog publishes for us-west1,
// including the replication, Confidential Mode, Storage Pool and snapshot
// variants that must not be read as a disk's price.
func liveHyperdiskPricing(t *testing.T) map[string]*GCPPricing {
	t.Helper()

	file, err := os.Open("./test/hyperdisk_skus.json")
	require.NoError(t, err)
	defer file.Close()

	pvKeys := map[string]models.PVKey{}
	for _, dt := range gcpDiskTypes {
		pvKeys["us-west1,"+dt.keyToken] = &pvKey{}
	}
	prices, _, err := (&GCP{}).parsePage(file, map[string]models.Key{}, pvKeys)
	require.NoError(t, err)
	return prices
}

func TestGCP_parsePage_LiveHyperdiskCatalog(t *testing.T) {
	prices := liveHyperdiskPricing(t)

	monthly := map[string]float64{
		"us-west1,hyperdiskbalanced":              0.08,
		"us-west1,hyperdiskbalanced,iops":         0.005,
		"us-west1,hyperdiskbalanced,throughput":   0.04,
		"us-west1,hyperdiskbalancedha":            0.16,
		"us-west1,hyperdiskbalancedha,iops":       0.01,
		"us-west1,hyperdiskbalancedha,throughput": 0.08,
		"us-west1,hyperdiskextreme":               0.125,
		"us-west1,hyperdiskextreme,iops":          0.032,
		"us-west1,hyperdiskthroughput":            0.005,
		"us-west1,hyperdiskthroughput,throughput": 0.25,
		"us-west1,hyperdiskml":                    0.08,
		"us-west1,hyperdiskml,throughput":         0.12,
		"us-west1,pdextreme":                      0.125,
		"us-west1,pdextreme,iops":                 0.065,
	}

	assert.ElementsMatch(t, slices.Collect(maps.Keys(monthly)), slices.Collect(maps.Keys(prices)))
	for key, want := range monthly {
		pricing, ok := prices[key]
		if !assert.True(t, ok, "missing pricing key %s", key) {
			continue
		}
		cost, err := strconv.ParseFloat(pricing.PV.Cost, 64)
		require.NoError(t, err)
		assert.InDelta(t, want/timeutil.HoursPerMonth, cost, 1e-12, "key %s", key)
	}
}

func TestGCP_PVPricing_HyperdiskFamilies(t *testing.T) {
	tests := []struct {
		name        string
		parameters  map[string]string
		sizeGiB     float64
		live        *diskperf.Performance
		monthlyCost float64
	}{
		{
			name:        "hyperdisk-extreme bills every provisioned IOPS",
			parameters:  map[string]string{"type": "hyperdisk-extreme", provisionedIOPSParam: "50000"},
			sizeGiB:     1000,
			monthlyCost: 1000*0.125 + 50000*0.032,
		},
		{
			name:        "hyperdisk-throughput bills every provisioned MiBps",
			parameters:  map[string]string{"type": "hyperdisk-throughput", provisionedThroughputParam: "200Mi"},
			sizeGiB:     2048,
			monthlyCost: 2048*0.005 + 200*0.25,
		},
		{
			name:        "hyperdisk-ml bills every provisioned MiBps",
			parameters:  map[string]string{"type": "hyperdisk-ml", provisionedThroughputParam: "2000Mi"},
			sizeGiB:     1024,
			monthlyCost: 1024*0.08 + 2000*0.12,
		},
		{
			name:        "hyperdisk-ml prices the live disk over the storage class",
			parameters:  map[string]string{"type": "hyperdisk-ml", provisionedThroughputParam: "2000Mi"},
			sizeGiB:     1024,
			live:        &diskperf.Performance{ThroughputMiBps: 4000},
			monthlyCost: 1024*0.08 + 4000*0.12,
		},
		{
			name:        "pd-extreme bills every provisioned IOPS",
			parameters:  map[string]string{"type": "pd-extreme", provisionedIOPSParam: "10000"},
			sizeGiB:     1000,
			monthlyCost: 1000*0.125 + 10000*0.065,
		},
		{
			name: "high availability is regional by type and bills above the balanced baseline",
			parameters: map[string]string{
				"type":                     "hyperdisk-balanced-high-availability",
				"replication-type":         "regional-pd",
				provisionedIOPSParam:       "10000",
				provisionedThroughputParam: "300Mi",
			},
			sizeGiB:     500,
			monthlyCost: 500*0.16 + 7000*0.01 + 160*0.08,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const diskID = "zones/us-west1-a/pvc-1"

			gcp := &GCP{Pricing: liveHyperdiskPricing(t)}
			if tt.live != nil {
				seedDiskPerformance(t, gcp, map[string]diskperf.Performance{diskID: *tt.live})
			} else {
				seedDiskPerformance(t, gcp, map[string]diskperf.Performance{})
			}

			pv, err := gcp.PVPricing(&pvKey{
				ProviderID:             "pvc-1",
				StorageClass:           "sc",
				StorageClassParameters: tt.parameters,
				DefaultRegion:          "us-west1",
				SizeGiB:                tt.sizeGiB,
				diskID:                 diskID,
			})
			require.NoError(t, err)

			rate, err := strconv.ParseFloat(pv.Cost, 64)
			require.NoError(t, err)
			assert.InDelta(t, tt.monthlyCost, rate*tt.sizeGiB*timeutil.HoursPerMonth, 1e-6)
		})
	}
}

func TestGCP_findCostForDisk_HyperdiskFamilies(t *testing.T) {
	tests := []struct {
		diskType    string
		region      bool
		sizeGb      int64
		iops        int64
		throughput  int64
		monthlyCost float64
	}{
		{diskType: "hyperdisk-extreme", sizeGb: 1000, iops: 50000, monthlyCost: 1000*0.125 + 50000*0.032},
		{diskType: "hyperdisk-throughput", sizeGb: 2048, throughput: 200, monthlyCost: 2048*0.005 + 200*0.25},
		{diskType: "hyperdisk-ml", sizeGb: 1024, throughput: 2000, monthlyCost: 1024*0.08 + 2000*0.12},
		{diskType: "pd-extreme", sizeGb: 1000, iops: 10000, monthlyCost: 1000*0.125 + 10000*0.065},
		{diskType: "hyperdisk-balanced-high-availability", region: true, sizeGb: 500, iops: 10000, throughput: 300, monthlyCost: 500*0.16 + 7000*0.01 + 160*0.08},
	}

	for _, tt := range tests {
		t.Run(tt.diskType, func(t *testing.T) {
			gcp := &GCP{Pricing: liveHyperdiskPricing(t)}

			disk := &compute.Disk{
				Name:                  "orphan",
				Type:                  "projects/p/zones/us-west1-a/diskTypes/" + tt.diskType,
				Zone:                  "projects/p/zones/us-west1-a",
				SizeGb:                tt.sizeGb,
				ProvisionedIops:       tt.iops,
				ProvisionedThroughput: tt.throughput,
			}
			if tt.region {
				disk.Zone = ""
				disk.Region = "projects/p/regions/us-west1"
			}

			cost, err := gcp.findCostForDisk(disk)
			require.NoError(t, err)
			assert.InDelta(t, tt.monthlyCost, *cost, 1e-6)
		})
	}
}

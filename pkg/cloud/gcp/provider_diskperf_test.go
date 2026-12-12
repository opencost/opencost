package gcp

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	v1 "k8s.io/api/core/v1"
)

func TestGCP_findCostForDisk_FromBillingAPI(t *testing.T) {
	gcp := &GCP{
		Pricing: map[string]*GCPPricing{
			"us-central1,hyperdiskbalanced":        {PV: &models.PV{Cost: "0.000136986301369863"}},
			"us-central1,ssd,regional":             {PV: &models.PV{Cost: "0.0004"}},
			"us-central1,hyperdiskbalancedunparse": {PV: &models.PV{Cost: "not-a-number"}},
		},
	}

	tests := []struct {
		name     string
		disk     *compute.Disk
		expected float64
	}{
		{
			name: "zonal hyperdisk priced from the capacity SKU",
			disk: &compute.Disk{
				Name:   "hd-1",
				Type:   "https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a/diskTypes/hyperdisk-balanced",
				Zone:   "https://www.googleapis.com/compute/v1/projects/p/zones/us-central1-a",
				SizeGb: 100,
			},
			expected: 0.000136986301369863 * timeutil.HoursPerMonth * 100,
		},
		{
			name: "regional disk uses the regional key",
			disk: &compute.Disk{
				Name:   "rpd-1",
				Type:   "https://www.googleapis.com/compute/v1/projects/p/regions/us-central1/diskTypes/pd-ssd",
				Region: "https://www.googleapis.com/compute/v1/projects/p/regions/us-central1",
				SizeGb: 10,
			},
			expected: 0.0004 * timeutil.HoursPerMonth * 10,
		},
		{
			name: "unpriced hyperdisk falls back to the list price",
			disk: &compute.Disk{
				Name:   "hd-2",
				Type:   "https://www.googleapis.com/compute/v1/projects/p/zones/europe-west1-b/diskTypes/hyperdisk-throughput",
				Zone:   "https://www.googleapis.com/compute/v1/projects/p/zones/europe-west1-b",
				SizeGb: 20,
			},
			expected: GCPMonthlyBasicDiskCost * 20,
		},
		{
			name: "unparseable cost falls back to the list price",
			disk: &compute.Disk{
				Name:   "hd-3",
				Type:   "hyperdisk-balanced-unparse",
				Zone:   "us-central1-a",
				SizeGb: 5,
			},
			expected: GCPMonthlyBasicDiskCost * 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cost, err := gcp.findCostForDisk(tt.disk)
			assert.NoError(t, err)
			assert.NotNil(t, cost)
			assert.InDelta(t, tt.expected, *cost, 1e-9)
		})
	}
}

func TestGCP_GetPVKey_CSI(t *testing.T) {
	gcp := &GCP{}

	pv := &clustercache.PersistentVolume{
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{
					Driver:       "pd.csi.storage.gke.io",
					VolumeHandle: "projects/my-project/zones/us-central1-a/disks/pvc-abc123",
				},
			},
			StorageClassName: "hyperdisk-balanced-sc",
		},
	}

	key := gcp.GetPVKey(pv, map[string]string{"type": "hyperdisk-balanced"}, "us-central1")
	assert.Equal(t, "pvc-abc123", key.ID())
	assert.Equal(t, "us-central1,hyperdiskbalanced", key.Features())
}

func usWest1HyperdiskPricing() map[string]*GCPPricing {
	rate := func(monthly float64) *GCPPricing {
		return &GCPPricing{PV: &models.PV{
			Cost: strconv.FormatFloat(monthly/timeutil.HoursPerMonth, 'f', -1, 64),
		}}
	}
	return map[string]*GCPPricing{
		"us-west1,hyperdiskbalanced":            rate(0.08),
		"us-west1,hyperdiskbalanced,iops":       rate(0.005),
		"us-west1,hyperdiskbalanced,throughput": rate(0.04),
		"us-west1,ssd":                          rate(0.17),
	}
}

func TestGCP_PVPricing_ProvisionedPerformance(t *testing.T) {
	// hd-high-ext4 as deployed: hyperdisk-balanced, 40k IOPS, 2400 MiB/s.
	highPerformance := map[string]string{
		"type":                     "hyperdisk-balanced",
		provisionedIOPSParam:       "40000",
		provisionedThroughputParam: "2400Mi",
	}

	tests := []struct {
		name        string
		parameters  map[string]string
		sizeGiB     float64
		diskPerf    map[string]diskperf.Performance
		monthlyCost float64 // whole-disk $/month
	}{
		{
			name:       "10TiB hyperdisk bills capacity plus performance above baseline",
			parameters: highPerformance,
			sizeGiB:    10 * 1024,
			// 10240 GiB x $0.08 + (40000-3000) x $0.005 + (2400-140) x $0.04
			monthlyCost: 10240*0.08 + 37000*0.005 + 2260*0.04,
		},
		{
			name:        "a disk provisioned at baseline bills capacity only",
			parameters:  map[string]string{"type": "hyperdisk-balanced", provisionedIOPSParam: "3000", provisionedThroughputParam: "140Mi"},
			sizeGiB:     100,
			monthlyCost: 100 * 0.08,
		},
		{
			name:        "pd-ssd has no provisioned performance",
			parameters:  map[string]string{"type": "pd-ssd"},
			sizeGiB:     500,
			monthlyCost: 500 * 0.17,
		},
		{
			name:       "live disk values win over the storage class",
			parameters: highPerformance,
			sizeGiB:    10 * 1024,
			// Retuned after creation.
			diskPerf:    map[string]diskperf.Performance{"zones/us-west1-a/pvc-retuned": {IOPS: 5000, ThroughputMiBps: 200}},
			monthlyCost: 10240*0.08 + 2000*0.005 + 60*0.04,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gcp := &GCP{Pricing: usWest1HyperdiskPricing()}
			seedDiskPerformance(t, gcp, tt.diskPerf)

			key := &pvKey{
				ProviderID:             "pvc-retuned",
				StorageClass:           "sc",
				StorageClassParameters: tt.parameters,
				DefaultRegion:          "us-west1",
				SizeGiB:                tt.sizeGiB,
				diskID:                 "zones/us-west1-a/pvc-retuned",
			}

			pv, err := gcp.PVPricing(key)
			assert.NoError(t, err)

			rate, err := strconv.ParseFloat(pv.Cost, 64)
			assert.NoError(t, err)

			// Downstream cost is rate x GiB x hours, so that product must
			// reproduce the disk's true monthly cost.
			got := rate * tt.sizeGiB * timeutil.HoursPerMonth
			assert.InDelta(t, tt.monthlyCost, got, 1e-6)
		})
	}
}

type storagePriceConfig struct {
	mockConfig
	storage string
}

func (c *storagePriceConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return &models.CustomPricing{Storage: c.storage}, nil
}

func TestGCP_PVPricing_PerformanceWithoutCapacitySKU(t *testing.T) {
	const sizeGiB = 10 * 1024.0
	const storageMonthly = 0.10

	pricing := usWest1HyperdiskPricing()
	delete(pricing, "us-west1,hyperdiskbalanced")
	gcp := &GCP{
		Pricing: pricing,
		Config:  &storagePriceConfig{storage: strconv.FormatFloat(storageMonthly/timeutil.HoursPerMonth, 'f', -1, 64)},
	}

	pv, err := gcp.PVPricing(&pvKey{
		ProviderID: "pvc-1",
		StorageClassParameters: map[string]string{
			"type":                     "hyperdisk-balanced",
			provisionedIOPSParam:       "40000",
			provisionedThroughputParam: "2400Mi",
		},
		DefaultRegion: "us-west1",
		SizeGiB:       sizeGiB,
		diskID:        "zones/us-west1-a/pvc-1",
	})
	require.NoError(t, err)

	rate, err := strconv.ParseFloat(pv.Cost, 64)
	require.NoError(t, err)
	assert.InDelta(t, sizeGiB*storageMonthly+37000*0.005+2260*0.04, rate*sizeGiB*timeutil.HoursPerMonth, 1e-6)
}

func TestGCP_PVPricing_ZeroSize(t *testing.T) {
	gcp := &GCP{Pricing: usWest1HyperdiskPricing()}

	key := &pvKey{
		StorageClass: "sc",
		StorageClassParameters: map[string]string{
			"type":                     "hyperdisk-balanced",
			provisionedIOPSParam:       "40000",
			provisionedThroughputParam: "2400Mi",
		},
		DefaultRegion: "us-west1",
		SizeGiB:       0,
	}

	pv, err := gcp.PVPricing(key)
	assert.NoError(t, err)
	rate, err := strconv.ParseFloat(pv.Cost, 64)
	assert.NoError(t, err)
	assert.InDelta(t, 0.08/timeutil.HoursPerMonth, rate, 1e-12)
}

func TestGCP_parseProvisionedPerformance(t *testing.T) {
	key := &pvKey{StorageClassParameters: map[string]string{
		provisionedIOPSParam:       "40000",
		provisionedThroughputParam: "2400Mi",
	}}

	performance := parseProvisionedPerformance(key.StorageClassParameters, "test")
	assert.Equal(t, 40000.0, performance.IOPS)
	assert.Equal(t, 2400.0, performance.ThroughputMiBps, "Mi quantity should convert to MiBps")

	// Unparseable values must not be read as zero-cost silently, but also must
	// not break pricing.
	bad := &pvKey{StorageClassParameters: map[string]string{
		provisionedIOPSParam:       "lots",
		provisionedThroughputParam: "heaps",
	}}
	assert.Equal(t, diskperf.Performance{}, parseProvisionedPerformance(bad.StorageClassParameters, "test"))
}

func TestGCP_findCostForDisk_IncludesProvisionedPerformance(t *testing.T) {
	gcp := &GCP{Pricing: usWest1HyperdiskPricing()}

	const sizeGb, iops, throughput = 1000, 10000, 500

	disk := &compute.Disk{
		Name:                  "orphan",
		Type:                  "projects/p/zones/us-west1-a/diskTypes/hyperdisk-balanced",
		Zone:                  "projects/p/zones/us-west1-a",
		SizeGb:                sizeGb,
		ProvisionedIops:       iops,
		ProvisionedThroughput: throughput,
	}

	cost, err := gcp.findCostForDisk(disk)
	require.NoError(t, err)
	require.NotNil(t, cost)

	// Monthly rates as usWest1HyperdiskPricing publishes them.
	const capacityPerGiB, perIOPS, perMiBps = 0.08, 0.005, 0.04
	capacity := sizeGb * capacityPerGiB
	dt, _ := gcpDiskTypeFor("hyperdisk-balanced")
	baseline := dt.baseline
	performance := (iops-baseline.IOPS)*perIOPS + (throughput-baseline.ThroughputMiBps)*perMiBps

	assert.InDelta(t, capacity+performance, *cost, 1e-6)
	assert.Greater(t, *cost, capacity, "performance must be billed on top of capacity")
}

func TestGCP_findCostForDisk_BaselinePerformanceCostsNothingExtra(t *testing.T) {
	gcp := &GCP{Pricing: usWest1HyperdiskPricing()}
	dt, _ := gcpDiskTypeFor("hyperdisk-balanced")
	baseline := dt.baseline

	disk := &compute.Disk{
		Name:                  "orphan-baseline",
		Type:                  "projects/p/zones/us-west1-a/diskTypes/hyperdisk-balanced",
		Zone:                  "projects/p/zones/us-west1-a",
		SizeGb:                100,
		ProvisionedIops:       int64(baseline.IOPS),
		ProvisionedThroughput: int64(baseline.ThroughputMiBps),
	}

	cost, err := gcp.findCostForDisk(disk)
	require.NoError(t, err)
	assert.InDelta(t, 100*0.08, *cost, 1e-6)
}

func TestGCP_readDiskPerformance(t *testing.T) {
	ctx := context.Background()

	t.Run("extracts provisioned IOPS and throughput", func(t *testing.T) {
		gcp, _ := gcpFromDiskJSON(t, `{"items":{"zones/us-west1-a":{"disks":[
			{"name":"tuned","sizeGb":"100","provisionedIops":"8000","provisionedThroughput":"300"},
			{"name":"plain","sizeGb":"100"}
		]}}}`)

		got, err := gcp.readDiskPerformance(ctx, []string{"zones/us-west1-a/tuned", "zones/us-west1-a/plain"})
		require.NoError(t, err)
		assert.Equal(t, diskperf.Performance{IOPS: 8000, ThroughputMiBps: 300}, got["zones/us-west1-a/tuned"])

		// A disk provisioning nothing is still listed, so that a volume absent
		// from the map can be told apart from one that owes nothing.
		plain, listed := got["zones/us-west1-a/plain"]
		assert.True(t, listed, "a zero-performance disk must still be recorded as listed")
		assert.True(t, plain.IsZero())
	})

	t.Run("same name in two scopes is kept apart", func(t *testing.T) {
		gcp, _ := gcpFromDiskJSON(t, `{"items":{
			"zones/us-west1-a":{"disks":[{"name":"dup","sizeGb":"100","provisionedIops":"4000"}]},
			"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100","provisionedIops":"9000"}]}
		}}`)

		got, err := gcp.readDiskPerformance(ctx, []string{"zones/us-west1-a/dup", "zones/us-west1-b/dup"})
		require.NoError(t, err)
		assert.Equal(t, 4000.0, got["zones/us-west1-a/dup"].IOPS)
		assert.Equal(t, 9000.0, got["zones/us-west1-b/dup"].IOPS)
	})

	t.Run("a CSI disk is matched in the cluster's project only", func(t *testing.T) {
		gcp, requests := gcpFromDiskJSON(t, `{"items":{"zones/us-west1-a":{"disks":[{"name":"dup","sizeGb":"100","provisionedIops":"4000"}]}}}`)

		got, err := gcp.readDiskPerformance(ctx, []string{
			"projects/test-project/zones/us-west1-a/dup",
			"projects/other-project/zones/us-west1-a/dup",
		})
		require.NoError(t, err)
		assert.Equal(t, map[string]diskperf.Performance{"projects/test-project/zones/us-west1-a/dup": {IOPS: 4000}}, got)
		assert.Equal(t, int64(1), requests.Load())
	})

	t.Run("a same-named disk that was not asked for is left out", func(t *testing.T) {
		gcp, _ := gcpFromDiskJSON(t, `{"items":{
			"zones/us-west1-a":{"disks":[{"name":"dup","sizeGb":"100","provisionedIops":"4000"}]},
			"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100","provisionedIops":"9000"}]}
		}}`)

		got, err := gcp.readDiskPerformance(ctx, []string{"zones/us-west1-a/dup"})
		require.NoError(t, err)
		assert.Equal(t, map[string]diskperf.Performance{"zones/us-west1-a/dup": {IOPS: 4000}}, got)
	})

	// Like DescribeVolumes failing in one region, so the snapshot keeps the
	// last values for the disks it cannot see.
	for name, page := range map[string]string{
		"unreachables": `{"items":{"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100"}]}},"unreachables":["zones/us-west1-a"]}`,
		"an unreachable scope": `{"items":{"zones/us-west1-a":{"warning":{"code":"UNREACHABLE","message":"zone down"}},
			"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100"}]}}}`,
		"a partial success warning": `{"items":{"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100"}]}},
			"warning":{"code":"PARTIAL_SUCCESS","message":"some scopes failed"}}`,
		"a partial success scope": `{"items":{"zones/us-west1-a":{"warning":{"code":"PARTIAL_SUCCESS","message":"some disks failed"}},
			"zones/us-west1-b":{"disks":[{"name":"dup","sizeGb":"100"}]}}}`,
	} {
		t.Run(name+" fails the read", func(t *testing.T) {
			gcp, _ := gcpFromDiskJSON(t, page)
			_, err := gcp.readDiskPerformance(ctx, []string{"zones/us-west1-a/dup"})
			assert.Error(t, err)
		})
	}

	t.Run("a partial success warning on an earlier page still fails the read", func(t *testing.T) {
		gcp, _ := gcpFromDiskJSON(t,
			`{"items":{"zones/us-west1-a":{"disks":[{"name":"a","sizeGb":"100"}]}},"warning":{"code":"PARTIAL_SUCCESS","message":"some scopes failed"},"nextPageToken":"p2"}`,
			`{"items":{"zones/us-west1-b":{"disks":[{"name":"b","sizeGb":"100"}]}}}`)
		_, err := gcp.readDiskPerformance(ctx, []string{"zones/us-west1-a/a"})
		assert.Error(t, err)
	})

	t.Run("listing failure is reported so the snapshot keeps its values", func(t *testing.T) {
		gcp, _ := gcpFromDiskJSON(t, "")
		_, err := gcp.readDiskPerformance(ctx, []string{"any"})
		assert.Error(t, err)
	})
}

func TestGCP_diskID(t *testing.T) {
	csi := func(handle string) *clustercache.PersistentVolume {
		return &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{Driver: "pd.csi.storage.gke.io", VolumeHandle: handle},
		}}}
	}
	inTree := func(zone string) *clustercache.PersistentVolume {
		return &clustercache.PersistentVolume{
			Labels: map[string]string{v1.LabelTopologyZone: zone},
			Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
				GCEPersistentDisk: &v1.GCEPersistentDiskVolumeSource{PDName: "pd-1"},
			}},
		}
	}

	tests := []struct {
		name string
		pv   *clustercache.PersistentVolume
		want string
	}{
		{"zonal CSI", csi("projects/p/zones/us-west1-a/disks/pvc-1"), "projects/p/zones/us-west1-a/pvc-1"},
		{"regional CSI", csi("projects/p/regions/us-west1/disks/pvc-2"), "projects/p/regions/us-west1/pvc-2"},
		{"CSI handle of another driver", csi("modeInstance/us-west1-a/fs/vol1"), ""},
		{"in-tree with its zone label", inTree("us-west1-b"), "zones/us-west1-b/pd-1"},
		{"regional in-tree", inTree("us-west1-a__us-west1-b"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, diskID(tt.pv))
		})
	}
}

func TestGCP_pvKey_RegionFromTheDisksLocation(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		diskID string
		want   string
	}{
		{"zonal disk", nil, "zones/us-west1-a/pvc-1", "us-west1"},
		{"CSI disk", nil, "projects/p/zones/us-west1-a/pvc-1", "us-west1"},
		{"regional disk", nil, "regions/us-west1/pvc-2", "us-west1"},
		{"a region label wins", map[string]string{v1.LabelTopologyRegion: "europe-west4"}, "zones/us-west1-a/pvc-3", "europe-west4"},
		{"no location falls back to the default", nil, "", "us-east1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := &pvKey{Labels: tt.labels, DefaultRegion: "us-east1", diskID: tt.diskID}
			assert.Equal(t, tt.want, key.region())
			assert.True(t, strings.HasPrefix(key.Features(), tt.want+","), "capacity is priced in the same region")
		})
	}
}

func seedDiskPerformance(t *testing.T, gcp *GCP, byName map[string]diskperf.Performance) {
	t.Helper()

	snapshot := diskperf.NewSnapshot(
		"test",
		func() []string {
			if byName == nil {
				return []string{"zones/unread/disk"}
			}
			names := make([]string, 0, len(byName))
			for name := range byName {
				names = append(names, name)
			}
			return names
		},
		func(context.Context, []string) (map[string]diskperf.Performance, error) {
			if byName == nil {
				return nil, fmt.Errorf("no disk listing")
			}
			return byName, nil
		},
		time.Hour,
		time.Second,
	)
	snapshot.Refresh(context.Background())
	gcp.diskPerfOnce.Do(func() { gcp.diskPerfSnapshot = snapshot })
}

func TestGCP_skuHourlyPricePerUnit(t *testing.T) {
	priced := func(unit string) *GCPPricing {
		return &GCPPricing{PricingInfo: []*PricingInfo{{
			PricingExpression: &PricingExpression{
				UsageUnit:   unit,
				TieredRates: []*TieredRates{{UnitPrice: &UnitPriceInfo{Units: "0", Nanos: 100000000}}},
			},
		}}}
	}

	got, ok := skuHourlyPricePerUnit(priced("mo"), performanceUsageUnit)
	assert.True(t, ok)
	assert.InDelta(t, 0.1/timeutil.HoursPerMonth, got, 1e-12)

	// An hourly unit would come out 730x low, and an absent one says nothing.
	for _, unit := range []string{"h", "GiBy.mo", ""} {
		_, ok := skuHourlyPricePerUnit(priced(unit), performanceUsageUnit)
		assert.False(t, ok, unit)
	}
}

// gcpFromDiskJSON is gcpFromDiskPages for pages written as JSON; "" is served as an error.
func gcpFromDiskJSON(t *testing.T, pages ...string) (*GCP, *atomic.Int64) {
	t.Helper()
	lists := make([]*compute.DiskAggregatedList, len(pages))
	for i, page := range pages {
		if page == "" {
			continue
		}
		lists[i] = &compute.DiskAggregatedList{}
		require.NoError(t, json.Unmarshal([]byte(page), lists[i]))
	}
	return gcpFromDiskPages(t, lists...)
}

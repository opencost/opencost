package aws

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	awsSDK "github.com/aws/aws-sdk-go-v2/aws"
	ec2Types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
)

// ebsFixturePath holds EBS volume SKUs copied verbatim from the AWS Price
// List bulk offer, alongside the compute and load balancer SKUs the other
// tests in this package use.
const ebsFixturePath = "testdata/pricing-us-east-2.json"

// The region prefixes every usagetype in the fixture, so the pricing keys it
// produces carry it too.
const ebsFixtureRegion = "us-east-2"

// awsFromFixture parses the fixture through the real populatePricing, so these
// tests exercise payloads AWS actually publishes rather than hand-written
// prices.
func awsFromFixture(t *testing.T) *AWS {
	t.Helper()

	fixture, err := os.Open(ebsFixturePath)
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	t.Cleanup(func() { fixture.Close() })

	resp := &http.Response{
		Body: fixture,
		Request: &http.Request{
			URL: &url.URL{Scheme: "https", Host: "test-aws-http-endpoint:443"},
		},
	}

	aws := &AWS{ValidPricingKeys: map[string]bool{}}
	if err := aws.populatePricing(resp, map[string]bool{}); err != nil {
		t.Fatalf("populatePricing: %v", err)
	}
	return aws
}

// performanceCost prices a volume's provisioned performance the way PVPricing
// does, resolving the live type and performance together.
func performanceCost(aws *AWS, key *awsPVKey) float64 {
	volumeType, performance := aws.liveVolume(key)
	return aws.provisionedPerformanceHourlyCost(key, volumeType, performance)
}

// seedVolumePerformance stands in for DescribeVolumes. A nil map fails the
// read, so the snapshot holds nothing.
func seedVolumePerformance(t *testing.T, aws *AWS, byID map[string]ebsVolume) {
	t.Helper()

	snapshot := diskperf.NewSnapshot(
		"test",
		func() []string {
			if byID == nil {
				return []string{"vol-unread"}
			}
			ids := make([]string, 0, len(byID))
			for id := range byID {
				ids = append(ids, id)
			}
			return ids
		},
		func(context.Context, []string) (map[string]ebsVolume, error) {
			if byID == nil {
				return nil, fmt.Errorf("no volume listing")
			}
			return byID, nil
		},
		time.Hour,
		time.Second,
	)
	snapshot.Refresh(context.Background())
	aws.volumePerfOnce.Do(func() { aws.volumePerfSnapshot = snapshot })
}

// monthlyRate returns the per-unit monthly price the parser stored, undoing
// its conversion to hourly.
func monthlyRate(t *testing.T, aws *AWS, usageType string) float64 {
	t.Helper()

	pricing, ok := aws.Pricing[ebsFixtureRegion+","+usageType]
	if !ok {
		t.Fatalf("fixture has no pricing for %s", usageType)
	}

	// The io1 IOPS rate is the one UsageType the parser leaves in CostPerIO,
	// already monthly.
	if pricing.PV.Cost == "" && pricing.PV.CostPerIO != "" {
		rate, err := strconv.ParseFloat(pricing.PV.CostPerIO, 64)
		if err != nil {
			t.Fatalf("parse %s per-IO rate: %v", usageType, err)
		}
		return rate
	}

	rate, err := strconv.ParseFloat(pricing.PV.Cost, 64)
	if err != nil {
		t.Fatalf("parse %s: %v", usageType, err)
	}
	return rate * timeutil.HoursPerMonth
}

// Pins the UsageType names and prices the implementation depends on. If AWS
// renames a usage type or changes a rate, this fails rather than the provider
// silently pricing nothing.
func TestAWS_EBSPricingFixture(t *testing.T) {
	aws := awsFromFixture(t)

	for usageType, want := range map[string]float64{
		"EBS:VolumeUsage.gp3":        0.08,
		"EBS:VolumeP-IOPS.gp3":       0.005,
		"EBS:VolumeP-Throughput.gp3": 40.96, // per GiBps-month, not MiBps
		"EBS:VolumeUsage.io2":        0.125,
		"EBS:VolumeP-IOPS.io2":       0.065,
		"EBS:VolumeP-IOPS.io2.tier2": 0.0455,
		"EBS:VolumeP-IOPS.io2.tier3": 0.03185,
	} {
		assert.InDelta(t, want, monthlyRate(t, aws, usageType), 1e-9, usageType)
	}
}

func TestAWS_PVPricing_ProvisionedPerformance(t *testing.T) {
	aws := awsFromFixture(t)

	gp3Capacity := monthlyRate(t, aws, "EBS:VolumeUsage.gp3")
	gp3IOPS := monthlyRate(t, aws, "EBS:VolumeP-IOPS.gp3")
	gp3Throughput := monthlyRate(t, aws, "EBS:VolumeP-Throughput.gp3")
	io2Capacity := monthlyRate(t, aws, "EBS:VolumeUsage.io2")
	io2Tier1 := monthlyRate(t, aws, "EBS:VolumeP-IOPS.io2")
	io2Tier2 := monthlyRate(t, aws, "EBS:VolumeP-IOPS.io2.tier2")
	io2Tier3 := monthlyRate(t, aws, "EBS:VolumeP-IOPS.io2.tier3")

	tests := []struct {
		name        string
		parameters  map[string]string
		sizeGiB     float64
		monthlyCost float64 // whole-volume $/month
	}{
		{
			// gp3-highperf-* as deployed on prd-awsusw2.
			name:       "gp3 above baseline bills capacity, IOPS and throughput",
			parameters: map[string]string{"type": "gp3", ebsIOPSParam: "6000", ebsThroughputParam: "600"},
			sizeGiB:    4096,
			monthlyCost: 4096*gp3Capacity +
				(6000-3000)*gp3IOPS +
				(600-125)/1024.0*gp3Throughput,
		},
		{
			name:        "gp3 at baseline bills capacity only",
			parameters:  map[string]string{"type": "gp3", ebsIOPSParam: "3000", ebsThroughputParam: "125"},
			sizeGiB:     100,
			monthlyCost: 100 * gp3Capacity,
		},
		{
			name:        "plain gp3 provisions nothing",
			parameters:  map[string]string{"type": "gp3"},
			sizeGiB:     100,
			monthlyCost: 100 * gp3Capacity,
		},
		{
			// io2 bills from the first IOPS, tiered marginally.
			name:       "io2 IOPS are tiered marginally",
			parameters: map[string]string{"type": "io2", ebsIOPSParam: "80000"},
			sizeGiB:    1000,
			monthlyCost: 1000*io2Capacity +
				32000*io2Tier1 + 32000*io2Tier2 + 16000*io2Tier3,
		},
		{
			name:        "io2 below the first tier boundary uses one rate",
			parameters:  map[string]string{"type": "io2", ebsIOPSParam: "10000"},
			sizeGiB:     500,
			monthlyCost: 500*io2Capacity + 10000*io2Tier1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := &awsPVKey{
				StorageClassName:       "sc",
				StorageClassParameters: tt.parameters,
				DefaultRegion:          ebsFixtureRegion,
				SizeGiB:                tt.sizeGiB,
			}

			pv, err := aws.PVPricing(key)
			assert.NoError(t, err)

			rate, err := strconv.ParseFloat(pv.Cost, 64)
			assert.NoError(t, err)

			// Downstream cost is rate x GiB x hours, so that product must
			// reproduce the volume's true monthly cost.
			assert.InDelta(t, tt.monthlyCost, rate*tt.sizeGiB*timeutil.HoursPerMonth, 1e-6)
		})
	}
}

// Throughput is catalogued per GiBps but storage classes provision it in
// MiBps. Pricing MiBps straight against the published rate overstates the
// charge 1024-fold.
func TestAWS_ThroughputUnitConversion(t *testing.T) {
	aws := awsFromFixture(t)

	key := &awsPVKey{
		StorageClassName:       "gp3-highperf-xfs",
		StorageClassParameters: map[string]string{"type": "gp3", ebsThroughputParam: "600"},
		DefaultRegion:          ebsFixtureRegion,
		SizeGiB:                1024,
	}

	monthly := performanceCost(aws, key) * timeutil.HoursPerMonth

	// 475 billable MiBps at 40.96 per GiBps-month.
	assert.InDelta(t, 475.0/1024*40.96, monthly, 1e-6)
	assert.Less(t, monthly, 100.0, "a 1024x unit error would make this ~19456")
}

func TestAWS_PVPricing_ZeroSize(t *testing.T) {
	aws := awsFromFixture(t)

	key := &awsPVKey{
		StorageClassName:       "sc",
		StorageClassParameters: map[string]string{"type": "gp3", ebsIOPSParam: "6000", ebsThroughputParam: "600"},
		DefaultRegion:          ebsFixtureRegion,
		SizeGiB:                0,
	}

	pv, err := aws.PVPricing(key)
	assert.NoError(t, err)
	rate, err := strconv.ParseFloat(pv.Cost, 64)
	assert.NoError(t, err)
	assert.InDelta(t, monthlyRate(t, aws, "EBS:VolumeUsage.gp3")/timeutil.HoursPerMonth, rate, 1e-12)
}

// A volume type whose performance SKUs are absent must still report its
// capacity price rather than nothing.
func TestAWS_PVPricing_MissingPerformanceSKU(t *testing.T) {
	aws := awsFromFixture(t)
	capacity := monthlyRate(t, aws, "EBS:VolumeUsage.gp3")

	delete(aws.Pricing, ebsFixtureRegion+",EBS:VolumeP-IOPS.gp3")
	delete(aws.Pricing, ebsFixtureRegion+",EBS:VolumeP-Throughput.gp3")

	key := &awsPVKey{
		StorageClassName:       "sc",
		StorageClassParameters: map[string]string{"type": "gp3", ebsIOPSParam: "6000", ebsThroughputParam: "600"},
		DefaultRegion:          ebsFixtureRegion,
		SizeGiB:                100,
	}

	pv, err := aws.PVPricing(key)
	assert.NoError(t, err)
	rate, err := strconv.ParseFloat(pv.Cost, 64)
	assert.NoError(t, err)
	assert.InDelta(t, capacity/timeutil.HoursPerMonth, rate, 1e-12)
}

func TestAWS_provisionedPerformanceFromStorageClass(t *testing.T) {
	tests := []struct {
		name           string
		parameters     map[string]string
		sizeGiB        float64
		wantIOPS       float64
		wantThroughput float64
	}{
		{
			name:           "absolute iops and throughput",
			parameters:     map[string]string{"iops": "6000", "throughput": "600"},
			sizeGiB:        100,
			wantIOPS:       6000,
			wantThroughput: 600,
		},
		{
			// The driver lowercases keys, so the documented spelling and the
			// internal one both resolve.
			name:       "iopsPerGB scales with volume size",
			parameters: map[string]string{"iopsPerGB": "50"},
			sizeGiB:    100,
			wantIOPS:   5000,
		},
		{
			name:       "lowercase iopspergb resolves the same",
			parameters: map[string]string{"iopspergb": "50"},
			sizeGiB:    100,
			wantIOPS:   5000,
		},
		{
			// The driver rejects both together; absolute iops wins here.
			name:       "absolute iops takes precedence over iopsPerGB",
			parameters: map[string]string{"iops": "8000", "iopsPerGB": "50"},
			sizeGiB:    100,
			wantIOPS:   8000,
		},
		{
			name:       "unparseable values are ignored",
			parameters: map[string]string{"iops": "lots", "throughput": "heaps"},
			sizeGiB:    100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := &awsPVKey{StorageClassParameters: tt.parameters, SizeGiB: tt.sizeGiB}

			performance := key.provisionedPerformanceFromStorageClass()
			assert.Equal(t, tt.wantIOPS, performance.IOPS)
			assert.Equal(t, tt.wantThroughput, performance.ThroughputMiBps)
		})
	}
}

// The storage class records creation-time values; the live volume supersedes
// them.
func TestAWS_PerformancePrecedence(t *testing.T) {
	storageClass := map[string]string{"type": "gp3", "iops": "6000", "throughput": "600"}

	tests := []struct {
		name           string
		liveByID       map[string]ebsVolume
		wantIOPS       float64
		wantThroughput float64
	}{
		{
			name:           "storage class alone",
			wantIOPS:       6000,
			wantThroughput: 600,
		},
		{
			name:           "the live volume supersedes it",
			liveByID:       map[string]ebsVolume{"vol-abc": {volumeType: "gp3", performance: diskperf.Performance{IOPS: 4000, ThroughputMiBps: 200}}},
			wantIOPS:       4000,
			wantThroughput: 200,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := awsFromFixture(t)
			seedVolumePerformance(t, aws, tt.liveByID)

			sizeGiB := 500.0
			key := &awsPVKey{
				StorageClassName:       "sc",
				StorageClassParameters: storageClass,
				DefaultRegion:          ebsFixtureRegion,
				SizeGiB:                sizeGiB,
				ProviderID:             "aws://us-west-2a/vol-abc",
			}

			want := max(0, tt.wantIOPS-3000)*monthlyRate(t, aws, "EBS:VolumeP-IOPS.gp3") +
				max(0, tt.wantThroughput-125)/1024*monthlyRate(t, aws, "EBS:VolumeP-Throughput.gp3")

			got := performanceCost(aws, key) * timeutil.HoursPerMonth
			assert.InDelta(t, want, got, 1e-6)
		})
	}
}

// populatePricing stores the io1 IOPS rate in CostPerIO rather than Cost, and
// leaves it monthly. Reading only Cost silently billed io1 volumes for
// capacity alone.
func TestAWS_PVPricing_IO1ProvisionedIOPS(t *testing.T) {
	aws := awsFromFixture(t)

	monthlyPerIOPS := monthlyRate(t, aws, "EBS:VolumeP-IOPS.piops")
	assert.Greater(t, monthlyPerIOPS, 0.0, "fixture should price io1 provisioned IOPS")

	const sizeGiB, iops = 100.0, 5000.0
	key := &awsPVKey{
		StorageClassParameters: map[string]string{"type": "io1", "iops": "5000"},
		DefaultRegion:          ebsFixtureRegion,
		SizeGiB:                sizeGiB,
		Name:                   "io1-volume",
	}

	// io1 bills every provisioned IOPS; there is no free baseline.
	wantHourly := iops * monthlyPerIOPS / timeutil.HoursPerMonth
	assert.InDelta(t, wantHourly, performanceCost(aws, key), 1e-12)

	pv, err := aws.PVPricing(key)
	assert.NoError(t, err)

	capacity := monthlyRate(t, aws, "EBS:VolumeUsage.piops") / timeutil.HoursPerMonth
	got, err := strconv.ParseFloat(pv.Cost, 64)
	assert.NoError(t, err)
	assert.InDelta(t, capacity+wantHourly/sizeGiB, got, 1e-12)
}

// A volume converted after creation bills by its current type. The storage
// class still names the old one, so reading the type from there charges io2
// IOPS at gp3's rate after gp3's free 3,000, or skips the charge entirely when
// the old type bills no performance at all.
func TestAWS_PVPricing_ConvertedVolumeUsesLiveType(t *testing.T) {
	io2Tier1 := monthlyRate(t, awsFromFixture(t), "EBS:VolumeP-IOPS.io2")

	tests := []struct {
		name            string
		storageClass    map[string]string
		live            ebsVolume
		wantMonthlyIOPS float64
		wantFree        bool
	}{
		{
			// The expensive direction: io1 bills every IOPS while gp3 includes
			// its first 3,000, so the creation-time rules invent a charge.
			name:            "io1 converted to baseline gp3 is no longer billed for free IOPS",
			storageClass:    map[string]string{"type": "io1", ebsIOPSParam: "3000"},
			live:            ebsVolume{volumeType: "gp3", performance: diskperf.Performance{IOPS: 3000}},
			wantMonthlyIOPS: 0,
			wantFree:        true,
		},
		{
			name:            "gp3 converted to io2 bills every IOPS at io2 rates",
			storageClass:    map[string]string{"type": "gp3", ebsIOPSParam: "3000"},
			live:            ebsVolume{volumeType: "io2", performance: diskperf.Performance{IOPS: 10000}},
			wantMonthlyIOPS: 10000 * io2Tier1,
		},
		{
			name:            "gp2 converted to gp3 is no longer unbillable",
			storageClass:    map[string]string{"type": "gp2"},
			live:            ebsVolume{volumeType: "gp3", performance: diskperf.Performance{IOPS: 6000}},
			wantMonthlyIOPS: 0, // asserted against the gp3 rate below
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := awsFromFixture(t)
			seedVolumePerformance(t, aws, map[string]ebsVolume{"vol-abc": tt.live})

			key := &awsPVKey{
				StorageClassName:       "sc",
				StorageClassParameters: tt.storageClass,
				DefaultRegion:          ebsFixtureRegion,
				SizeGiB:                500,
				ProviderID:             "aws://us-east-2a/vol-abc",
			}

			monthly := performanceCost(aws, key) * timeutil.HoursPerMonth
			if tt.wantFree {
				assert.Zero(t, monthly, "the live type includes these IOPS at no charge")
				return
			}

			want := tt.wantMonthlyIOPS
			if want == 0 {
				want = (6000 - 3000) * monthlyRate(t, aws, "EBS:VolumeP-IOPS.gp3")
			}
			assert.InDelta(t, want, monthly, 1e-6)
			assert.Greater(t, monthly, 0.0, "a converted volume must still be billed")
		})
	}
}

// GetOrphanedResources reports findCostForDisk's result as the whole monthly
// cost, so leaving out provisioned performance understates both the cost and
// the saving from deleting the volume.
func TestAWS_findCostForDisk_IncludesProvisionedPerformance(t *testing.T) {
	aws := awsFromFixture(t)
	aws.ClusterRegion = ebsFixtureRegion

	const sizeGiB, iops, throughput = 1000, 10000, 500

	disk := &ec2Types.Volume{
		VolumeId:         awsSDK.String("vol-orphan"),
		AvailabilityZone: awsSDK.String(ebsFixtureRegion + "a"),
		Size:             awsSDK.Int32(sizeGiB),
		VolumeType:       ec2Types.VolumeTypeGp3,
		Iops:             awsSDK.Int32(iops),
		Throughput:       awsSDK.Int32(throughput),
	}

	cost, err := aws.findCostForDisk(disk)
	require.NoError(t, err)
	require.NotNil(t, cost)

	capacity := sizeGiB * monthlyRate(t, aws, "EBS:VolumeUsage.gp3")
	baseline := volumePerformance["gp3"].baseline
	performance := (iops-baseline.IOPS)*monthlyRate(t, aws, "EBS:VolumeP-IOPS.gp3") +
		(throughput-baseline.ThroughputMiBps)/1024.0*monthlyRate(t, aws, "EBS:VolumeP-Throughput.gp3")

	assert.InDelta(t, capacity+performance, *cost, 1e-6)
	assert.Greater(t, *cost, capacity, "performance must be billed on top of capacity")
}

// A volume on its type's baseline owes nothing extra, and one of a type that
// bills no performance is unaffected.
func TestAWS_findCostForDisk_CapacityOnlyWhenNothingBillable(t *testing.T) {
	aws := awsFromFixture(t)
	aws.ClusterRegion = ebsFixtureRegion

	baseline := volumePerformance["gp3"].baseline

	for _, tt := range []struct {
		name       string
		volumeType ec2Types.VolumeType
		usageType  string
		iops       int32
		throughput int32
	}{
		{
			name:       "gp3 at its baseline",
			volumeType: ec2Types.VolumeTypeGp3,
			usageType:  "EBS:VolumeUsage.gp3",
			iops:       int32(baseline.IOPS),
			throughput: int32(baseline.ThroughputMiBps),
		},
		{
			// gp2 reports IOPS but bills none of them.
			name:       "gp2 bills no performance",
			volumeType: ec2Types.VolumeTypeGp2,
			usageType:  "EBS:VolumeUsage.gp2",
			iops:       3000,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			disk := &ec2Types.Volume{
				VolumeId:         awsSDK.String("vol-" + tt.name),
				AvailabilityZone: awsSDK.String(ebsFixtureRegion + "a"),
				Size:             awsSDK.Int32(100),
				VolumeType:       tt.volumeType,
				Iops:             awsSDK.Int32(tt.iops),
			}
			if tt.throughput > 0 {
				disk.Throughput = awsSDK.Int32(tt.throughput)
			}

			cost, err := aws.findCostForDisk(disk)
			require.NoError(t, err)
			assert.InDelta(t, 100*monthlyRate(t, aws, tt.usageType), *cost, 1e-6)
		})
	}
}

// A converted volume bills by the type it is now, for capacity as well as
// performance. Asserting the whole PVPricing result is what catches one
// type's per-GiB rate paired with another's performance rules.
func TestAWS_PVPricing_ConvertedVolumePricesBothAsLiveType(t *testing.T) {
	const sizeGiB = 500.0

	tests := []struct {
		name        string
		created     string
		live        ebsVolume
		monthlyCost func(t *testing.T, aws *AWS) float64
	}{
		{
			name:    "gp3 converted to io2 uses io2 capacity and io2 tiers",
			created: "gp3",
			live:    ebsVolume{volumeType: "io2", performance: diskperf.Performance{IOPS: 10000}},
			monthlyCost: func(t *testing.T, aws *AWS) float64 {
				return sizeGiB*monthlyRate(t, aws, "EBS:VolumeUsage.io2") +
					10000*monthlyRate(t, aws, "EBS:VolumeP-IOPS.io2")
			},
		},
		{
			// Zero billable performance must not leave capacity on the old
			// type: the early return in the performance path is not a reason
			// to keep the creation-time capacity rate.
			name:    "io1 converted to baseline gp3 still moves to gp3 capacity",
			created: "io1",
			live:    ebsVolume{volumeType: "gp3", performance: diskperf.Performance{IOPS: 3000}},
			monthlyCost: func(t *testing.T, aws *AWS) float64 {
				return sizeGiB * monthlyRate(t, aws, "EBS:VolumeUsage.gp3")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := awsFromFixture(t)
			seedVolumePerformance(t, aws, map[string]ebsVolume{"vol-abc": tt.live})

			key := &awsPVKey{
				StorageClassName:       "sc",
				StorageClassParameters: map[string]string{"type": tt.created},
				DefaultRegion:          ebsFixtureRegion,
				SizeGiB:                sizeGiB,
				ProviderID:             "aws://us-east-2a/vol-abc",
			}

			pv, err := aws.PVPricing(key)
			require.NoError(t, err)

			rate, err := strconv.ParseFloat(pv.Cost, 64)
			require.NoError(t, err)

			// Downstream multiplies the rate by GiB and hours.
			got := rate * sizeGiB * timeutil.HoursPerMonth
			assert.InDelta(t, tt.monthlyCost(t, aws), got, 1e-6)

			// The expectation only means something if the two types are
			// priced differently in the fixture.
			require.NotEqual(t,
				monthlyRate(t, aws, volTypes[tt.created]),
				monthlyRate(t, aws, volTypes[tt.live.volumeType]),
				"the fixture must price the created and live types differently")
		})
	}
}

func TestAWS_liveVolume_SkipsNonEBSIDs(t *testing.T) {
	var reads atomic.Int64
	aws := awsFromFixture(t)
	aws.volumePerfOnce.Do(func() {
		aws.volumePerfSnapshot = diskperf.NewSnapshot("test",
			func() []string { return []string{"vol-abc"} },
			func(context.Context, []string) (map[string]ebsVolume, error) {
				reads.Add(1)
				return map[string]ebsVolume{}, nil
			},
			time.Hour, time.Second)
	})

	key := &awsPVKey{
		StorageClassParameters: map[string]string{"type": "gp3"},
		DefaultRegion:          ebsFixtureRegion,
		ProviderID:             "fs-0123456789abcdef0::fsap-0123456789abcdef0",
	}
	for range 10 {
		aws.liveVolume(key)
	}

	aws.volumePerfSnapshot.Refresh(context.Background())
	assert.Equal(t, int64(1), reads.Load(), "only the direct Refresh may read; an EFS lookup must not schedule one")
}

func TestAWS_clusterVolumeIDs_StripsTheAWSPrefix(t *testing.T) {
	inTree := func(volumeID string) *clustercache.PersistentVolume {
		return &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			AWSElasticBlockStore: &v1.AWSElasticBlockStoreVolumeSource{VolumeID: volumeID},
		}}}
	}
	csi := func(handle string) *clustercache.PersistentVolume {
		return &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: handle},
		}}}
	}

	aws := &AWS{Clientset: &clustercache.MockClusterCache{PersistentVolumes: []*clustercache.PersistentVolume{
		inTree("aws://us-east-2a/vol-0123456789abcdef0"),
		csi("vol-0fedcba9876543210"),
		csi("vol-0123456789abcdef0"),
		csi("fs-0123456789abcdef0::fsap-0123456789abcdef0"),
	}}}

	assert.Equal(t, []string{"vol-0123456789abcdef0", "vol-0fedcba9876543210"}, aws.clusterVolumeIDs())
}

type storagePriceConfig struct {
	stubProviderConfig
	storage string
}

func (c storagePriceConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return &models.CustomPricing{Storage: c.storage}, nil
}

// With no capacity SKU, GetPVCost charges the configured storage price, so
// the performance charge has to be added to that price rather than dropped.
func TestAWS_PVPricing_PerformanceWithoutCapacitySKU(t *testing.T) {
	const sizeGiB = 500.0
	const storageMonthly = 0.10

	tests := []struct {
		name        string
		parameters  map[string]string
		monthlyCost func(aws *AWS) float64
	}{
		{
			name:       "provisioned performance is added to the configured price",
			parameters: map[string]string{"type": "gp3", "iops": "6000", "throughput": "250"},
			monthlyCost: func(aws *AWS) float64 {
				return sizeGiB*storageMonthly +
					3000*monthlyRate(t, aws, "EBS:VolumeP-IOPS.gp3") +
					125.0/1024*monthlyRate(t, aws, "EBS:VolumeP-Throughput.gp3")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aws := awsFromFixture(t)
			delete(aws.Pricing, ebsFixtureRegion+",EBS:VolumeUsage.gp3")
			aws.Config = storagePriceConfig{storage: strconv.FormatFloat(storageMonthly/timeutil.HoursPerMonth, 'f', -1, 64)}

			pv, err := aws.PVPricing(&awsPVKey{
				StorageClassName:       "sc",
				StorageClassParameters: tt.parameters,
				DefaultRegion:          ebsFixtureRegion,
				SizeGiB:                sizeGiB,
				ProviderID:             "aws://us-east-2a/vol-abc",
			})
			require.NoError(t, err)

			rate, err := strconv.ParseFloat(pv.Cost, 64)
			require.NoError(t, err)
			assert.InDelta(t, tt.monthlyCost(aws), rate*sizeGiB*timeutil.HoursPerMonth, 1e-6)
		})
	}

	t.Run("without provisioned performance the configured price is left to GetPVCost", func(t *testing.T) {
		aws := awsFromFixture(t)
		delete(aws.Pricing, ebsFixtureRegion+",EBS:VolumeUsage.gp3")

		pv, err := aws.PVPricing(&awsPVKey{
			StorageClassParameters: map[string]string{"type": "gp3"},
			DefaultRegion:          ebsFixtureRegion,
			SizeGiB:                sizeGiB,
			ProviderID:             "aws://us-east-2a/vol-abc",
		})
		require.NoError(t, err)
		assert.Empty(t, pv.Cost)
	})
}

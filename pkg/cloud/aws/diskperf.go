package aws

// Provisioned IOPS and throughput billing for EBS volumes. gp3 bills IOPS
// above 3,000 and throughput above 125 MiB/s; io1 and io2 bill IOPS from the
// first one.

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	awsSDK "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2Types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/opencost/opencost/pkg/env"
)

// StorageClass parameters the EBS CSI driver provisions performance with.
// IOPS is set either absolutely or per GiB, the two being mutually exclusive.
// The names are lowercase because the driver lowercases keys before matching,
// so the documented "iopsPerGB" reaches it as "iopspergb".
const (
	ebsIOPSParam       = "iops"
	ebsIOPSPerGBParam  = "iopspergb"
	ebsThroughputParam = "throughput"
)

// iopsTier is a marginal band of provisioned IOPS and the UsageType that
// prices it. io2 charges its first 32,000 IOPS at one rate, the next 32,000 at
// a lower one and the remainder lower still, each published separately.
type iopsTier struct {
	upperBound float64
	usageType  string
}

// volumePerformanceSpec describes how a volume type bills provisioned
// performance on top of capacity. An empty throughputUsageType means the type
// has no separately billed throughput.
type volumePerformanceSpec struct {
	iopsTiers           []iopsTier
	throughputUsageType string
	baseline            diskperf.Performance
}

// UsageTypes come from the AWS Price List bulk offer. baseline is the
// performance included at no extra charge, which AWS publishes only in
// documentation. A volume type absent from this map bills capacity alone.
var volumePerformance = map[string]volumePerformanceSpec{
	"gp3": {
		iopsTiers:           []iopsTier{{upperBound: math.Inf(1), usageType: "EBS:VolumeP-IOPS.gp3"}},
		throughputUsageType: "EBS:VolumeP-Throughput.gp3",
		baseline:            diskperf.Performance{IOPS: 3000, ThroughputMiBps: 125},
	},
	"io1": {
		iopsTiers: []iopsTier{{upperBound: math.Inf(1), usageType: "EBS:VolumeP-IOPS.piops"}},
	},
	"io2": {
		iopsTiers: []iopsTier{
			{upperBound: 32000, usageType: "EBS:VolumeP-IOPS.io2"},
			{upperBound: 64000, usageType: "EBS:VolumeP-IOPS.io2.tier2"},
			{upperBound: math.Inf(1), usageType: "EBS:VolumeP-IOPS.io2.tier3"},
		},
	},
}

// ebsVolume is what DescribeVolumes reports about a volume. The type matters
// as much as the numbers: a volume converted after creation bills by its
// current type, not the one its storage class names.
type ebsVolume struct {
	performance diskperf.Performance
	volumeType  string
}

// liveVolume resolves the type and provisioned performance to bill a volume
// by. The storage class records what it was created as; the live volume
// reflects every change since, including a conversion to another type and any
// automatic IOPS increase. Resolved once per pricing call so that capacity and
// performance cannot be charged as two different types.
func (aws *AWS) liveVolume(key *awsPVKey) (string, diskperf.Performance) {
	volumeType := key.volumeType()
	performance := key.provisionedPerformanceFromStorageClass()

	volumeID := clustercache.ParsePVProviderID(key.ProviderID)

	// A non-EBS ID can never be covered, so looking it up would schedule a read every time.
	if !isEBSVolumeID(volumeID) {
		return volumeType, performance
	}

	if live, known, covered := aws.volumePerformance().Lookup(volumeID); known {
		performance = live.performance
		if live.volumeType != "" {
			volumeType = live.volumeType
		}
	} else if covered {
		log.DedupedWarningf(5, "AWS: volume %s is absent from DescribeVolumes, so its type and provisioned performance fall back to storage class parameters", volumeID)
	}

	return volumeType, performance
}

func isEBSVolumeID(id string) bool {
	return strings.HasPrefix(id, "vol-")
}

// provisionedPerformanceHourlyCost returns the hourly cost of a volume's
// provisioned IOPS and throughput, which gp3, io1 and io2 bill per volume on
// top of capacity. The type and performance come from liveVolume, so that the
// caller prices capacity as the same type.
func (aws *AWS) provisionedPerformanceHourlyCost(key *awsPVKey, volumeType string, performance diskperf.Performance) float64 {
	if key.SizeGiB <= 0 {
		return 0
	}
	return aws.performanceHourlyCost(key.region(), volumeType, key.Name, performance)
}

// performanceHourlyCost prices the IOPS and throughput a volume provisions
// above the baseline its type includes, shared by persistent volume and
// orphaned volume pricing. Callers hold the pricing read lock, which PVPricing
// and findCostForDisk already do; RWMutex is not reentrant.
func (aws *AWS) performanceHourlyCost(region, volumeType, name string, performance diskperf.Performance) float64 {
	pricingFor, ok := volumePerformance[volumeType]
	if !ok {
		return 0
	}

	billable := performance.Billable(pricingFor.baseline)
	if billable.IsZero() {
		return 0
	}

	cost := 0.0

	// Each tier prices only the IOPS falling within its band.
	consumed := 0.0
	for _, tier := range pricingFor.iopsTiers {
		inTier := min(billable.IOPS, tier.upperBound) - consumed
		if inTier <= 0 {
			break
		}
		consumed += inTier

		if rate, ok := aws.volumePerformanceRate(region, tier.usageType, name); ok {
			cost += rate * inTier
		}
	}

	if pricingFor.throughputUsageType != "" && billable.ThroughputMiBps > 0 {
		if rate, ok := aws.volumePerformanceRate(region, pricingFor.throughputUsageType, name); ok {
			cost += rate * billable.ThroughputGiBps()
		}
	}

	return cost
}

// volumePerformanceRate looks up the hourly rate the price list publishes for
// one unit of a provisioned-performance UsageType.
func (aws *AWS) volumePerformanceRate(region, usageType, pvName string) (float64, bool) {
	pricingKey := region + "," + usageType

	pricing, ok := aws.Pricing[pricingKey]
	if !ok || pricing.PV == nil {
		log.DedupedWarningf(5, "AWS: no %s SKU found for persistent volume %s (pricing key %s); its cost excludes that charge",
			usageType, pvName, pricingKey)
		return 0, false
	}

	// populatePricing routes EBS:VolumeP-IOPS.piops, the io1 rate, into
	// CostPerIO and leaves Cost empty, still denominated per month. Every
	// other EBS UsageType lands in Cost already converted to hourly.
	if pricing.PV.Cost == "" && pricing.PV.CostPerIO != "" {
		monthly, err := strconv.ParseFloat(pricing.PV.CostPerIO, 64)
		if err != nil {
			log.DedupedWarningf(5, "AWS: %s per-IO price %q for %s is unparseable, so the volume's cost excludes that charge: %s", usageType, pricing.PV.CostPerIO, pricingKey, err)
			return 0, false
		}
		return monthly / timeutil.HoursPerMonth, true
	}

	rate, err := strconv.ParseFloat(pricing.PV.Cost, 64)
	if err != nil {
		log.DedupedWarningf(5, "AWS: %s price %q for %s is unparseable, so the volume's cost excludes that charge: %s", usageType, pricing.PV.Cost, pricingKey, err)
		return 0, false
	}
	return rate, true
}

// volumeType is the EBS volume type the storage class provisions, e.g. "gp3".
func (key *awsPVKey) volumeType() string {
	if storageClass, ok := key.StorageClassParameters["type"]; ok {
		return storageClass
	}
	return getStorageClassTypeFrom(key.StorageClassParameters["provisioner"])
}

func (key *awsPVKey) region() string {
	region, ok := util.GetRegion(key.Labels)
	if !ok {
		region = key.DefaultRegion
	}
	return region
}

// parseProvisionedPerformance reads IOPS and throughput from a storage class.
// sizeGiB resolves the per-GiB IOPS form;
// allowAutoIOPSPerGBIncrease can raise that to the volume type's minimum,
// which only the live volume reflects.
func parseProvisionedPerformance(parameters map[string]string, sizeGiB float64, source string) diskperf.Performance {
	lowered := make(map[string]string, len(parameters))
	for name, value := range parameters {
		lowered[strings.ToLower(name)] = value
	}

	number := func(name string) (float64, bool) {
		raw, ok := lowered[name]
		if !ok {
			return 0, false
		}
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			log.DedupedWarningf(5, "AWS: %s has an unparseable %s %q: %s", source, name, raw, err)
			return 0, false
		}
		return value, true
	}

	var performance diskperf.Performance
	if iops, ok := number(ebsIOPSParam); ok {
		performance.IOPS = iops
	} else if perGiB, ok := number(ebsIOPSPerGBParam); ok {
		performance.IOPS = perGiB * sizeGiB
	}
	if throughput, ok := number(ebsThroughputParam); ok {
		performance.ThroughputMiBps = throughput
	}

	return performance
}

func (key *awsPVKey) provisionedPerformanceFromStorageClass() diskperf.Performance {
	return parseProvisionedPerformance(key.StorageClassParameters, key.SizeGiB, "storage class "+key.StorageClassName)
}

// volumeRegions returns the distinct regions the cluster's nodes and EBS volumes are
// in. A volume can outlive the last node in its region.
func (aws *AWS) volumeRegions() []string {
	if aws.Clientset == nil {
		return nil
	}

	seen := map[string]bool{}
	var regions []string
	add := func(region string) {
		if region != "" && !seen[region] {
			seen[region] = true
			regions = append(regions, region)
		}
	}
	for _, n := range aws.Clientset.GetAllNodes() {
		region, _ := util.GetRegion(n.Labels)
		add(region)
	}
	for _, pv := range aws.Clientset.GetAllPersistentVolumes() {
		if isEBSVolumeID(clustercache.GetPVProviderID(pv)) {
			add(ebsVolumeRegion(pv))
		}
	}
	return regions
}

// awsRegionPrefix takes the region from an availability or local zone name, e.g.
// us-east-2 from us-east-2a, or us-west-2 from us-west-2-lax-1a.
var awsRegionPrefix = regexp.MustCompile(`^[a-z]{2}(?:-[a-z]+)+-\d+`)

// ebsVolumeRegion resolves an EBS volume's region from its PV's labels, in-tree volume
// ID or node affinity, or "" if none of them say.
func ebsVolumeRegion(pv *clustercache.PersistentVolume) string {
	if region, _ := util.GetRegion(pv.Labels); region != "" {
		return region
	}
	zone, _ := util.GetZone(pv.Labels)
	if zone == "" && pv.Spec.AWSElasticBlockStore != nil {
		if rest, ok := strings.CutPrefix(pv.Spec.AWSElasticBlockStore.VolumeID, "aws://"); ok {
			zone, _, _ = strings.Cut(rest, "/")
		}
	}
	if zone == "" && pv.Spec.NodeAffinity != nil && pv.Spec.NodeAffinity.Required != nil {
		for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if zoneTopologyKeys[expr.Key] && len(expr.Values) > 0 {
					zone = expr.Values[0]
				}
			}
		}
	}
	return awsRegionPrefix.FindString(zone)
}

var zoneTopologyKeys = map[string]bool{
	"topology.kubernetes.io/zone":            true,
	"topology.ebs.csi.aws.com/zone":          true,
	"failure-domain.beta.kubernetes.io/zone": true,
}

// volumePerformance holds the type, IOPS and throughput each EBS volume is
// currently provisioned with, keyed by volume ID. Requires DescribeVolumes;
// without it the storage class parameters are used instead.
//
// Only the cluster's own regions are described, rather than every AWS region
// as getAllDisks does for orphaned-disk detection.
func (aws *AWS) volumePerformance() *diskperf.Snapshot[ebsVolume] {
	aws.volumePerfOnce.Do(func() {
		aws.volumePerfSnapshot = diskperf.NewSnapshot(
			"AWS",
			aws.clusterVolumeIDs,
			aws.describeVolumePerformance,
			env.GetDiskPerformanceRefreshInterval(),
			env.GetDiskListingTimeout(),
		)
	})
	return aws.volumePerfSnapshot
}

// clusterVolumeIDs keeps the read proportional to the cluster rather than the
// account.
func (aws *AWS) clusterVolumeIDs() []string {
	if aws.Clientset == nil {
		return nil
	}

	seen := map[string]bool{}
	ids := []string{}
	for _, pv := range aws.Clientset.GetAllPersistentVolumes() {
		id := clustercache.GetPVProviderID(pv)
		// A non-EBS ID would make DescribeVolumes reject the whole call.
		if !isEBSVolumeID(id) || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids
}

const describeVolumesBatch = 200

func (aws *AWS) describeVolumePerformance(ctx context.Context, ids []string) (map[string]ebsVolume, error) {
	regions := aws.volumeRegions()
	if len(regions) == 0 {
		return nil, fmt.Errorf("no node or volume regions resolved")
	}

	volumes := make(map[string]ebsVolume, len(ids))
	for _, region := range regions {
		client, err := aws.ec2ClientForRegion(ctx, region)
		if err != nil {
			return nil, fmt.Errorf("building an EC2 client for %s: %w", region, err)
		}

		for start := 0; start < len(ids); start += describeVolumesBatch {
			batch := ids[start:min(start+describeVolumesBatch, len(ids))]

			// A filter ignores IDs absent from this region; naming them in
			// VolumeIds fails the whole request with InvalidVolume.NotFound.
			paginator := ec2.NewDescribeVolumesPaginator(client, &ec2.DescribeVolumesInput{
				Filters: []ec2Types.Filter{{Name: awsSDK.String("volume-id"), Values: batch}},
			}, func(o *ec2.DescribeVolumesPaginatorOptions) { o.Limit = describeVolumesPageSize })

			for paginator.HasMorePages() {
				page, err := paginator.NextPage(ctx)
				if err != nil {
					return nil, fmt.Errorf("describing %d volumes in %s: %w", len(batch), region, err)
				}

				for _, volume := range page.Volumes {
					if volume.VolumeId == nil {
						continue
					}
					current := ebsVolume{volumeType: string(volume.VolumeType)}
					if volume.Iops != nil {
						current.performance.IOPS = float64(*volume.Iops)
					}
					if volume.Throughput != nil {
						current.performance.ThroughputMiBps = float64(*volume.Throughput)
					}
					volumes[*volume.VolumeId] = current
				}
			}
		}
	}

	return volumes, nil
}

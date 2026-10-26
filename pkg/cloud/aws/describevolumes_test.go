package aws

import (
	"context"
	"fmt"
	"sort"
	"testing"

	awsSDK "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2Types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
)

func awsWithNodeRegions(nodeRegions []string, fn func(ctx context.Context, region string, params *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error)) *AWS {
	nodes := make([]*clustercache.Node, 0, len(nodeRegions))
	for i, region := range nodeRegions {
		nodes = append(nodes, &clustercache.Node{
			Name:   fmt.Sprintf("node-%d", i),
			Labels: map[string]string{"topology.kubernetes.io/region": region},
		})
	}

	return &AWS{
		Clientset: &clustercache.MockClusterCache{Nodes: nodes},
		ec2ClientForRegionFunc: func(_ context.Context, region string) (describeVolumesAPI, error) {
			return &mockDescribeVolumes{region: region, fn: fn}, nil
		},
	}
}

func volumeIDFilter(t *testing.T, params *ec2.DescribeVolumesInput) []string {
	t.Helper()
	require.Empty(t, params.VolumeIds, "naming IDs absent from the region fails the whole request")
	require.Len(t, params.Filters, 1)
	require.Equal(t, "volume-id", awsSDK.ToString(params.Filters[0].Name))
	return params.Filters[0].Values
}

func TestAWS_describeVolumePerformance_ReadsTypeAndPerformanceAcrossPages(t *testing.T) {
	aws := awsWithNodeRegions([]string{"us-east-2"}, func(_ context.Context, _ string, params *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		volumeIDFilter(t, params)
		require.Equal(t, int32(describeVolumesPageSize), awsSDK.ToInt32(params.MaxResults))

		if params.NextToken == nil {
			return &ec2.DescribeVolumesOutput{
				Volumes: []ec2Types.Volume{
					{VolumeId: awsSDK.String("vol-gp3"), VolumeType: ec2Types.VolumeTypeGp3, Iops: awsSDK.Int32(6000), Throughput: awsSDK.Int32(250)},
					{VolumeType: ec2Types.VolumeTypeGp3},
				},
				NextToken: awsSDK.String("page2"),
			}, nil
		}
		return &ec2.DescribeVolumesOutput{
			Volumes: []ec2Types.Volume{{VolumeId: awsSDK.String("vol-io2"), VolumeType: ec2Types.VolumeTypeIo2, Iops: awsSDK.Int32(16000)}},
		}, nil
	})

	volumes, err := aws.describeVolumePerformance(context.Background(), []string{"vol-gp3", "vol-io2"})
	require.NoError(t, err)

	assert.Equal(t, map[string]ebsVolume{
		"vol-gp3": {volumeType: "gp3", performance: diskperf.Performance{IOPS: 6000, ThroughputMiBps: 250}},
		"vol-io2": {volumeType: "io2", performance: diskperf.Performance{IOPS: 16000}},
	}, volumes)
}

func TestAWS_describeVolumePerformance_BatchesVolumeIDs(t *testing.T) {
	var batchSizes []int

	aws := awsWithNodeRegions([]string{"us-east-2"}, func(_ context.Context, _ string, params *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		ids := volumeIDFilter(t, params)
		batchSizes = append(batchSizes, len(ids))
		return &ec2.DescribeVolumesOutput{}, nil
	})

	ids := make([]string, 2*describeVolumesBatch+50)
	for i := range ids {
		ids[i] = fmt.Sprintf("vol-%d", i)
	}

	_, err := aws.describeVolumePerformance(context.Background(), ids)
	require.NoError(t, err)
	assert.Equal(t, []int{describeVolumesBatch, describeVolumesBatch, 50}, batchSizes)
}

func TestAWS_describeVolumePerformance_DescribesEachNodeRegionOnce(t *testing.T) {
	var regions []string

	aws := awsWithNodeRegions([]string{"us-east-2", "us-west-2", "us-east-2"}, func(_ context.Context, region string, _ *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		regions = append(regions, region)
		return &ec2.DescribeVolumesOutput{
			Volumes: []ec2Types.Volume{{VolumeId: awsSDK.String("vol-" + region), VolumeType: ec2Types.VolumeTypeGp3}},
		}, nil
	})

	volumes, err := aws.describeVolumePerformance(context.Background(), []string{"vol-us-east-2", "vol-us-west-2"})
	require.NoError(t, err)

	sort.Strings(regions)
	assert.Equal(t, []string{"us-east-2", "us-west-2"}, regions)
	assert.Len(t, volumes, 2)
}

func TestAWS_describeVolumePerformance_NoNodeRegions(t *testing.T) {
	aws := awsWithNodeRegions(nil, func(context.Context, string, *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		t.Fatal("no region should be described")
		return nil, nil
	})

	_, err := aws.describeVolumePerformance(context.Background(), []string{"vol-1"})
	assert.Error(t, err)
}

// A partial read would drop the volumes it missed back to storage class values.
func TestAWS_describeVolumePerformance_AnyRegionFailingFailsTheRead(t *testing.T) {
	aws := awsWithNodeRegions([]string{"us-east-2", "us-west-2"}, func(_ context.Context, region string, _ *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		if region == "us-west-2" {
			return nil, fmt.Errorf("throttled")
		}
		return &ec2.DescribeVolumesOutput{
			Volumes: []ec2Types.Volume{{VolumeId: awsSDK.String("vol-1"), VolumeType: ec2Types.VolumeTypeGp3}},
		}, nil
	})

	volumes, err := aws.describeVolumePerformance(context.Background(), []string{"vol-1"})
	assert.Error(t, err)
	assert.Nil(t, volumes)
}

// A volume can outlive the last node in its region; its region is still described.
func TestAWS_describeVolumePerformance_DescribesVolumeRegionsWithoutNodes(t *testing.T) {
	var regions []string
	aws := awsWithNodeRegions([]string{"us-east-2"}, func(_ context.Context, region string, _ *ec2.DescribeVolumesInput) (*ec2.DescribeVolumesOutput, error) {
		regions = append(regions, region)
		return &ec2.DescribeVolumesOutput{}, nil
	})
	aws.Clientset.(*clustercache.MockClusterCache).PersistentVolumes = []*clustercache.PersistentVolume{{
		Labels: map[string]string{v1.LabelTopologyZone: "us-west-2b"},
		Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{Driver: "ebs.csi.aws.com", VolumeHandle: "vol-0123456789abcdef0"},
		}},
	}}

	_, err := aws.describeVolumePerformance(context.Background(), []string{"vol-0123456789abcdef0"})
	require.NoError(t, err)

	sort.Strings(regions)
	assert.Equal(t, []string{"us-east-2", "us-west-2"}, regions)
}

func TestAWS_ebsVolumeRegion(t *testing.T) {
	affinity := func(key, zone string) *v1.VolumeNodeAffinity {
		return &v1.VolumeNodeAffinity{Required: &v1.NodeSelector{NodeSelectorTerms: []v1.NodeSelectorTerm{{
			MatchExpressions: []v1.NodeSelectorRequirement{{Key: key, Operator: v1.NodeSelectorOpIn, Values: []string{zone}}},
		}}}}
	}

	tests := []struct {
		name string
		pv   *clustercache.PersistentVolume
		want string
	}{
		{"region label", &clustercache.PersistentVolume{Labels: map[string]string{v1.LabelTopologyRegion: "eu-west-1"}}, "eu-west-1"},
		{"zone label", &clustercache.PersistentVolume{Labels: map[string]string{v1.LabelTopologyZone: "us-east-2a"}}, "us-east-2"},
		{"local zone", &clustercache.PersistentVolume{Labels: map[string]string{v1.LabelTopologyZone: "us-west-2-lax-1a"}}, "us-west-2"},
		{"GovCloud zone", &clustercache.PersistentVolume{Labels: map[string]string{v1.LabelTopologyZone: "us-gov-west-1a"}}, "us-gov-west-1"},
		{"in-tree volume ID", &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			AWSElasticBlockStore: &v1.AWSElasticBlockStoreVolumeSource{VolumeID: "aws://ap-southeast-1b/vol-1"},
		}}}, "ap-southeast-1"},
		{"CSI node affinity", &clustercache.PersistentVolume{Spec: v1.PersistentVolumeSpec{NodeAffinity: affinity("topology.ebs.csi.aws.com/zone", "ca-central-1d")}}, "ca-central-1"},
		{"nothing says", &clustercache.PersistentVolume{}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ebsVolumeRegion(tt.pv))
		})
	}
}

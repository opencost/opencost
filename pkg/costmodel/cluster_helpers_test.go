package costmodel

import (
	"reflect"
	"strings"
	"testing"
	"time"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"

	"github.com/davecgh/go-spew/spew"
)

func TestMergeTypeMaps(t *testing.T) {
	cases := []struct {
		name     string
		map1     map[nodeIdentifierNoProviderID]string
		map2     map[nodeIdentifierNoProviderID]string
		expected map[nodeIdentifierNoProviderID]string
	}{
		{
			name:     "both empty",
			map1:     map[nodeIdentifierNoProviderID]string{},
			map2:     map[nodeIdentifierNoProviderID]string{},
			expected: map[nodeIdentifierNoProviderID]string{},
		},
		{
			name: "map2 empty",
			map1: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			map2: map[nodeIdentifierNoProviderID]string{},
			expected: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
		},
		{
			name: "map1 empty",
			map1: map[nodeIdentifierNoProviderID]string{},
			map2: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			expected: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
		},
		{
			name: "no overlap",
			map1: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			map2: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: "type2",
				{
					Cluster: "cluster1",
					Name:    "node4",
				}: "type4",
			},
			expected: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: "type2",
				{
					Cluster: "cluster1",
					Name:    "node4",
				}: "type4",
			},
		},
		{
			name: "with overlap",
			map1: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			map2: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: "type2",
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type4",
			},
			expected: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: "type2",
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := mergeTypeMaps(testCase.map1, testCase.map2)

			if !reflect.DeepEqual(result, testCase.expected) {
				t.Errorf("mergeTypeMaps case %s failed. Got %+v but expected %+v", testCase.name, result, testCase.expected)
			}
		})
	}
}

func TestBuildNodeMap(t *testing.T) {
	cases := []struct {
		name                 string
		cpuCostMap           map[NodeIdentifier]float64
		ramCostMap           map[NodeIdentifier]float64
		gpuCostMap           map[NodeIdentifier]float64
		gpuCountMap          map[NodeIdentifier]float64
		cpuCoresMap          map[nodeIdentifierNoProviderID]float64
		ramBytesMap          map[nodeIdentifierNoProviderID]float64
		ramUserPctMap        map[nodeIdentifierNoProviderID]float64
		ramSystemPctMap      map[nodeIdentifierNoProviderID]float64
		cpuBreakdownMap      map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown
		activeDataMap        map[NodeIdentifier]activeData
		preemptibleMap       map[NodeIdentifier]bool
		labelsMap            map[nodeIdentifierNoProviderID]map[string]string
		clusterAndNameToType map[nodeIdentifierNoProviderID]string
		expected             map[NodeIdentifier]*Node
		overheadMap          map[nodeIdentifierNoProviderID]*NodeOverhead
	}{
		{
			name:     "empty",
			expected: map[NodeIdentifier]*Node{},
		},
		{
			name: "just cpu cost",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: 0.048,
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1",
					NodeType:     "type1",
					CPUCost:      0.048,
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
			},
		},
		{
			name: "just cpu cost with empty provider ID",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 0.048,
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					NodeType:     "type1",
					CPUCost:      0.048,
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
			},
		},
		{
			name: "cpu cost with overlapping node names",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: 0.048,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: 0.087,
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1_A",
					NodeType:     "type1",
					CPUCost:      0.048,
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1_B",
					NodeType:     "type1",
					CPUCost:      0.087,
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
			},
		},
		{
			name: "all fields + overlapping node names",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: 0.048,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: 0.087,
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: 0.033,
			},
			ramCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: 0.09,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: 0.3,
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: 0.024,
			},
			gpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: 0.8,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: 1.4,
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: 3.1,
			},
			gpuCountMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: 1.0,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: 1.0,
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: 2.0,
			},
			cpuCoresMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 2.0,
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: 5.0,
			},
			ramBytesMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 2048.0,
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: 6303.0,
			},
			ramUserPctMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 30.0,
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: 42.6,
			},
			ramSystemPctMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 15.0,
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: 20.1,
			},
			cpuBreakdownMap: map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: {
					System: 20.2,
					User:   68.0,
				},
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: {
					System: 28.9,
					User:   34.0,
				},
			},
			activeDataMap: map[NodeIdentifier]activeData{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: {
					start:   time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					end:     time.Date(2020, 6, 16, 9, 20, 39, 0, time.UTC),
					minutes: 5*60 + 35 + (11.0 / 60.0),
				},
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: {
					start:   time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					end:     time.Date(2020, 6, 16, 9, 21, 39, 0, time.UTC),
					minutes: 5*60 + 36 + (11.0 / 60.0),
				},
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: {
					start:   time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					end:     time.Date(2020, 6, 16, 9, 10, 39, 0, time.UTC),
					minutes: 5*60 + 25 + (11.0 / 60.0),
				},
			},
			preemptibleMap: map[NodeIdentifier]bool{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: true,
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: false,
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: false,
			},
			labelsMap: map[nodeIdentifierNoProviderID]map[string]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: {
					"labelname1_A": "labelvalue1_A",
					"labelname1_B": "labelvalue1_B",
				},
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: {
					"labelname2_A": "labelvalue2_A",
					"labelname2_B": "labelvalue2_B",
				},
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "type1",
				{
					Cluster: "cluster1",
					Name:    "node2",
				}: "type2",
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
				}: {
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_A",
					NodeType:   "type1",
					CPUCost:    0.048,
					RAMCost:    0.09,
					GPUCost:    0.8,
					CPUCores:   2.0,
					GPUCount:   1.0,
					RAMBytes:   2048.0,
					RAMBreakdown: &ClusterCostsBreakdown{
						User:   30.0,
						System: 15.0,
					},
					CPUBreakdown: &ClusterCostsBreakdown{
						System: 20.2,
						User:   68.0,
					},
					Start:       time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					End:         time.Date(2020, 6, 16, 9, 20, 39, 0, time.UTC),
					Minutes:     5*60 + 35 + (11.0 / 60.0),
					Preemptible: true,
					Overhead:    &NodeOverhead{},
					Labels: map[string]string{
						"labelname1_A": "labelvalue1_A",
						"labelname1_B": "labelvalue1_B",
					},
				},
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
				}: {
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1_B",
					NodeType:   "type1",
					CPUCost:    0.087,
					RAMCost:    0.3,
					GPUCost:    1.4,
					CPUCores:   2.0,
					GPUCount:   1.0,
					RAMBytes:   2048.0,
					RAMBreakdown: &ClusterCostsBreakdown{
						User:   30.0,
						System: 15.0,
					},
					CPUBreakdown: &ClusterCostsBreakdown{
						System: 20.2,
						User:   68.0,
					},
					Start:       time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					End:         time.Date(2020, 6, 16, 9, 21, 39, 0, time.UTC),
					Minutes:     5*60 + 36 + (11.0 / 60.0),
					Preemptible: false,
					Labels: map[string]string{
						"labelname1_A": "labelvalue1_A",
						"labelname1_B": "labelvalue1_B",
					},
					Overhead: &NodeOverhead{},
				},
				{
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
				}: {
					Cluster:    "cluster1",
					Name:       "node2",
					ProviderID: "prov_node2_A",
					NodeType:   "type2",
					CPUCost:    0.033,
					RAMCost:    0.024,
					GPUCost:    3.1,
					CPUCores:   5.0,
					GPUCount:   2.0,
					RAMBytes:   6303.0,
					RAMBreakdown: &ClusterCostsBreakdown{
						User:   42.6,
						System: 20.1,
					},
					CPUBreakdown: &ClusterCostsBreakdown{
						System: 28.9,
						User:   34.0,
					},
					Start:       time.Date(2020, 6, 16, 3, 45, 28, 0, time.UTC),
					End:         time.Date(2020, 6, 16, 9, 10, 39, 0, time.UTC),
					Minutes:     5*60 + 25 + (11.0 / 60.0),
					Preemptible: false,
					Labels: map[string]string{
						"labelname2_A": "labelvalue2_A",
						"labelname2_B": "labelvalue2_B",
					},
					Overhead: &NodeOverhead{},
				},
			},
		},
		{
			name: "e2-micro cpu cost adjustment",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: 0.048,
			},
			cpuCoresMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 6.0, // GKE lies about number of cores
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "e2-micro", // for this node type
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1",
					NodeType:     "e2-micro",
					CPUCost:      0.048 * (partialCPUMap["e2-micro"] / 6.0), // adjustmentFactor is (v / GKE cores)
					CPUCores:     partialCPUMap["e2-micro"],
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
			},
		},
		{
			name: "e2-small cpu cost adjustment",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: 0.048,
			},
			cpuCoresMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 6.0, // GKE lies about number of cores
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "e2-small", // for this node type
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1",
					NodeType:     "e2-small",
					CPUCost:      0.048 * (partialCPUMap["e2-small"] / 6.0), // adjustmentFactor is (v / GKE cores)
					CPUCores:     partialCPUMap["e2-small"],
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead:     &NodeOverhead{},
				},
			},
		},
		{
			name: "e2-medium cpu cost adjustment",
			cpuCostMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: 0.048,
			},
			cpuCoresMap: map[nodeIdentifierNoProviderID]float64{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: 6.0, // GKE lies about number of cores
			},
			clusterAndNameToType: map[nodeIdentifierNoProviderID]string{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: "e2-medium", // for this node type
			},
			overheadMap: map[nodeIdentifierNoProviderID]*NodeOverhead{
				{
					Cluster: "cluster1",
					Name:    "node1",
				}: {
					CpuOverheadFraction: 0.5,
					RamOverheadFraction: 0.25,
				}, // for this node type
			},
			expected: map[NodeIdentifier]*Node{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "prov_node1",
				}: {
					Cluster:      "cluster1",
					Name:         "node1",
					ProviderID:   "prov_node1",
					NodeType:     "e2-medium",
					CPUCost:      0.048 * (partialCPUMap["e2-medium"] / 6.0), // adjustmentFactor is (v / GKE cores)
					CPUCores:     partialCPUMap["e2-medium"],
					CPUBreakdown: &ClusterCostsBreakdown{},
					RAMBreakdown: &ClusterCostsBreakdown{},
					Overhead: &NodeOverhead{
						CpuOverheadFraction: 0.5,
						RamOverheadFraction: 0.25,
					},
				},
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := buildNodeMap(
				testCase.cpuCostMap, testCase.ramCostMap, testCase.gpuCostMap, testCase.gpuCountMap,
				testCase.cpuCoresMap, testCase.ramBytesMap, testCase.ramUserPctMap,
				testCase.ramSystemPctMap,
				testCase.cpuBreakdownMap,
				testCase.activeDataMap,
				testCase.preemptibleMap,
				testCase.labelsMap,
				testCase.clusterAndNameToType,
				testCase.overheadMap,
			)

			if !reflect.DeepEqual(result, testCase.expected) {
				t.Errorf("buildNodeMap case %s failed. Got %+v but expected %+v", testCase.name, result, testCase.expected)

				// Use spew because we have to follow pointers to figure out
				// what isn't matching up
				t.Logf("Got: %s", spew.Sdump(result))
				t.Logf("Expected: %s", spew.Sdump(testCase.expected))
			}
		})
	}
}

func TestBuildGPUCostMap(t *testing.T) {
	// The provider config writes a default pricing file into CONFIG_PATH when
	// none exists; keep it out of the default config folder (/var/configs).
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())

	cases := []struct {
		name       string
		promResult []*source.QueryResult
		countMap   map[NodeIdentifier]float64
		expected   map[NodeIdentifier]float64
	}{
		{
			name: "All Zeros",
			promResult: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":    "cluster1",
						"node":          "node1",
						"instance_type": "type1",
						"provider_id":   "provider1",
					},
					[]*util.Vector{
						{
							Timestamp: 0,
							Value:     0,
						},
					},
					source.DefaultResultKeys(),
				),
			},
			countMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
			expected: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
		},
		{
			name: "Zero Node Count",
			promResult: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":    "cluster1",
						"node":          "node1",
						"instance_type": "type1",
						"provider_id":   "provider1",
					},
					[]*util.Vector{
						{
							Timestamp: 0,
							Value:     2,
						},
					},
					source.DefaultResultKeys(),
				),
			},
			countMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
			expected: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
		},
		{
			name: "Missing Node Count",
			promResult: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":    "cluster1",
						"node":          "node1",
						"instance_type": "type1",
						"provider_id":   "provider1",
					},
					[]*util.Vector{
						{
							Timestamp: 0,
							Value:     2,
						},
					},
					source.DefaultResultKeys(),
				),
			},
			countMap: map[NodeIdentifier]float64{},
			expected: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
		},
		{
			name:       "missing cost data",
			promResult: []*source.QueryResult{},
			countMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 0,
			},
			expected: map[NodeIdentifier]float64{},
		},
		{
			name: "All values present",
			promResult: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":    "cluster1",
						"node":          "node1",
						"instance_type": "type1",
						"provider_id":   "provider1",
					},
					[]*util.Vector{
						{
							Timestamp: 0,
							Value:     2,
						},
					},
					source.DefaultResultKeys(),
				),
			},
			countMap: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 2,
			},
			expected: map[NodeIdentifier]float64{
				{
					Cluster:    "cluster1",
					Name:       "node1",
					ProviderID: "provider1",
				}: 4,
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			testProvider := &provider.CustomProvider{
				Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), "fakeFile"),
			}
			testPreemptible := make(map[NodeIdentifier]bool)
			gpuPrices := source.DecodeAll(testCase.promResult, source.DecodeNodeGPUPricePerHrResult)
			result, _ := buildGPUCostMap(gpuPrices, testCase.countMap, testProvider, testPreemptible)
			if !reflect.DeepEqual(result, testCase.expected) {
				t.Errorf("buildGPUCostMap case %s failed. Got %+v but expected %+v", testCase.name, result, testCase.expected)
			}
		})
	}
}

func TestAssetCustompricing(t *testing.T) {
	// The provider config resolves its file inside CONFIG_PATH; keep it out of
	// the default config folder (/var/configs).
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())

	windowStart := time.Date(2020, time.April, 13, 0, 0, 0, 0, time.UTC)
	windowEnd := windowStart.Add(time.Hour)
	window := opencost.NewClosedWindow(windowStart, windowEnd)

	startTimestamp := float64(windowStart.Unix())

	pvCostPromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":       "cluster1",
				"persistentvolume": "pvc1",
				"provider_id":      "provider1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	pvSizePromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":       "cluster1",
				"persistentvolume": "pvc1",
				"provider_id":      "provider1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1073741824.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	pvMinsPromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":       "cluster1",
				"persistentvolume": "pvc1",
				"provider_id":      "provider1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1.0,
				},
				{
					Timestamp: startTimestamp + (60.0 * 60.0),
					Value:     1.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	pvAvgUsagePromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":            "cluster1",
				"persistentvolumeclaim": "pv-claim1",
				"namespace":             "ns1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1.0,
				},
				{
					Timestamp: startTimestamp + (60.0 * 60.0),
					Value:     1.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	pvMaxUsagePromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":            "cluster1",
				"persistentvolumeclaim": "pv-claim1",
				"namespace":             "ns1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1.0,
				},
				{
					Timestamp: startTimestamp + (60.0 * 60.0),
					Value:     1.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	pvInfoPromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":            "cluster1",
				"persistentvolumeclaim": "pv-claim1",
				"volumename":            "pvc1",
				"namespace":             "ns1",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     1.0,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	gpuCountMap := map[NodeIdentifier]float64{
		{
			Cluster:    "cluster1",
			Name:       "node1",
			ProviderID: "provider1",
		}: 2,
	}

	nodeKey := NodeIdentifier{
		Cluster:    "cluster1",
		Name:       "node1",
		ProviderID: "provider1",
	}

	cases := []struct {
		name             string
		customPricingMap map[string]string
		expectedPricing  map[string]float64
		zeroCollector    bool // If true, simulate collector returning 0 (promless mode)
	}{
		{
			name:             "No custom pricing",
			customPricingMap: map[string]string{},
			expectedPricing: map[string]float64{
				"CPU":     0.5,
				"RAM":     0.5 / 1024.0 / 1024.0 / 1024.0,
				"GPU":     1.0,
				"Storage": 1.0,
			},
			zeroCollector: false,
		},
		{
			name: "Custom pricing enabled",
			customPricingMap: map[string]string{
				"CPU":                 "20.0",
				"RAM":                 "4.0",
				"GPU":                 "500.0",
				"Storage":             "0.1",
				"customPricesEnabled": "true",
			},
			expectedPricing: map[string]float64{
				"CPU":     20.0,
				"RAM":     4.0 / 1024.0 / 1024.0 / 1024.0,
				"GPU":     1000.0, // 500.0 per GPU-hour * 2 GPUs
				"Storage": 0.1,    // 0.1 per GiB-hour * 1 GiB * 1 hour
			},
			zeroCollector: false,
		},
		{
			name: "Collector returns 0, fallback to custom pricing",
			customPricingMap: map[string]string{
				"CPU":     "20.0",
				"RAM":     "4.0",
				"GPU":     "500.0",
				"Storage": "0.1",
				// NOTE: customPricesEnabled is NOT set to "true"
				// This tests the fallback behavior when collector returns 0
			},
			expectedPricing: map[string]float64{
				"CPU":     20.0,
				"RAM":     4.0 / 1024.0 / 1024.0 / 1024.0,
				"GPU":     0.0, // GPU doesn't have fallback logic
				"Storage": 1.0, // Storage uses separate PV pricing (pvCostPromResult), not affected by node pricing
			},
			zeroCollector: true,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			testProvider := &provider.CustomProvider{
				Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), ""),
			}
			testProvider.UpdateConfigFromConfigMap(testCase.customPricingMap)

			// Create test data - if zeroCollector is true, simulate collector returning 0
			testValue := 0.5
			if testCase.zeroCollector {
				testValue = 0.0
			}

			zeroCollectorPromResult := []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":    "cluster1",
						"node":          "node1",
						"instance_type": "type1",
						"provider_id":   "provider1",
					},
					[]*util.Vector{
						{
							Timestamp: startTimestamp,
							Value:     testValue,
						},
					},
					source.DefaultResultKeys(),
				),
			}

			testPreemptible := make(map[NodeIdentifier]bool)
			nodeCpuResult := source.DecodeAll(zeroCollectorPromResult, source.DecodeNodeCPUPricePerHrResult)
			nodeRamResult := source.DecodeAll(zeroCollectorPromResult, source.DecodeNodeRAMPricePerGiBHrResult)
			nodeGpuResult := source.DecodeAll(zeroCollectorPromResult, source.DecodeNodeGPUPricePerHrResult)

			cpuMap, _ := buildCPUCostMap(nodeCpuResult, testProvider, testPreemptible)
			ramMap, _ := buildRAMCostMap(nodeRamResult, testProvider, testPreemptible)
			gpuMap, _ := buildGPUCostMap(nodeGpuResult, gpuCountMap, testProvider, testPreemptible)

			cpuResult := cpuMap[nodeKey]
			ramResult := ramMap[nodeKey]
			gpuResult := gpuMap[nodeKey]

			diskMap := map[DiskIdentifier]*Disk{}
			pvMinsResult := source.DecodeAll(pvMinsPromResult, source.DecodePVActiveMinutesResult)
			pvSizeResult := source.DecodeAll(pvSizePromResult, source.DecodePVBytesResult)
			pvCostResult := source.DecodeAll(pvCostPromResult, source.DecodePVPricePerGiBHourResult)
			pvUsedAvgResult := source.DecodeAll(pvAvgUsagePromResult, source.DecodePVUsedAvgResult)
			pvMaxUsageResult := source.DecodeAll(pvMaxUsagePromResult, source.DecodePVUsedMaxResult)
			pvcInfoResult := source.DecodeAll(pvInfoPromResult, source.DecodePVCInfoResult)

			pvCosts(diskMap, time.Hour, pvMinsResult, pvSizeResult, pvCostResult, pvUsedAvgResult, pvMaxUsageResult, pvcInfoResult, testProvider, window)

			diskResult := diskMap[DiskIdentifier{"cluster1", "pvc1"}].Cost

			if !util.IsApproximately(cpuResult, testCase.expectedPricing["CPU"]) {
				t.Errorf("CPU custom pricing error in %s. Got %v but expected %v", testCase.name, cpuResult, testCase.expectedPricing["CPU"])
			}
			if !util.IsApproximately(ramResult, testCase.expectedPricing["RAM"]) {
				t.Errorf("RAM custom pricing error in %s. Got %v but expected %v", testCase.name, ramResult, testCase.expectedPricing["RAM"])
			}
			if !util.IsApproximately(gpuResult, testCase.expectedPricing["GPU"]) {
				t.Errorf("GPU custom pricing error in %s. Got %v but expected %v", testCase.name, gpuResult, testCase.expectedPricing["GPU"])
			}
			if !util.IsApproximately(diskResult, testCase.expectedPricing["Storage"]) {
				t.Errorf("Disk custom pricing error in %s. Got %v but expected %v", testCase.name, diskResult, testCase.expectedPricing["Storage"])
			}
		})
	}

}

func TestBuildLabelsMap(t *testing.T) {
	const (
		labelKey1   = "testlabelkey1"
		labelValue1 = "testlabel1-value"
		labelKey2   = "test-label-key-2"
		labelValue2 = "testlabel2.value"
		nonLabelKey = "instance_type"
		labelPrefix = "label_"
	)

	startTimestamp := float64(windowStart.Unix())

	nodePromResult := []*source.QueryResult{
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":             "cluster1",
				"node":                   "node1",
				"instance_type":          "type1",
				"provider_id":            "provider1",
				"label_testlabelkey1":    "testlabel1-value",
				"label_test-label-key-2": "testlabel2.value",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     0.5,
				},
			},
			source.DefaultResultKeys(),
		),
		source.NewQueryResult(
			map[string]interface{}{
				"cluster_id":             "cluster1",
				"node":                   "node2",
				"instance_type":          "type1",
				"provider_id":            "provider1",
				"label_testlabelkey1":    "testlabel1-value",
				"label_test-label-key-2": "testlabel2.value",
			},
			[]*util.Vector{
				{
					Timestamp: startTimestamp,
					Value:     0.5,
				},
			},
			source.DefaultResultKeys(),
		),
	}

	nodeLabelsResult := source.DecodeAll(nodePromResult, source.DecodeNodeLabelsResult)
	nodeLabelMap := buildLabelsMap(nodeLabelsResult)
	// Test that for all nodes and all label keys in the map there isn't a key with the label_ prefix.
	for _, labelMap := range nodeLabelMap {
		for key, value := range labelMap {
			if strings.HasPrefix(key, labelPrefix) {
				t.Errorf("Asset label maps aren't sanitized. Expected no '%v' prefix in %v", labelPrefix, key)
			}
			// Test that the label value isn't touched
			if key == labelKey1 && value != labelValue1 {
				t.Errorf("Label Value didn't match. Got %v, but Expected: %v", value, labelValue1)
			}
			// Test that the label value isn't touched
			if key == labelKey2 && value != labelValue2 {
				t.Errorf("Label Value didn't match. Got %v, but Expected: %v", value, labelValue2)
			}
		}
		// Test that keys that don't have the label_ prefix aren't in the resultant label map.
		_, ok := labelMap[nonLabelKey]
		if ok {
			t.Errorf("Non-label keys are included in label mapping for asset labels. Expected '%v' to not exist'.", nonLabelKey)
		}
	}
}

func TestBuildCPUBreakdownMap(t *testing.T) {
	cases := []struct {
		name     string
		input    []*source.NodeCPUModeTotalResult
		expected map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown
	}{
		{
			name:     "empty input",
			input:    []*source.NodeCPUModeTotalResult{},
			expected: map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown{},
		},
		{
			name: "normal modes",
			input: []*source.NodeCPUModeTotalResult{
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "idle",
					Data:    []*util.Vector{{Value: 50.0}},
				},
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "user",
					Data:    []*util.Vector{{Value: 30.0}},
				},
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "system",
					Data:    []*util.Vector{{Value: 20.0}},
				},
			},
			expected: map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown{
				{Cluster: "cluster1", Name: "node1"}: {
					Idle:   0.5,
					User:   0.3,
					System: 0.2,
				},
			},
		},
		{
			name: "empty mode falls back to other",
			input: []*source.NodeCPUModeTotalResult{
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "idle",
					Data:    []*util.Vector{{Value: 50.0}},
				},
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "", // empty mode should be treated as "other"
					Data:    []*util.Vector{{Value: 50.0}},
				},
			},
			expected: map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown{
				{Cluster: "cluster1", Name: "node1"}: {
					Idle:  0.5,
					Other: 0.5,
				},
			},
		},
		{
			name: "missing node is skipped",
			input: []*source.NodeCPUModeTotalResult{
				{
					Cluster: "cluster1",
					Node:    "", // empty node should be skipped
					Mode:    "idle",
					Data:    []*util.Vector{{Value: 50.0}},
				},
				{
					Cluster: "cluster1",
					Node:    "node1",
					Mode:    "user",
					Data:    []*util.Vector{{Value: 100.0}},
				},
			},
			expected: map[nodeIdentifierNoProviderID]*ClusterCostsBreakdown{
				{Cluster: "cluster1", Name: "node1"}: {
					User: 1.0,
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := buildCPUBreakdownMap(tc.input)

			if len(result) != len(tc.expected) {
				t.Errorf("buildCPUBreakdownMap case %s: expected %d entries, got %d", tc.name, len(tc.expected), len(result))
				return
			}

			for key, expectedBreakdown := range tc.expected {
				actualBreakdown, ok := result[key]
				if !ok {
					t.Errorf("buildCPUBreakdownMap case %s: missing key %+v", tc.name, key)
					continue
				}

				if !util.IsApproximately(actualBreakdown.Idle, expectedBreakdown.Idle) {
					t.Errorf("buildCPUBreakdownMap case %s: Idle mismatch for %+v: expected %f, got %f", tc.name, key, expectedBreakdown.Idle, actualBreakdown.Idle)
				}
				if !util.IsApproximately(actualBreakdown.User, expectedBreakdown.User) {
					t.Errorf("buildCPUBreakdownMap case %s: User mismatch for %+v: expected %f, got %f", tc.name, key, expectedBreakdown.User, actualBreakdown.User)
				}
				if !util.IsApproximately(actualBreakdown.System, expectedBreakdown.System) {
					t.Errorf("buildCPUBreakdownMap case %s: System mismatch for %+v: expected %f, got %f", tc.name, key, expectedBreakdown.System, actualBreakdown.System)
				}
				if !util.IsApproximately(actualBreakdown.Other, expectedBreakdown.Other) {
					t.Errorf("buildCPUBreakdownMap case %s: Other mismatch for %+v: expected %f, got %f", tc.name, key, expectedBreakdown.Other, actualBreakdown.Other)
				}
			}
		})
	}
}

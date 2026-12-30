package costmodel

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/pkg/cloud/models"
)

const Ki = 1024
const Mi = Ki * 1024
const Gi = Mi * 1024

const second = 1.0
const minute = second * 60.0
const hour = minute * 60.0

var windowStart = time.Date(2020, 6, 16, 0, 0, 0, 0, time.UTC)
var windowEnd = time.Date(2020, 6, 17, 0, 0, 0, 0, time.UTC)
var window = opencost.NewWindow(&windowStart, &windowEnd)

var startFloat = float64(windowStart.Unix())
var endFloat = float64(windowEnd.Unix())

var podKey1 = podKey{
	namespaceKey: namespaceKey{
		Cluster:   "cluster1",
		Namespace: "namespace1",
	},
	Pod: "pod1",
}
var podKey2 = podKey{
	namespaceKey: namespaceKey{
		Cluster:   "cluster1",
		Namespace: "namespace1",
	},
	Pod: "pod2",
}
var podKey3 = podKey{
	namespaceKey: namespaceKey{
		Cluster:   "cluster2",
		Namespace: "namespace2",
	},
	Pod: "pod3",
}

var podKey4 = podKey{
	namespaceKey: namespaceKey{
		Cluster:   "cluster2",
		Namespace: "namespace2",
	},
	Pod: "pod4",
}

var podKeyUnmounted = podKey{
	namespaceKey: namespaceKey{
		Cluster:   "cluster2",
		Namespace: opencost.UnmountedSuffix,
	},
	Pod: opencost.UnmountedSuffix,
}

var kcPVKey1 = opencost.PVKey{
	Cluster: "cluster1",
	Name:    "pv1",
}

var kcPVKey2 = opencost.PVKey{
	Cluster: "cluster1",
	Name:    "pv2",
}

var kcPVKey3 = opencost.PVKey{
	Cluster: "cluster2",
	Name:    "pv3",
}

var kcPVKey4 = opencost.PVKey{
	Cluster: "cluster2",
	Name:    "pv4",
}

var podMap1 = map[podKey]*pod{
	podKey1: {
		Window:      window.Clone(),
		Start:       time.Date(2020, 6, 16, 0, 0, 0, 0, time.UTC),
		End:         time.Date(2020, 6, 17, 0, 0, 0, 0, time.UTC),
		Key:         podKey1,
		Allocations: nil,
	},
	podKey2: {
		Window:      window.Clone(),
		Start:       time.Date(2020, 6, 16, 12, 0, 0, 0, time.UTC),
		End:         time.Date(2020, 6, 17, 0, 0, 0, 0, time.UTC),
		Key:         podKey2,
		Allocations: nil,
	},
	podKey3: {
		Window:      window.Clone(),
		Start:       time.Date(2020, 6, 16, 6, 30, 0, 0, time.UTC),
		End:         time.Date(2020, 6, 17, 18, 12, 33, 0, time.UTC),
		Key:         podKey3,
		Allocations: nil,
	},
	podKey4: {
		Window:      window.Clone(),
		Start:       time.Date(2020, 6, 16, 0, 0, 0, 0, time.UTC),
		End:         time.Date(2020, 6, 17, 13, 0, 0, 0, time.UTC),
		Key:         podKey4,
		Allocations: nil,
	},
	podKeyUnmounted: {
		Window: window.Clone(),
		Start:  *window.Start(),
		End:    *window.End(),
		Key:    podKeyUnmounted,
		Allocations: map[string]*opencost.Allocation{
			opencost.UnmountedSuffix: {
				Name: fmt.Sprintf("%s/%s/%s/%s", podKeyUnmounted.Cluster, podKeyUnmounted.Namespace, podKeyUnmounted.Pod, opencost.UnmountedSuffix),
				Properties: &opencost.AllocationProperties{
					Cluster:   podKeyUnmounted.Cluster,
					Node:      "",
					Container: opencost.UnmountedSuffix,
					Namespace: podKeyUnmounted.Namespace,
					Pod:       podKeyUnmounted.Pod,
					Services:  []string{"LB1"},
				},
				Window:                     window,
				Start:                      *window.Start(),
				End:                        *window.End(),
				LoadBalancerCost:           0.60,
				LoadBalancerCostAdjustment: 0,
				PVs: opencost.PVAllocations{
					kcPVKey2: &opencost.PVAllocation{
						ByteHours: 24 * Gi,
						Cost:      2.25,
					},
				},
			},
		},
	},
}

var pvKey1 = pvKey{
	Cluster:          "cluster1",
	PersistentVolume: "pv1",
}

var pvKey2 = pvKey{
	Cluster:          "cluster1",
	PersistentVolume: "pv2",
}

var pvKey3 = pvKey{
	Cluster:          "cluster2",
	PersistentVolume: "pv3",
}

var pvKey4 = pvKey{
	Cluster:          "cluster2",
	PersistentVolume: "pv4",
}

var pvMap1 = map[pvKey]*pv{
	pvKey1: {
		Start:          windowStart,
		End:            windowEnd.Add(time.Hour * -6),
		Bytes:          20 * Gi,
		CostPerGiBHour: 0.05,
		Cluster:        "cluster1",
		Name:           "pv1",
		StorageClass:   "class1",
	},
	pvKey2: {
		Start:          windowStart,
		End:            windowEnd,
		Bytes:          100 * Gi,
		CostPerGiBHour: 0.05,
		Cluster:        "cluster1",
		Name:           "pv2",
		StorageClass:   "class1",
	},
	pvKey3: {
		Start:          windowStart.Add(time.Hour * 6),
		End:            windowEnd.Add(time.Hour * -6),
		Bytes:          50 * Gi,
		CostPerGiBHour: 0.03,
		Cluster:        "cluster2",
		Name:           "pv3",
		StorageClass:   "class2",
	},
	pvKey4: {
		Start:          windowStart,
		End:            windowEnd.Add(time.Hour * -6),
		Bytes:          30 * Gi,
		CostPerGiBHour: 0.05,
		Cluster:        "cluster2",
		Name:           "pv4",
		StorageClass:   "class1",
	},
}

func TestBuildPVMap(t *testing.T) {
	pvMap1NoBytes := make(map[pvKey]*pv, len(pvMap1))
	for thisPVKey, thisPV := range pvMap1 {
		clonePV := thisPV.clone()
		clonePV.Bytes = 0.0
		clonePV.StorageClass = ""
		pvMap1NoBytes[thisPVKey] = clonePV
	}

	testCases := map[string]struct {
		resolution              time.Duration
		resultsPVCostPerGiBHour []*source.QueryResult
		resultsActiveMinutes    []*source.QueryResult
		expected                map[pvKey]*pv
	}{
		"pvMap1": {
			resolution: time.Hour * 6,
			resultsPVCostPerGiBHour: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id": "cluster1",
						"volumename": "pv1",
					},
					[]*util.Vector{
						{
							Value: 0.05,
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id": "cluster1",
						"volumename": "pv2",
					},
					[]*util.Vector{
						{
							Value: 0.05,
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id": "cluster2",
						"volumename": "pv3",
					},
					[]*util.Vector{
						{
							Value: 0.03,
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id": "cluster2",
						"volumename": "pv4",
					},
					[]*util.Vector{
						{
							Value: 0.05,
						},
					},
					source.DefaultResultKeys(),
				),
			},
			resultsActiveMinutes: []*source.QueryResult{
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":       "cluster1",
						"persistentvolume": "pv1",
					},
					[]*util.Vector{
						{
							Timestamp: startFloat,
						},
						{
							Timestamp: startFloat + (hour * 6),
						},
						{
							Timestamp: startFloat + (hour * 12),
						},
						{
							Timestamp: startFloat + (hour * 18),
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":       "cluster1",
						"persistentvolume": "pv2",
					},
					[]*util.Vector{
						{
							Timestamp: startFloat,
						},
						{
							Timestamp: startFloat + (hour * 6),
						},
						{
							Timestamp: startFloat + (hour * 12),
						},
						{
							Timestamp: startFloat + (hour * 18),
						},
						{
							Timestamp: startFloat + (hour * 24),
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":       "cluster2",
						"persistentvolume": "pv3",
					},
					[]*util.Vector{
						{
							Timestamp: startFloat + (hour * 6),
						},
						{
							Timestamp: startFloat + (hour * 12),
						},
						{
							Timestamp: startFloat + (hour * 18),
						},
					},
					source.DefaultResultKeys(),
				),
				source.NewQueryResult(
					map[string]interface{}{
						"cluster_id":       "cluster2",
						"persistentvolume": "pv4",
					},
					[]*util.Vector{
						{
							Timestamp: startFloat,
						},
						{
							Timestamp: startFloat + (hour * 6),
						},
						{
							Timestamp: startFloat + (hour * 12),
						},
						{
							Timestamp: startFloat + (hour * 18),
						},
					},
					source.DefaultResultKeys(),
				),
			},
			expected: pvMap1NoBytes,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			pvMap := make(map[pvKey]*pv)
			pvCostResults := source.DecodeAll(testCase.resultsPVCostPerGiBHour, source.DecodePVPricePerGiBHourResult)
			pvActiveMinsResults := source.DecodeAll(testCase.resultsActiveMinutes, source.DecodePVActiveMinutesResult)
			pvInfoResult := []*source.PVInfoResult{}

			buildPVMap(testCase.resolution, pvMap, pvCostResults, pvActiveMinsResults, pvInfoResult, window)
			if len(pvMap) != len(testCase.expected) {
				t.Errorf("pv map does not have the expected length %d : %d", len(pvMap), len(testCase.expected))
			}

			for thisPVKey, expectedPV := range testCase.expected {
				actualPV, ok := pvMap[thisPVKey]
				if !ok {
					t.Errorf("pv map is missing key %s", thisPVKey)
				}
				if !actualPV.equal(expectedPV) {
					t.Errorf("pv does not match with key %s: %s != %s", thisPVKey, opencost.NewClosedWindow(actualPV.Start, actualPV.End), opencost.NewClosedWindow(expectedPV.Start, expectedPV.End))
				}
			}
		})
	}
}

func TestGetUnmountedPodForCluster(t *testing.T) {
	testCases := map[string]struct {
		window   opencost.Window
		podMap   map[podKey]*pod
		cluster  string
		expected *pod
	}{
		"create new": {
			window:  window.Clone(),
			podMap:  podMap1,
			cluster: "cluster1",
			expected: &pod{
				Window: window.Clone(),
				Start:  *window.Start(),
				End:    *window.End(),
				Key:    getUnmountedPodKey("cluster1"),
				Allocations: map[string]*opencost.Allocation{
					opencost.UnmountedSuffix: {
						Name: fmt.Sprintf("%s/%s/%s/%s", "cluster1", opencost.UnmountedSuffix, opencost.UnmountedSuffix, opencost.UnmountedSuffix),
						Properties: &opencost.AllocationProperties{
							Cluster:   "cluster1",
							Node:      "",
							Container: opencost.UnmountedSuffix,
							Namespace: opencost.UnmountedSuffix,
							Pod:       opencost.UnmountedSuffix,
						},
						Window: window,
						Start:  *window.Start(),
						End:    *window.End(),
					},
				},
			},
		},
		"get existing": {
			window:  window.Clone(),
			podMap:  podMap1,
			cluster: "cluster2",
			expected: &pod{
				Window: window.Clone(),
				Start:  *window.Start(),
				End:    *window.End(),
				Key:    getUnmountedPodKey("cluster2"),
				Allocations: map[string]*opencost.Allocation{
					opencost.UnmountedSuffix: {
						Name: fmt.Sprintf("%s/%s/%s/%s", "cluster2", opencost.UnmountedSuffix, opencost.UnmountedSuffix, opencost.UnmountedSuffix),
						Properties: &opencost.AllocationProperties{
							Cluster:   "cluster2",
							Node:      "",
							Container: opencost.UnmountedSuffix,
							Namespace: opencost.UnmountedSuffix,
							Pod:       opencost.UnmountedSuffix,
							Services:  []string{"LB1"},
						},
						Window:                     window,
						Start:                      *window.Start(),
						End:                        *window.End(),
						LoadBalancerCost:           .60,
						LoadBalancerCostAdjustment: 0,
						PVs: opencost.PVAllocations{
							kcPVKey2: &opencost.PVAllocation{
								ByteHours: 24 * Gi,
								Cost:      2.25,
							},
						},
					},
				},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := getUnmountedPodForCluster(testCase.window, testCase.podMap, testCase.cluster, observedInterval{})
			if !actual.equal(testCase.expected) {
				t.Errorf("Unmounted pod does not match expectation")
			}
		})
	}
}

// TestApplyGPUUsageSharedResourceLabelForms guards against a regression
// where GPU-shared detection only recognized the Prometheus-sanitized
// resource label ("nvidia_com_gpu[_shared]") and silently ignored results
// reporting the raw Kubernetes resource name ("nvidia.com/gpu[.shared]").
func TestApplyGPUUsageSharedResourceLabelForms(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	newPodMap := func() (map[podKey]*pod, podKey) {
		key := newPodKey("cluster1", "ns1", "pod1")
		podMap := map[podKey]*pod{
			key: {
				Window:      window.Clone(),
				Start:       *window.Start(),
				End:         *window.End(),
				Key:         key,
				Allocations: map[string]*opencost.Allocation{},
			},
		}
		return podMap, key
	}

	cases := []struct {
		name         string
		resource     string
		expectShared *bool // nil means no GPUAllocation should be set at all
	}{
		{"sanitized shared resource", "nvidia_com_gpu_shared", boolPtr(true)},
		{"raw shared resource", "nvidia.com/gpu.shared", boolPtr(true)},
		{"sanitized non-shared resource", "nvidia_com_gpu", boolPtr(false)},
		{"raw non-shared resource", "nvidia.com/gpu", boolPtr(false)},
		{"unrelated resource is ignored", "cpu", nil},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			podMap, key := newPodMap()

			resIsGPUShared := []*source.IsGPUSharedResult{
				{
					Cluster:   "cluster1",
					Namespace: "ns1",
					Pod:       "pod1",
					Container: "app",
					Resource:  c.resource,
					Data:      []*util.Vector{{Value: 1}},
				},
			}

			applyGPUUsageShared(podMap, resIsGPUShared, map[podKey][]podKey{})

			alloc, ok := podMap[key].Allocations["app"]

			if c.expectShared == nil {
				if ok && alloc.GPUAllocation != nil {
					t.Errorf("resource %q: expected no GPUAllocation to be set, got %+v", c.resource, alloc.GPUAllocation)
				}
				return
			}

			if !ok || alloc.GPUAllocation == nil || alloc.GPUAllocation.IsGPUShared == nil {
				t.Fatalf("resource %q: expected GPUAllocation.IsGPUShared to be set", c.resource)
			}
			if *alloc.GPUAllocation.IsGPUShared != *c.expectShared {
				t.Errorf("resource %q: expected IsGPUShared=%v, got %v", c.resource, *c.expectShared, *alloc.GPUAllocation.IsGPUShared)
			}
		})
	}
}

func TestCalculateStartAndEnd(t *testing.T) {
	testCases := map[string]struct {
		resolution    time.Duration // User defined config when querying Prometheus
		expectedStart time.Time
		expectedEnd   time.Time
		result        *source.QueryResult
	}{
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1h:1h]
		"1 hour resolution, 1 hour window": {
			resolution:    time.Hour,
			expectedStart: windowStart,
			expectedEnd:   windowStart.Add(time.Hour),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat,
					},
					{
						Timestamp: startFloat + (minute * 60),
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1h:30m]
		"30 minute resolution, 1 hour window": {
			resolution:    time.Minute * 30,
			expectedStart: windowStart,
			expectedEnd:   windowStart.Add(time.Hour),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat,
					},
					{
						Timestamp: startFloat + (minute * 30),
					},
					{
						Timestamp: startFloat + (minute * 60),
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[45m:15m]
		"15 minute resolution, 45 minute window": {
			resolution:    time.Minute * 15,
			expectedStart: windowStart,
			expectedEnd:   windowStart.Add(time.Minute * 45),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat + (minute * 0),
					},
					{
						Timestamp: startFloat + (minute * 15),
					},
					{
						Timestamp: startFloat + (minute * 30),
					},
					{
						Timestamp: startFloat + (minute * 45),
					},
				},
			},
		},
		"1 minute resolution, 5 minute window": {
			resolution:    time.Minute,
			expectedStart: windowStart.Add(time.Minute * 15),
			expectedEnd:   windowStart.Add(time.Minute * 20),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat + (minute * 15),
					},
					{
						Timestamp: startFloat + (minute * 16),
					},
					{
						Timestamp: startFloat + (minute * 17),
					},
					{
						Timestamp: startFloat + (minute * 18),
					},
					{
						Timestamp: startFloat + (minute * 19),
					},
					{
						Timestamp: startFloat + (minute * 20),
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1m:1m]
		"1 minute resolution, 1 minute window": {
			resolution:    time.Minute,
			expectedStart: windowStart.Add(time.Minute * 15),
			expectedEnd:   windowStart.Add(time.Minute * 16),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat + (minute * 15),
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1m:1m]
		"1 minute resolution, 1 minute window, at window start": {
			resolution:    time.Minute,
			expectedStart: windowStart,
			expectedEnd:   windowStart.Add(time.Minute),
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: startFloat,
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1m:1m]
		"1 minute resolution, 1 minute window, at window end": {
			resolution:    time.Minute,
			expectedStart: windowEnd,
			expectedEnd:   windowEnd,
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: endFloat,
					},
				},
			},
		},
		// Example: avg(node_total_hourly_cost{}) by (node, provider_id)[1m:1m]
		"1 minute resolution, 1 minute window, near window end": {
			resolution:    time.Minute,
			expectedStart: windowEnd.Add(-time.Second * 15),
			expectedEnd:   windowEnd,
			result: &source.QueryResult{
				Values: []*util.Vector{
					{
						Timestamp: endFloat - 15.0,
					},
				},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			start, end := calculateStartAndEnd(testCase.result.Values, testCase.resolution, window)
			if !start.Equal(testCase.expectedStart) {
				t.Errorf("start does not match: expected %v; got %v", testCase.expectedStart, start)
			}
			if !end.Equal(testCase.expectedEnd) {
				t.Errorf("end does not match: expected %v; got %v", testCase.expectedEnd, end)
			}
		})
	}
}

type errConfigProvider struct {
	models.Provider
	err error
}

func (p errConfigProvider) GetConfig() (*models.CustomPricing, error) {
	return nil, p.err
}

func TestGetNodePricingNilCustomConfig(t *testing.T) {
	cases := []struct {
		name string
		err  error
		node *nodePricing
	}{
		{
			name: "GetConfig error with zero CPU/RAM and NaN GPU",
			err:  errors.New("config unavailable"),
			node: &nodePricing{
				Name:            "node1",
				CostPerCPUHr:    0,
				CostPerGPUHr:    math.NaN(),
				CostPerRAMGiBHr: 0,
			},
		},
		{
			name: "GetConfig error with NaN CPU/GPU/RAM",
			err:  errors.New("config unavailable"),
			node: &nodePricing{
				Name:            "node2",
				CostPerCPUHr:    math.NaN(),
				CostPerGPUHr:    math.NaN(),
				CostPerRAMGiBHr: math.NaN(),
			},
		},
		{
			name: "GetConfig returns nil config without error",
			err:  nil,
			node: &nodePricing{
				Name:            "node3",
				CostPerCPUHr:    0,
				CostPerGPUHr:    math.NaN(),
				CostPerRAMGiBHr: 0,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cm := &CostModel{
				Provider: errConfigProvider{err: tc.err},
			}
			key := newNodeKey("cluster1", tc.node.Name)
			nodeMap := map[nodeKey]*nodePricing{
				key: tc.node,
			}

			got := cm.getNodePricing(nodeMap, key)
			if got == nil {
				t.Fatalf("expected non-nil nodePricing")
			}
			if got.CostPerCPUHr != 0.0 || math.IsNaN(got.CostPerCPUHr) {
				t.Errorf("expected CostPerCPUHr=0.0; got %v", got.CostPerCPUHr)
			}
			if got.CostPerGPUHr != 0.0 || math.IsNaN(got.CostPerGPUHr) {
				t.Errorf("expected CostPerGPUHr=0.0; got %v", got.CostPerGPUHr)
			}
			if got.CostPerRAMGiBHr != 0.0 || math.IsNaN(got.CostPerRAMGiBHr) {
				t.Errorf("expected CostPerRAMGiBHr=0.0; got %v", got.CostPerRAMGiBHr)
			}
			if got.Source != "prometheus" {
				t.Errorf("expected Source=%q; got %q", "prometheus", got.Source)
			}
		})
	}
}

type configResult struct {
	cfg *models.CustomPricing
	err error
}

type sequenceConfigProvider struct {
	models.Provider
	results []configResult
	calls   int
}

func (p *sequenceConfigProvider) GetConfig() (*models.CustomPricing, error) {
	idx := p.calls
	p.calls++
	if idx >= len(p.results) {
		return nil, errors.New("unexpected GetConfig call")
	}
	return p.results[idx].cfg, p.results[idx].err
}

func (p *sequenceConfigProvider) CombinedDiscountForNode(instanceType string, isPreemptible bool, defaultDiscount, negotiatedDiscount float64) float64 {
	return defaultDiscount
}

func TestNodePricingMissingAndFlakyCustomConfig(t *testing.T) {
	window := opencost.NewClosedWindow(
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC),
	)

	t.Run("missing and unmounted node with unavailable or nil config does not panic", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "config error", err: errors.New("config unavailable")},
			{name: "nil config without error", err: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cm := &CostModel{
					Provider: errConfigProvider{err: tc.err},
				}

				if got := cm.getCustomNodePricing(false, "prov-1"); got != nil {
					t.Fatalf("expected nil from getCustomNodePricing; got %+v", got)
				}

				podMap := map[podKey]*pod{}
				unmountedPod := getUnmountedPodForCluster(window, podMap, "cluster1", observedInterval{})
				alloc := unmountedPod.Allocations[opencost.UnmountedSuffix]
				alloc.CPUCoreHours = 2.0
				alloc.RAMByteHours = 2 * 1024 * 1024 * 1024
				alloc.GPUHours = 1.0

				nodeMap := map[nodeKey]*nodePricing{}
				cm.applyNodesToPod(podMap, nodeMap)

				if alloc.Properties.ProviderID != "" {
					t.Errorf("expected empty ProviderID; got %q", alloc.Properties.ProviderID)
				}
				if alloc.CPUCost != 0.0 || alloc.RAMCost != 0.0 || alloc.GPUCost != 0.0 {
					t.Errorf("expected zero costs; got cpu=%v ram=%v gpu=%v", alloc.CPUCost, alloc.RAMCost, alloc.GPUCost)
				}
				if _, exists := nodeMap[newNodeKey("cluster1", "")]; exists {
					t.Errorf("expected missing node entry not to be cached when custom config is unavailable")
				}
			})
		}
	})

	t.Run("applyNodeDiscount handles nil config and error without panicking", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "config error", err: errors.New("config unavailable")},
			{name: "nil config without error", err: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cm := &CostModel{
					Provider: errConfigProvider{err: tc.err},
				}
				key := newNodeKey("cluster1", "node1")
				node := &nodePricing{
					Name:            "node1",
					CostPerCPUHr:    0.5,
					CostPerRAMGiBHr: 0.2,
				}
				nodeMap := map[nodeKey]*nodePricing{key: node}

				applyNodeDiscount(nodeMap, cm)

				if node.CostPerCPUHr != 0.5 || node.CostPerRAMGiBHr != 0.2 {
					t.Errorf("expected node prices to remain unchanged; got cpu=%v ram=%v", node.CostPerCPUHr, node.CostPerRAMGiBHr)
				}
			})
		}
	})

	t.Run("existing node reuses single GetConfig call even if subsequent calls would fail", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "true",
						CPU:                 "0.04",
						RAM:                 "0.005",
						GPU:                 "1.25",
					},
				},
				{cfg: nil, err: errors.New("second call failed")},
				{cfg: nil, err: nil},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "node1")
		nodeMap := map[nodeKey]*nodePricing{
			key: {
				Name:            "node1",
				ProviderID:      "i-12345",
				CostPerCPUHr:    0.1,
				CostPerRAMGiBHr: 0.01,
				CostPerGPUHr:    0.5,
			},
		}

		got := cm.getNodePricing(nodeMap, key)
		if got == nil {
			t.Fatalf("expected non-nil nodePricing")
		}
		if prov.calls != 1 {
			t.Errorf("expected exactly 1 GetConfig call; got %d", prov.calls)
		}
		if got.Source != "custom" {
			t.Errorf("expected Source=%q; got %q", "custom", got.Source)
		}
		if got.ProviderID != "i-12345" {
			t.Errorf("expected ProviderID=%q; got %q", "i-12345", got.ProviderID)
		}
		if got.CostPerCPUHr != 0.04 || got.CostPerRAMGiBHr != 0.005 || got.CostPerGPUHr != 1.25 {
			t.Errorf("unexpected custom prices: cpu=%v ram=%v gpu=%v", got.CostPerCPUHr, got.CostPerRAMGiBHr, got.CostPerGPUHr)
		}
	})

	t.Run("missing node recovers when GetConfig becomes available", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{cfg: nil, err: errors.New("temporary failure")},
				{
					cfg: &models.CustomPricing{
						CPU: "0.03",
						RAM: "0.004",
						GPU: "0.95",
					},
				},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "missing-node")
		nodeMap := map[nodeKey]*nodePricing{}

		first := cm.getNodePricing(nodeMap, key)
		if first == nil || first.CostPerCPUHr != 0.0 {
			t.Fatalf("expected zero-cost fallback on first call; got %+v", first)
		}

		second := cm.getNodePricing(nodeMap, key)
		if second == nil {
			t.Fatalf("expected non-nil custom pricing on second call")
		}
		if second.Source != "custom" || second.CostPerCPUHr != 0.03 || second.CostPerRAMGiBHr != 0.004 || second.CostPerGPUHr != 0.95 {
			t.Errorf("unexpected recovered custom pricing: %+v", second)
		}
		if nodeMap[key] != second {
			t.Errorf("expected recovered custom pricing to be cached in nodeMap")
		}
	})

	t.Run("valid existing node pricing and discount remain unchanged when custom pricing disabled", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "false",
						Discount:            "10%",
						NegotiatedDiscount:  "0%",
						CPU:                 "0.03",
						RAM:                 "0.004",
						GPU:                 "0.95",
					},
				},
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "false",
						CPU:                 "0.03",
						RAM:                 "0.004",
						GPU:                 "0.95",
					},
				},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "node1")
		nodeMap := map[nodeKey]*nodePricing{
			key: {
				Name:            "node1",
				ProviderID:      "i-valid",
				CostPerCPUHr:    1.0,
				CostPerRAMGiBHr: 0.5,
				CostPerGPUHr:    2.0,
			},
		}

		applyNodeDiscount(nodeMap, cm)
		got := cm.getNodePricing(nodeMap, key)
		if got == nil {
			t.Fatalf("expected non-nil nodePricing")
		}
		if got.Source != "prometheus" {
			t.Errorf("expected Source=%q; got %q", "prometheus", got.Source)
		}
		if got.CostPerCPUHr != 0.9 || got.CostPerRAMGiBHr != 0.45 || got.CostPerGPUHr != 2.0 {
			t.Errorf("unexpected discounted prometheus prices: cpu=%v ram=%v gpu=%v", got.CostPerCPUHr, got.CostPerRAMGiBHr, got.CostPerGPUHr)
		}
	})

	t.Run("existing node retains fallback prices returned alongside GetConfig error", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "true",
						CPU:                 "0.021811",
						RAM:                 "0.002923",
						GPU:                 "0.95",
					},
					err: errors.New("malformed custom pricing file"),
				},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "node1")
		nodeMap := map[nodeKey]*nodePricing{
			key: {
				Name:            "node1",
				CostPerCPUHr:    0.0,
				CostPerGPUHr:    math.NaN(),
				CostPerRAMGiBHr: 0.0,
			},
		}

		got := cm.getNodePricing(nodeMap, key)
		if got == nil {
			t.Fatalf("expected non-nil nodePricing")
		}
		if prov.calls != 1 {
			t.Errorf("expected exactly 1 GetConfig call; got %d", prov.calls)
		}
		if got.Source != "prometheus/customCPU/customGPU/customRAM" {
			t.Errorf("expected fallback prometheus source; got %q", got.Source)
		}
		if got.CostPerCPUHr != 0.021811 || got.CostPerRAMGiBHr != 0.002923 || got.CostPerGPUHr != 0.95 {
			t.Errorf("expected fallback default prices; got cpu=%v ram=%v gpu=%v", got.CostPerCPUHr, got.CostPerRAMGiBHr, got.CostPerGPUHr)
		}
	})

	t.Run("existing node recovers missing GPU price after temporary nil config failure", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{cfg: nil, err: errors.New("temporary config outage")},
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "false",
						CPU:                 "0.03",
						RAM:                 "0.004",
						GPU:                 "0.95",
					},
				},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "node-gpu")
		nodeMap := map[nodeKey]*nodePricing{
			key: {
				Name:            "node-gpu",
				CostPerCPUHr:    0.0,
				CostPerGPUHr:    math.NaN(),
				CostPerRAMGiBHr: 0.0,
			},
		}

		first := cm.getNodePricing(nodeMap, key)
		if first == nil || first.CostPerCPUHr != 0.0 || first.CostPerGPUHr != 0.0 || first.CostPerRAMGiBHr != 0.0 {
			t.Fatalf("expected sanitized zero prices on first call; got %+v", first)
		}
		if !math.IsNaN(nodeMap[key].CostPerGPUHr) {
			t.Fatalf("expected shared nodeMap entry to retain NaN GPU price for later recovery; got %v", nodeMap[key].CostPerGPUHr)
		}

		second := cm.getNodePricing(nodeMap, key)
		if second == nil {
			t.Fatalf("expected non-nil nodePricing on second call")
		}
		if second.CostPerCPUHr != 0.03 || second.CostPerRAMGiBHr != 0.004 || second.CostPerGPUHr != 0.95 {
			t.Errorf("expected recovered fallback prices; got cpu=%v ram=%v gpu=%v", second.CostPerCPUHr, second.CostPerRAMGiBHr, second.CostPerGPUHr)
		}
	})

	t.Run("legitimate zero GPU price is not overwritten by custom GPU fallback", func(t *testing.T) {
		prov := &sequenceConfigProvider{
			results: []configResult{
				{
					cfg: &models.CustomPricing{
						CustomPricesEnabled: "false",
						CPU:                 "0.03",
						RAM:                 "0.004",
						GPU:                 "0.95",
					},
				},
			},
		}
		cm := &CostModel{Provider: prov}
		key := newNodeKey("cluster1", "node-no-gpu")
		nodeMap := map[nodeKey]*nodePricing{
			key: {
				Name:            "node-no-gpu",
				CostPerCPUHr:    0.1,
				CostPerGPUHr:    0.0,
				CostPerRAMGiBHr: 0.02,
			},
		}

		got := cm.getNodePricing(nodeMap, key)
		if got == nil {
			t.Fatalf("expected non-nil nodePricing")
		}
		if got.CostPerGPUHr != 0.0 {
			t.Errorf("expected legitimate zero GPU price to remain 0.0; got %v", got.CostPerGPUHr)
		}
		if got.Source != "prometheus" {
			t.Errorf("expected Source=%q; got %q", "prometheus", got.Source)
		}
	})
}

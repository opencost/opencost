package costmodel

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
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

// makePodMapWithEmptyAllocations builds a pod map with the given podKey present
// and an empty Allocations map, which mirrors what buildPodMap produces before
// container-scoped apply functions run.
func makePodMapWithEmptyAllocations(pk podKey) map[podKey]*pod {
	return map[podKey]*pod{
		pk: {
			Window:      window.Clone(),
			Start:       windowStart,
			End:         windowEnd,
			Key:         pk,
			Allocations: map[string]*opencost.Allocation{},
		},
	}
}

// ramUsageMaxResult builds a RAMUsageMaxResult for a single container with the
// given pod-level identity and sample value.
func ramUsageMaxResult(pk podKey, container string, value float64) *source.RAMUsageMaxResult {
	return &source.RAMUsageMaxResult{
		Cluster:   pk.Cluster,
		Namespace: pk.Namespace,
		Pod:       pk.Pod,
		Container: container,
		Data: []*util.Vector{
			{Value: value},
		},
	}
}

// cpuUsageMaxResult builds a CPUUsageMaxResult for a single container with the
// given pod-level identity and sample value.
func cpuUsageMaxResult(pk podKey, container string, value float64) *source.CPUUsageMaxResult {
	return &source.CPUUsageMaxResult{
		Cluster:   pk.Cluster,
		Namespace: pk.Namespace,
		Pod:       pk.Pod,
		Container: container,
		Data: []*util.Vector{
			{Value: value},
		},
	}
}

// gpuUsageMaxResult builds a GPUsUsageMaxResult for a single container with
// the given pod-level identity and sample value.
func gpuUsageMaxResult(pk podKey, container string, value float64) *source.GPUsUsageMaxResult {
	return &source.GPUsUsageMaxResult{
		Cluster:   pk.Cluster,
		Namespace: pk.Namespace,
		Pod:       pk.Pod,
		Container: container,
		Data: []*util.Vector{
			{Value: value},
		},
	}
}

// TestApplyRAMBytesUsedMax_KeepsLargestAcrossDuplicateRows regression-tests
// the case where the Prometheus RAM max query returns multiple rows for the
// same (cluster, namespace, pod, container) combination (for example when a
// pod restarted mid-window and kube-state-metrics emitted a new uid row, or
// when the pod was scraped from more than one instance). The previous
// implementation overwrote the stored max with whichever row happened to be
// iterated last, producing an arbitrary (and typically tiny) maximum. This
// test asserts that applyRAMBytesUsedMax now takes the max across rows.
func TestApplyRAMBytesUsedMax_KeepsLargestAcrossDuplicateRows(t *testing.T) {
	const container = "c1"
	const small = 442368.0
	const large = 65101824.0

	// The order of duplicate-row results must not matter; verify both orderings.
	testCases := map[string]struct {
		results []*source.RAMUsageMaxResult
	}{
		"large first, small second": {
			results: []*source.RAMUsageMaxResult{
				ramUsageMaxResult(podKey1, container, large),
				ramUsageMaxResult(podKey1, container, small),
			},
		},
		"small first, large second": {
			results: []*source.RAMUsageMaxResult{
				ramUsageMaxResult(podKey1, container, small),
				ramUsageMaxResult(podKey1, container, large),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			podMap := makePodMapWithEmptyAllocations(podKey1)

			applyRAMBytesUsedMax(podMap, tc.results, map[podKey][]podKey{})

			alloc, ok := podMap[podKey1].Allocations[container]
			if !ok {
				t.Fatalf("container allocation %q was not created", container)
			}
			if alloc.RawAllocationOnly == nil {
				t.Fatalf("RawAllocationOnly was not populated for container %q", container)
			}
			if got := alloc.RawAllocationOnly.RAMBytesUsageMax; got != large {
				t.Errorf("RAMBytesUsageMax = %v; want %v (max across duplicate rows)", got, large)
			}
		})
	}
}

// TestApplyCPUCoresUsedMax_KeepsLargestAcrossDuplicateRows is the CPU analogue
// of TestApplyRAMBytesUsedMax_KeepsLargestAcrossDuplicateRows.
func TestApplyCPUCoresUsedMax_KeepsLargestAcrossDuplicateRows(t *testing.T) {
	const container = "c1"
	const small = 0.01
	const large = 1.75

	testCases := map[string]struct {
		results []*source.CPUUsageMaxResult
	}{
		"large first, small second": {
			results: []*source.CPUUsageMaxResult{
				cpuUsageMaxResult(podKey1, container, large),
				cpuUsageMaxResult(podKey1, container, small),
			},
		},
		"small first, large second": {
			results: []*source.CPUUsageMaxResult{
				cpuUsageMaxResult(podKey1, container, small),
				cpuUsageMaxResult(podKey1, container, large),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			podMap := makePodMapWithEmptyAllocations(podKey1)

			applyCPUCoresUsedMax(podMap, tc.results, map[podKey][]podKey{})

			alloc, ok := podMap[podKey1].Allocations[container]
			if !ok {
				t.Fatalf("container allocation %q was not created", container)
			}
			if alloc.RawAllocationOnly == nil {
				t.Fatalf("RawAllocationOnly was not populated for container %q", container)
			}
			if got := alloc.RawAllocationOnly.CPUCoreUsageMax; got != large {
				t.Errorf("CPUCoreUsageMax = %v; want %v (max across duplicate rows)", got, large)
			}
		})
	}
}

// TestApplyGPUUsageMax_KeepsLargestAcrossDuplicateRows is the GPU analogue.
// It additionally asserts the behavior for the pointer-valued GPUUsageMax
// field, covering both the fresh-create and update paths.
func TestApplyGPUUsageMax_KeepsLargestAcrossDuplicateRows(t *testing.T) {
	const container = "c1"
	const small = 0.02
	const large = 0.97

	testCases := map[string]struct {
		results []*source.GPUsUsageMaxResult
	}{
		"large first, small second": {
			results: []*source.GPUsUsageMaxResult{
				gpuUsageMaxResult(podKey1, container, large),
				gpuUsageMaxResult(podKey1, container, small),
			},
		},
		"small first, large second": {
			results: []*source.GPUsUsageMaxResult{
				gpuUsageMaxResult(podKey1, container, small),
				gpuUsageMaxResult(podKey1, container, large),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			podMap := makePodMapWithEmptyAllocations(podKey1)

			applyGPUUsageMax(podMap, tc.results, map[podKey][]podKey{})

			alloc, ok := podMap[podKey1].Allocations[container]
			if !ok {
				t.Fatalf("container allocation %q was not created", container)
			}
			if alloc.RawAllocationOnly == nil {
				t.Fatalf("RawAllocationOnly was not populated for container %q", container)
			}
			ptr := alloc.RawAllocationOnly.GPUUsageMax
			if ptr == nil {
				t.Fatalf("GPUUsageMax was nil; expected %v", large)
			}
			if *ptr != large {
				t.Errorf("GPUUsageMax = %v; want %v (max across duplicate rows)", *ptr, large)
			}
		})
	}
}

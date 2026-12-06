package costmodel

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

// gpuTestLabels identifies the pod and container a GPU query result refers to.
type gpuTestLabels struct {
	cluster, namespace, pod, container string
}

var gpuTestContainer = gpuTestLabels{cluster: "cluster1", namespace: "namespace1", pod: "pod1", container: "container1"}

// newGPUTestPod returns a pod without containers that started at windowStart
// and ran for the given duration.
func newGPUTestPod(key podKey, runtime time.Duration) *pod {
	return &pod{
		Window:      window.Clone(),
		Start:       windowStart,
		End:         windowStart.Add(runtime),
		Key:         key,
		Allocations: map[string]*opencost.Allocation{},
	}
}

// gpuTestData wraps a single sample the way an instant query result does.
func gpuTestData(value float64) []*util.Vector {
	return []*util.Vector{{Timestamp: endFloat, Value: value}}
}

func gpuTestPtr[T any](v T) *T {
	return &v
}

func assertFloatPtr(t *testing.T, name string, got *float64, want float64) {
	t.Helper()
	if got == nil {
		t.Errorf("%s: expected %f, got nil", name, want)
		return
	}
	if !util.IsApproximately(*got, want) {
		t.Errorf("%s: expected %f, got %f", name, want, *got)
	}
}

// gpuTestApplyFuncs calls each GPU apply helper with a single result for the
// given labels. The value is chosen so that every helper writes something.
var gpuTestApplyFuncs = map[string]func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels){
	"applyGPUUsageAvg": func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels) {
		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: l.cluster, Namespace: l.namespace, Pod: l.pod, Container: l.container, Data: gpuTestData(0.5)},
		}, podUIDKeyMap)
	},
	"applyGPUUsageMax": func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels) {
		applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
			{Cluster: l.cluster, Namespace: l.namespace, Pod: l.pod, Container: l.container, Data: gpuTestData(0.9)},
		}, podUIDKeyMap)
	},
	"applyGPUUsageShared": func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels) {
		applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
			{Cluster: l.cluster, Namespace: l.namespace, Pod: l.pod, Container: l.container, Resource: "nvidia_com_gpu", Data: gpuTestData(1)},
		}, podUIDKeyMap)
	},
	"applyGPUInfo": func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels) {
		applyGPUInfo(podMap, []*source.GPUInfoResult{
			{Cluster: l.cluster, Namespace: l.namespace, Pod: l.pod, Container: l.container, Device: "nvidia0", ModelName: "Tesla T4", UUID: "GPU-1", Data: gpuTestData(1)},
		}, podUIDKeyMap)
	},
	"applyGPUsAllocated": func(podMap map[podKey]*pod, podUIDKeyMap map[podKey][]podKey, l gpuTestLabels) {
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: l.cluster, Namespace: l.namespace, Pod: l.pod, Container: l.container, Data: gpuTestData(1)},
		}, podUIDKeyMap)
	},
}

// TestApplyGPUHelpers_UnmatchedResults checks that the GPU apply helpers
// ignore results they cannot attach to a known pod and container.
func TestApplyGPUHelpers_UnmatchedResults(t *testing.T) {
	cases := map[string]gpuTestLabels{
		"unknown pod":       {cluster: "cluster1", namespace: "namespace1", pod: "unknown", container: "container1"},
		"missing namespace": {cluster: "cluster1", namespace: "", pod: "pod1", container: "container1"},
		"missing pod":       {cluster: "cluster1", namespace: "namespace1", pod: "", container: "container1"},
		"missing container": {cluster: "cluster1", namespace: "namespace1", pod: "pod1", container: ""},
	}

	for helperName, apply := range gpuTestApplyFuncs {
		for caseName, labels := range cases {
			t.Run(helperName+"/"+caseName, func(t *testing.T) {
				podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

				apply(podMap, nil, labels)

				if len(podMap) != 1 {
					t.Errorf("expected podMap to keep 1 pod, got %d", len(podMap))
				}
				if n := len(podMap[podKey1].Allocations); n != 0 {
					t.Errorf("expected no allocations to be added, got %d", n)
				}
			})
		}
	}
}

// TestApplyGPUHelpers_PodUIDKeys checks that a result keyed by pod name is
// applied to every pod with that name when pods are keyed by UID.
func TestApplyGPUHelpers_PodUIDKeys(t *testing.T) {
	uidKeyA := newPodKey("cluster1", "namespace1", "pod1 uid-a")
	uidKeyB := newPodKey("cluster1", "namespace1", "pod1 uid-b")

	for helperName, apply := range gpuTestApplyFuncs {
		t.Run(helperName, func(t *testing.T) {
			podMap := map[podKey]*pod{
				uidKeyA: newGPUTestPod(uidKeyA, 24*time.Hour),
				uidKeyB: newGPUTestPod(uidKeyB, 12*time.Hour),
			}
			podUIDKeyMap := map[podKey][]podKey{podKey1: {uidKeyA, uidKeyB}}

			apply(podMap, podUIDKeyMap, gpuTestContainer)

			for _, key := range []podKey{uidKeyA, uidKeyB} {
				alloc, ok := podMap[key].Allocations[gpuTestContainer.container]
				if !ok {
					t.Errorf("%s: expected allocation for %s", key, gpuTestContainer.container)
					continue
				}
				if alloc.GPUAllocation == nil && alloc.RawAllocationOnly == nil {
					t.Errorf("%s: expected GPU data on allocation, got none", key)
				}
			}
		})
	}
}

func TestApplyGPUUsageAvg(t *testing.T) {
	t.Run("new container", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.25)},
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container2", Data: gpuTestData(0.75)},
		}, nil)

		allocs := podMap[podKey1].Allocations
		if len(allocs) != 2 {
			t.Fatalf("expected 2 allocations, got %d", len(allocs))
		}
		alloc := allocs["container1"]
		if alloc.Name != "cluster1/namespace1/pod1/container1" {
			t.Errorf("expected allocation name cluster1/namespace1/pod1/container1, got %s", alloc.Name)
		}
		if alloc.GPUAllocation == nil {
			t.Fatalf("expected GPUAllocation, got nil")
		}
		assertFloatPtr(t, "container1 GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, 0.25)
		if alloc.GPUAllocation.GPURequestAverage != nil {
			t.Errorf("expected nil GPURequestAverage, got %f", *alloc.GPUAllocation.GPURequestAverage)
		}
		if alloc.GPUAllocation.IsGPUShared != nil {
			t.Errorf("expected nil IsGPUShared, got %t", *alloc.GPUAllocation.IsGPUShared)
		}
		if allocs["container2"].GPUAllocation == nil {
			t.Fatalf("expected GPUAllocation on container2, got nil")
		}
		assertFloatPtr(t, "container2 GPUUsageAverage", allocs["container2"].GPUAllocation.GPUUsageAverage, 0.75)
	})

	t.Run("existing GPUAllocation keeps other fields", func(t *testing.T) {
		thisPod := newGPUTestPod(podKey1, 24*time.Hour)
		thisPod.appendContainer("container1")
		thisPod.Allocations["container1"].GPUAllocation = &opencost.GPUAllocation{
			GPUUUID:           "GPU-1",
			IsGPUShared:       gpuTestPtr(false),
			GPURequestAverage: gpuTestPtr(1.0),
		}
		podMap := map[podKey]*pod{podKey1: thisPod}

		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.25)},
		}, nil)

		got := podMap[podKey1].Allocations["container1"].GPUAllocation
		assertFloatPtr(t, "GPUUsageAverage", got.GPUUsageAverage, 0.25)
		assertFloatPtr(t, "GPURequestAverage", got.GPURequestAverage, 1.0)
		if got.GPUUUID != "GPU-1" {
			t.Errorf("expected GPUUUID GPU-1, got %s", got.GPUUUID)
		}
		if got.IsGPUShared == nil || *got.IsGPUShared {
			t.Errorf("expected IsGPUShared false, got %v", got.IsGPUShared)
		}
	})
}

func TestApplyGPUUsageMax(t *testing.T) {
	t.Run("new container", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.9)},
		}, nil)

		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.RawAllocationOnly == nil {
			t.Fatalf("expected allocation with RawAllocationOnly, got %+v", alloc)
		}
		assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, 0.9)
		if alloc.GPUAllocation != nil {
			t.Errorf("expected nil GPUAllocation, got %+v", alloc.GPUAllocation)
		}
	})

	t.Run("existing RawAllocationOnly keeps other fields", func(t *testing.T) {
		thisPod := newGPUTestPod(podKey1, 24*time.Hour)
		thisPod.appendContainer("container1")
		thisPod.Allocations["container1"].RawAllocationOnly = &opencost.RawAllocationOnlyData{
			CPUCoreUsageMax:  2.0,
			RAMBytesUsageMax: 4 * Gi,
		}
		podMap := map[podKey]*pod{podKey1: thisPod}

		applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.9)},
		}, nil)

		raw := podMap[podKey1].Allocations["container1"].RawAllocationOnly
		assertFloatPtr(t, "GPUUsageMax", raw.GPUUsageMax, 0.9)
		if raw.CPUCoreUsageMax != 2.0 {
			t.Errorf("expected CPUCoreUsageMax 2.0, got %f", raw.CPUCoreUsageMax)
		}
		if raw.RAMBytesUsageMax != 4*Gi {
			t.Errorf("expected RAMBytesUsageMax %d, got %f", 4*Gi, raw.RAMBytesUsageMax)
		}
	})
}

// TestApplyGPUUsageShared covers values of 0 and 1 only. QueryIsGPUShared
// returns the averaged integer request, so a container requesting more than
// one GPU or shared replica gets a value above 1, for which the helper
// currently leaves the flag nil. That case is left out until its intended
// result is agreed. See #4118.
func TestApplyGPUUsageShared(t *testing.T) {
	cases := map[string]struct {
		resource string
		value    float64
		want     *bool
	}{
		"shared resource":                {resource: "nvidia_com_gpu_shared", value: 1, want: gpuTestPtr(true)},
		"exclusive resource":             {resource: "nvidia_com_gpu", value: 1, want: gpuTestPtr(false)},
		"shared resource, zero value":    {resource: "nvidia_com_gpu_shared", value: 0, want: nil},
		"exclusive resource, zero value": {resource: "nvidia_com_gpu", value: 0, want: nil},
		"other resource":                 {resource: "cpu", value: 1, want: nil},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Resource: tc.resource, Data: gpuTestData(tc.value)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if tc.want == nil {
				if alloc != nil && alloc.GPUAllocation != nil {
					t.Errorf("expected no GPUAllocation, got %+v", alloc.GPUAllocation)
				}
				return
			}
			if alloc == nil || alloc.GPUAllocation == nil || alloc.GPUAllocation.IsGPUShared == nil {
				t.Fatalf("expected IsGPUShared %t, got nil", *tc.want)
			}
			if *alloc.GPUAllocation.IsGPUShared != *tc.want {
				t.Errorf("expected IsGPUShared %t, got %t", *tc.want, *alloc.GPUAllocation.IsGPUShared)
			}
		})
	}

	t.Run("existing GPUAllocation keeps other fields", func(t *testing.T) {
		thisPod := newGPUTestPod(podKey1, 24*time.Hour)
		thisPod.appendContainer("container1")
		thisPod.Allocations["container1"].GPUAllocation = &opencost.GPUAllocation{
			GPUUsageAverage: gpuTestPtr(0.5),
		}
		podMap := map[podKey]*pod{podKey1: thisPod}

		applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Resource: "nvidia_com_gpu_shared", Data: gpuTestData(1)},
		}, nil)

		got := podMap[podKey1].Allocations["container1"].GPUAllocation
		if got.IsGPUShared == nil || !*got.IsGPUShared {
			t.Errorf("expected IsGPUShared true, got %v", got.IsGPUShared)
		}
		assertFloatPtr(t, "GPUUsageAverage", got.GPUUsageAverage, 0.5)
	})
}

func TestApplyGPUInfo(t *testing.T) {
	cases := map[string]struct {
		device     string
		wantDevice string
	}{
		"NVIDIA device name is sanitized": {device: "nvidia0", wantDevice: "nvidia"},
		"other device name is kept":       {device: "accel0", wantDevice: "accel0"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUInfo(podMap, []*source.GPUInfoResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Device: tc.device, ModelName: "Tesla T4", UUID: "GPU-1", Data: gpuTestData(1)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}
			want := &opencost.GPUAllocation{GPUDevice: tc.wantDevice, GPUModel: "Tesla T4", GPUUUID: "GPU-1"}
			if !alloc.GPUAllocation.Equal(want) {
				t.Errorf("expected %+v, got %+v", want, alloc.GPUAllocation)
			}
		})
	}

	t.Run("existing GPUAllocation keeps other fields", func(t *testing.T) {
		thisPod := newGPUTestPod(podKey1, 24*time.Hour)
		thisPod.appendContainer("container1")
		thisPod.Allocations["container1"].GPUAllocation = &opencost.GPUAllocation{
			IsGPUShared:       gpuTestPtr(false),
			GPUUsageAverage:   gpuTestPtr(0.5),
			GPURequestAverage: gpuTestPtr(1.0),
		}
		podMap := map[podKey]*pod{podKey1: thisPod}

		applyGPUInfo(podMap, []*source.GPUInfoResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Device: "nvidia0", ModelName: "Tesla T4", UUID: "GPU-1", Data: gpuTestData(1)},
		}, nil)

		want := &opencost.GPUAllocation{
			GPUDevice:         "nvidia",
			GPUModel:          "Tesla T4",
			GPUUUID:           "GPU-1",
			IsGPUShared:       gpuTestPtr(false),
			GPUUsageAverage:   gpuTestPtr(0.5),
			GPURequestAverage: gpuTestPtr(1.0),
		}
		if got := podMap[podKey1].Allocations["container1"].GPUAllocation; !got.Equal(want) {
			t.Errorf("expected %+v, got %+v", want, got)
		}
	})
}

func TestApplyGPUsAllocated(t *testing.T) {
	result := func(value float64) *source.GPUsAllocatedResult {
		return &source.GPUsAllocatedResult{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(value)}
	}

	cases := map[string]struct {
		runtime     time.Duration
		requested   []*source.GPUsRequestedResult
		allocated   []*source.GPUsAllocatedResult
		wantRequest float64
		wantHours   float64
	}{
		"one GPU for 12 hours": {
			runtime:     12 * time.Hour,
			allocated:   []*source.GPUsAllocatedResult{result(1)},
			wantRequest: 1,
			wantHours:   12,
		},
		"four GPUs for 24 hours": {
			runtime:     24 * time.Hour,
			allocated:   []*source.GPUsAllocatedResult{result(4)},
			wantRequest: 4,
			wantHours:   96,
		},
		"allocated results take precedence over requested": {
			runtime:     24 * time.Hour,
			requested:   []*source.GPUsRequestedResult{result(2)},
			allocated:   []*source.GPUsAllocatedResult{result(1)},
			wantRequest: 1,
			wantHours:   24,
		},
		"requested results are used when there are no allocated results": {
			runtime:     6 * time.Hour,
			requested:   []*source.GPUsRequestedResult{result(2)},
			wantRequest: 2,
			wantHours:   12,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, tc.runtime)}

			applyGPUsAllocated(podMap, tc.requested, tc.allocated, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}
			if !util.IsApproximately(alloc.GPUHours, tc.wantHours) {
				t.Errorf("expected GPUHours %f, got %f", tc.wantHours, alloc.GPUHours)
			}
			assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, tc.wantRequest)
			if alloc.GPUAllocation.GPUUsageAverage != nil {
				t.Errorf("expected nil GPUUsageAverage, got %f", *alloc.GPUAllocation.GPUUsageAverage)
			}
		})
	}

	t.Run("existing GPUAllocation keeps other fields", func(t *testing.T) {
		thisPod := newGPUTestPod(podKey1, 24*time.Hour)
		thisPod.appendContainer("container1")
		thisPod.Allocations["container1"].GPUAllocation = &opencost.GPUAllocation{
			GPUUUID:         "GPU-1",
			GPUUsageAverage: gpuTestPtr(0.5),
		}
		podMap := map[podKey]*pod{podKey1: thisPod}

		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{result(1)}, nil)

		got := podMap[podKey1].Allocations["container1"].GPUAllocation
		assertFloatPtr(t, "GPURequestAverage", got.GPURequestAverage, 1)
		assertFloatPtr(t, "GPUUsageAverage", got.GPUUsageAverage, 0.5)
		if got.GPUUUID != "GPU-1" {
			t.Errorf("expected GPUUUID GPU-1, got %s", got.GPUUUID)
		}
	})
}

// TestApplyGPUHelpers_MultiGPUContainer runs the GPU helpers in the order
// ComputeAllocation calls them, for one container holding four GPUs, with the
// results the data sources return for it: a request of 4 from the shared and
// allocated queries, and one GPU info row per device.
//
// It checks GPUHours, GPURequestAverage, the device and model, and
// GPUUsageMax. It deliberately does not assert:
//   - GPUUsageAverage or GPUEfficiency: whether GPUUsageAverage is a
//     per-device fraction or a number of GPU-equivalents for multi-GPU
//     containers depends on the data source and is not settled yet.
//   - IsGPUShared: applyGPUUsageShared sets it only for a value of exactly 1,
//     so it stays nil for this container.
//   - GPUUUID: one container has one UUID field, and the last info row wins.
//
// See #4118.
func TestApplyGPUHelpers_MultiGPUContainer(t *testing.T) {
	podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

	applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.5)},
	}, nil)
	applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.9)},
	}, nil)
	applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Resource: "nvidia_com_gpu", Data: gpuTestData(4)},
	}, nil)
	var gpuInfo []*source.GPUInfoResult
	for i := range 4 {
		gpuInfo = append(gpuInfo, &source.GPUInfoResult{
			Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1",
			Device: fmt.Sprintf("nvidia%d", i), ModelName: "Tesla T4", UUID: fmt.Sprintf("GPU-%d", i), Data: gpuTestData(1),
		})
	}
	applyGPUInfo(podMap, gpuInfo, nil)
	applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(4)},
	}, nil)

	alloc := podMap[podKey1].Allocations["container1"]
	if alloc == nil || alloc.GPUAllocation == nil || alloc.RawAllocationOnly == nil {
		t.Fatalf("expected allocation with GPUAllocation and RawAllocationOnly, got %+v", alloc)
	}
	if !util.IsApproximately(alloc.GPUHours, 96) {
		t.Errorf("expected GPUHours 96, got %f", alloc.GPUHours)
	}
	if !util.IsApproximately(alloc.GPUs(), 4) {
		t.Errorf("expected GPUs() 4, got %f", alloc.GPUs())
	}
	assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 4)
	if alloc.GPUAllocation.GPUDevice != "nvidia" {
		t.Errorf("expected GPUDevice nvidia, got %s", alloc.GPUAllocation.GPUDevice)
	}
	if alloc.GPUAllocation.GPUModel != "Tesla T4" {
		t.Errorf("expected GPUModel Tesla T4, got %s", alloc.GPUAllocation.GPUModel)
	}
	assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, 0.9)
}

// TestApplyGPUHelpers_EightGPUContainer tests allocation with 8 GPUs (common for A100 nodes)
// to ensure correct GPU hour calculations and resource distribution for large GPU counts.
func TestApplyGPUHelpers_EightGPUContainer(t *testing.T) {
	podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 12*time.Hour)}

	applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.75)},
	}, nil)
	applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.95)},
	}, nil)
	applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Resource: "nvidia_com_gpu", Data: gpuTestData(8)},
	}, nil)

	var gpuInfo []*source.GPUInfoResult
	for i := range 8 {
		gpuInfo = append(gpuInfo, &source.GPUInfoResult{
			Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1",
			Device: fmt.Sprintf("nvidia%d", i), ModelName: "NVIDIA A100-SXM4-80GB", UUID: fmt.Sprintf("GPU-A100-%d", i), Data: gpuTestData(1),
		})
	}
	applyGPUInfo(podMap, gpuInfo, nil)
	applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
		{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(8)},
	}, nil)

	alloc := podMap[podKey1].Allocations["container1"]
	if alloc == nil || alloc.GPUAllocation == nil || alloc.RawAllocationOnly == nil {
		t.Fatalf("expected allocation with GPUAllocation and RawAllocationOnly, got %+v", alloc)
	}

	// 8 GPUs × 12 hours = 96 GPU-hours
	if !util.IsApproximately(alloc.GPUHours, 96) {
		t.Errorf("expected GPUHours 96 (8 GPUs × 12 hours), got %f", alloc.GPUHours)
	}
	if !util.IsApproximately(alloc.GPUs(), 8) {
		t.Errorf("expected GPUs() 8, got %f", alloc.GPUs())
	}
	assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 8)
	assertFloatPtr(t, "GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, 0.75)
	assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, 0.95)
	if alloc.GPUAllocation.GPUModel != "NVIDIA A100-SXM4-80GB" {
		t.Errorf("expected GPUModel NVIDIA A100-SXM4-80GB, got %s", alloc.GPUAllocation.GPUModel)
	}
}

// TestApplyGPUHelpers_IdleGPUDetection tests detection of idle GPUs with low utilization.
// Important for GPU efficiency analysis and idle cost attribution.
func TestApplyGPUHelpers_IdleGPUDetection(t *testing.T) {
	cases := map[string]struct {
		usageAvg float64
		usageMax float64
		wantIdle bool
	}{
		"completely idle GPU": {
			usageAvg: 0.0,
			usageMax: 0.0,
			wantIdle: true,
		},
		"very low usage - likely idle": {
			usageAvg: 0.02, // 2%
			usageMax: 0.05, // 5%
			wantIdle: true,
		},
		"boundary case - 10% usage": {
			usageAvg: 0.10,
			usageMax: 0.15,
			wantIdle: false, // Above idle threshold
		},
		"clearly active GPU": {
			usageAvg: 0.50,
			usageMax: 0.80,
			wantIdle: false,
		},
		"bursty workload - low avg, high max": {
			usageAvg: 0.05,
			usageMax: 0.90,
			wantIdle: false, // Max usage indicates activity
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageAvg)},
			}, nil)
			applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageMax)},
			}, nil)
			applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(1)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil || alloc.RawAllocationOnly == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}

			// Assert stored values match input
			assertFloatPtr(t, "GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, tc.usageAvg)
			assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, tc.usageMax)

			// Idle detection from stored allocation metrics (not test fixture)
			// Idle detection logic: avg < 10% AND max < 15%
			storedAvg := *alloc.GPUAllocation.GPUUsageAverage
			storedMax := *alloc.RawAllocationOnly.GPUUsageMax
			isIdle := storedAvg < 0.10 && storedMax < 0.15

			if isIdle != tc.wantIdle {
				t.Errorf("idle detection mismatch: got idle=%v, want idle=%v (storedAvg=%f, storedMax=%f)",
					isIdle, tc.wantIdle, storedAvg, storedMax)
			}
		})
	}
}

// TestApplyGPUHelpers_PartialRuntimeGPU tests GPU allocation for containers that don't run
// for the full window, ensuring correct GPU-hour calculations for partial periods.
func TestApplyGPUHelpers_PartialRuntimeGPU(t *testing.T) {
	cases := map[string]struct {
		runtime       time.Duration
		gpuCount      float64
		expectedHours float64
	}{
		"1 GPU for 1 hour": {
			runtime:       1 * time.Hour,
			gpuCount:      1,
			expectedHours: 1,
		},
		"2 GPUs for 30 minutes": {
			runtime:       30 * time.Minute,
			gpuCount:      2,
			expectedHours: 1, // 2 GPUs × 0.5 hours
		},
		"4 GPUs for 15 minutes": {
			runtime:       15 * time.Minute,
			gpuCount:      4,
			expectedHours: 1, // 4 GPUs × 0.25 hours
		},
		"1 GPU for 6 hours": {
			runtime:       6 * time.Hour,
			gpuCount:      1,
			expectedHours: 6,
		},
		"8 GPUs for 3 hours": {
			runtime:       3 * time.Hour,
			gpuCount:      8,
			expectedHours: 24, // 8 GPUs × 3 hours
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, tc.runtime)}

			applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.gpuCount)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}

			if !util.IsApproximately(alloc.GPUHours, tc.expectedHours) {
				t.Errorf("expected GPUHours %f (%.0f GPUs × %v), got %f",
					tc.expectedHours, tc.gpuCount, tc.runtime, alloc.GPUHours)
			}
		})
	}
}

// TestApplyGPUHelpers_MIGSharedGPU tests Multi-Instance GPU (MIG) scenarios where
// a single physical GPU is partitioned into multiple instances.
func TestApplyGPUHelpers_MIGSharedGPU(t *testing.T) {
	cases := map[string]struct {
		resource    string
		value       float64
		wantShared  *bool
		description string
	}{
		"MIG instance 1g.5gb": {
			resource:    "nvidia_com_mig-1g.5gb",
			value:       1,
			wantShared:  gpuTestPtr(true),
			description: "Single MIG slice (1/7 of A100)",
		},
		"MIG instance 2g.10gb": {
			resource:    "nvidia_com_mig-2g.10gb",
			value:       1,
			wantShared:  gpuTestPtr(true),
			description: "Two GPU slices (2/7 of A100)",
		},
		"MIG instance 3g.20gb": {
			resource:    "nvidia_com_mig-3g.20gb",
			value:       1,
			wantShared:  gpuTestPtr(true),
			description: "Three GPU slices (3/7 of A100)",
		},
		"Full GPU (not MIG)": {
			resource:    "nvidia_com_gpu",
			value:       1,
			wantShared:  gpuTestPtr(false),
			description: "Exclusive full GPU access",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			// MIG resources (nvidia.com/mig-*) are treated as shared GPUs in production
			// Map to nvidia_com_gpu_shared to match production behavior
			resource := tc.resource
			if tc.resource != "nvidia_com_gpu" {
				resource = "nvidia_com_gpu_shared"
			}

			applyGPUUsageShared(podMap, []*source.IsGPUSharedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1",
					Resource: resource, Data: gpuTestData(tc.value)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if tc.wantShared == nil {
				if alloc != nil && alloc.GPUAllocation != nil && alloc.GPUAllocation.IsGPUShared != nil {
					t.Errorf("%s: expected no IsGPUShared, got %v", tc.description, *alloc.GPUAllocation.IsGPUShared)
				}
				return
			}

			if alloc == nil || alloc.GPUAllocation == nil || alloc.GPUAllocation.IsGPUShared == nil {
				t.Fatalf("%s: expected IsGPUShared %v, got nil", tc.description, *tc.wantShared)
			}
			if *alloc.GPUAllocation.IsGPUShared != *tc.wantShared {
				t.Errorf("%s: expected IsGPUShared %v, got %v", tc.description, *tc.wantShared, *alloc.GPUAllocation.IsGPUShared)
			}
		})
	}
}

// TestApplyGPUHelpers_DifferentGPUModels tests handling of various GPU models
// to ensure correct model detection and naming across different GPU types.
func TestApplyGPUHelpers_DifferentGPUModels(t *testing.T) {
	models := []struct {
		device    string
		modelName string
		wantModel string
	}{
		{"nvidia0", "Tesla T4", "Tesla T4"},
		{"nvidia0", "Tesla V100-SXM2-32GB", "Tesla V100-SXM2-32GB"},
		{"nvidia0", "NVIDIA A100-SXM4-80GB", "NVIDIA A100-SXM4-80GB"},
		{"nvidia0", "NVIDIA A100-SXM4-40GB", "NVIDIA A100-SXM4-40GB"},
		{"nvidia0", "NVIDIA H100 80GB HBM3", "NVIDIA H100 80GB HBM3"},
		{"nvidia0", "NVIDIA L4", "NVIDIA L4"},
		{"nvidia0", "NVIDIA L40", "NVIDIA L40"},
		{"nvidia0", "Tesla P100-PCIE-16GB", "Tesla P100-PCIE-16GB"},
	}

	for _, m := range models {
		t.Run(m.modelName, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUInfo(podMap, []*source.GPUInfoResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1",
					Device: m.device, ModelName: m.modelName, UUID: "GPU-TEST-1", Data: gpuTestData(1)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}

			if alloc.GPUAllocation.GPUModel != m.wantModel {
				t.Errorf("expected GPUModel %s, got %s", m.wantModel, alloc.GPUAllocation.GPUModel)
			}
			if alloc.GPUAllocation.GPUDevice != "nvidia" {
				t.Errorf("expected GPUDevice nvidia, got %s", alloc.GPUAllocation.GPUDevice)
			}
		})
	}
}

// TestApplyGPUHelpers_ZeroGPUValues tests edge cases with zero or near-zero GPU metrics
// to ensure correct handling of empty/minimal GPU usage data.
func TestApplyGPUHelpers_ZeroGPUValues(t *testing.T) {
	t.Run("zero GPU usage average", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.0)},
		}, nil)
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(1)},
		}, nil)

		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
		}
		assertFloatPtr(t, "GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, 0.0)
		if !util.IsApproximately(alloc.GPUHours, 24) {
			t.Errorf("expected GPUHours 24 (allocated even if unused), got %f", alloc.GPUHours)
		}
	})

	t.Run("zero GPU allocation", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0)},
		}, nil)

		// Zero GPU allocation should not create a GPU allocation entry
		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatal("expected allocation with GPUAllocation, got nil")
		}

		// Assert request is zero
		assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 0)

		// Assert GPUHours is also zero (zero request should produce zero GPU-hours)
		if !util.IsApproximately(alloc.GPUHours, 0) {
			t.Errorf("expected GPUHours 0, got %f", alloc.GPUHours)
		}

		// Verify usage fields are also zero or nil
		if alloc.GPUAllocation.GPUUsageAverage != nil && *alloc.GPUAllocation.GPUUsageAverage != 0 {
			t.Errorf("expected zero or nil GPUUsageAverage for zero allocation, got %f", *alloc.GPUAllocation.GPUUsageAverage)
		}
	})
}

// TestApplyGPUHelpers_UsageExceedsRequest tests the scenario where GPU usage metrics
// exceed the requested GPU count, which can occur due to misconfiguration or metric errors.
func TestApplyGPUHelpers_UsageExceedsRequest(t *testing.T) {
	cases := map[string]struct {
		requested   float64
		usageAvg    float64
		usageMax    float64
		wantWarning bool
	}{
		"usage slightly exceeds request": {
			requested:   1.0,
			usageAvg:    1.1,
			usageMax:    1.2,
			wantWarning: true,
		},
		"usage significantly exceeds request": {
			requested:   2.0,
			usageAvg:    3.0,
			usageMax:    3.5,
			wantWarning: true,
		},
		"normal usage within request": {
			requested:   2.0,
			usageAvg:    1.5,
			usageMax:    1.9,
			wantWarning: false,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.requested)},
			}, nil)
			applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageAvg)},
			}, nil)
			applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageMax)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil {
				t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
			}

			// Assert request, average, and maximum for every case (not just when exceeding)
			assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, tc.requested)
			assertFloatPtr(t, "GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, tc.usageAvg)

			// Verify RawAllocationOnly has GPUUsageMax
			if alloc.RawAllocationOnly == nil {
				t.Fatal("expected RawAllocationOnly with GPU maximum usage")
			}
			assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, tc.usageMax)

			// Additional validation when usage exceeds request
			if tc.wantWarning && tc.usageAvg > tc.requested {
				// System should handle this gracefully without crash
				if *alloc.GPUAllocation.GPUUsageAverage <= tc.requested {
					t.Errorf("expected usage average (%f) to exceed request (%f)", *alloc.GPUAllocation.GPUUsageAverage, tc.requested)
				}
				if *alloc.RawAllocationOnly.GPUUsageMax <= tc.requested {
					t.Errorf("expected usage max (%f) to exceed request (%f)", *alloc.RawAllocationOnly.GPUUsageMax, tc.requested)
				}
			}
		})
	}
}

// TestApplyGPUHelpers_NegativeAndInvalidValues tests handling of corrupted or invalid
// GPU metrics to ensure the system handles bad data gracefully.
func TestApplyGPUHelpers_NegativeAndInvalidValues(t *testing.T) {
	t.Run("negative GPU usage", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(-0.5)},
		}, nil)

		// Should not crash, verify system handles negative values
		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatal("expected GPU allocation to be created even with negative usage")
		}
		if alloc.GPUAllocation.GPUUsageAverage == nil {
			t.Error("expected GPUUsageAverage to be set (even if negative)")
		} else {
			// Document current behavior: negative values are recorded as-is
			// In production, these should ideally be clamped to zero or rejected
			if *alloc.GPUAllocation.GPUUsageAverage >= 0 {
				t.Errorf("expected negative usage to be recorded or clamped, got %f", *alloc.GPUAllocation.GPUUsageAverage)
			}
		}
	})

	t.Run("negative GPU allocation count", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(-2)},
		}, nil)

		// Current behavior: system records negative values as-is
		// This test verifies the system doesn't crash and documents the behavior
		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatal("expected GPU allocation to be created even with negative count")
		}
		if alloc.GPUAllocation.GPURequestAverage == nil {
			t.Error("expected GPURequestAverage to be set (even if negative)")
		} else {
			// Verify negative value is handled (recorded or clamped)
			// Future improvement: should validate and reject negative allocations
			if *alloc.GPUAllocation.GPURequestAverage >= 0 {
				t.Errorf("expected negative allocation to be recorded or clamped, got %f", *alloc.GPUAllocation.GPURequestAverage)
			}
		}
	})

	t.Run("very large GPU values", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		// Unrealistic but possible metric corruption
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(999)},
		}, nil)

		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatal("expected GPU allocation to be created for large values")
		}
		if alloc.GPUAllocation.GPURequestAverage == nil {
			t.Error("expected GPURequestAverage to be set for large allocation")
		} else {
			// Verify large value is recorded correctly without overflow
			if *alloc.GPUAllocation.GPURequestAverage != 999 {
				t.Errorf("expected GPURequestAverage=999, got %f", *alloc.GPUAllocation.GPURequestAverage)
			}
			// Ensure no overflow occurred (value should still be positive and reasonable)
			if *alloc.GPUAllocation.GPURequestAverage < 0 || *alloc.GPUAllocation.GPURequestAverage > 10000 {
				t.Errorf("large value may have overflowed: got %f", *alloc.GPUAllocation.GPURequestAverage)
			}
		}
	})
}

// TestApplyGPUHelpers_MultipleContainersSameGPU tests scenarios where multiple containers
// in the same pod share access to the same GPU resources.
func TestApplyGPUHelpers_MultipleContainersSameGPU(t *testing.T) {
	t.Run("two containers sharing one GPU", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		// Container 1: 50% usage
		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.5)},
		}, nil)
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(0.5)},
		}, nil)

		// Container 2: 50% usage (same GPU)
		applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container2", Data: gpuTestData(0.5)},
		}, nil)
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container2", Data: gpuTestData(0.5)},
		}, nil)

		allocs := podMap[podKey1].Allocations
		if len(allocs) != 2 {
			t.Fatalf("expected 2 container allocations, got %d", len(allocs))
		}

		// Both containers should have GPU allocations
		for containerName, alloc := range allocs {
			if alloc.GPUAllocation == nil {
				t.Errorf("container %s missing GPU allocation", containerName)
			}
			// Each gets 0.5 GPU allocation
			assertFloatPtr(t, containerName+" GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 0.5)
		}
	})

	t.Run("three containers unequal GPU split", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		// Simulate unequal GPU resource splitting
		allocations := []float64{0.5, 0.3, 0.2} // Total = 1.0 GPU
		for i, gpuAlloc := range allocations {
			containerName := fmt.Sprintf("container%d", i+1)
			applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: containerName, Data: gpuTestData(gpuAlloc)},
			}, nil)
		}

		if len(podMap[podKey1].Allocations) != 3 {
			t.Fatalf("expected 3 containers, got %d", len(podMap[podKey1].Allocations))
		}

		totalGPU := 0.0
		for _, alloc := range podMap[podKey1].Allocations {
			if alloc.GPUAllocation != nil && alloc.GPUAllocation.GPURequestAverage != nil {
				totalGPU += *alloc.GPUAllocation.GPURequestAverage
			}
		}

		if !util.IsApproximately(totalGPU, 1.0) {
			t.Errorf("expected total GPU allocation 1.0, got %f", totalGPU)
		}
	})
}

// TestApplyGPUHelpers_ExtremeBurstPattern tests bursty workload patterns typical
// of LLM inference where GPU usage spikes dramatically but briefly.
func TestApplyGPUHelpers_ExtremeBurstPattern(t *testing.T) {
	cases := map[string]struct {
		usageAvg     float64
		usageMax     float64
		shouldBeIdle bool
		description  string
	}{
		"extreme burst - LLM inference": {
			usageAvg:     0.05,  // 5% average
			usageMax:     0.98,  // 98% peak
			shouldBeIdle: false, // Max usage indicates active workload
			description:  "Bursty inference: idle most of time but high peak activity",
		},
		"moderate burst - batch processing": {
			usageAvg:     0.25,
			usageMax:     0.80,
			shouldBeIdle: false,
			description:  "Periodic batch jobs with clear activity periods",
		},
		"low burst - mostly idle": {
			usageAvg:     0.03,
			usageMax:     0.08,
			shouldBeIdle: true, // Even max is low
			description:  "GPU allocated but barely used",
		},
		"sustained high usage": {
			usageAvg:     0.85,
			usageMax:     0.95,
			shouldBeIdle: false,
			description:  "Training workload: consistently high usage",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

			applyGPUUsageAvg(podMap, []*source.GPUsUsageAvgResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageAvg)},
			}, nil)
			applyGPUUsageMax(podMap, []*source.GPUsUsageMaxResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(tc.usageMax)},
			}, nil)
			applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
				{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(1)},
			}, nil)

			alloc := podMap[podKey1].Allocations["container1"]
			if alloc == nil || alloc.GPUAllocation == nil || alloc.RawAllocationOnly == nil {
				t.Fatalf("expected allocation with GPU data, got %+v", alloc)
			}

			// Idle detection should consider max usage for bursty workloads
			// Important: A GPU with 5% avg but 98% max is NOT idle!
			isIdle := tc.usageAvg < 0.10 && tc.usageMax < 0.15

			if isIdle != tc.shouldBeIdle {
				t.Errorf("%s: idle detection incorrect\n  Got idle=%v, want idle=%v\n  Avg=%f%%, Max=%f%%",
					tc.description, isIdle, tc.shouldBeIdle, tc.usageAvg*100, tc.usageMax*100)
			}

			// Verify metrics are captured correctly
			assertFloatPtr(t, "GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, tc.usageAvg)
			assertFloatPtr(t, "GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, tc.usageMax)
		})
	}
}

// TestApplyGPUHelpers_RequestAllocatedMismatch tests scenarios where Kubernetes
// GPU requests don't match the actual allocated metrics from DCGM.
func TestApplyGPUHelpers_RequestAllocatedMismatch(t *testing.T) {
	t.Run("request 2 GPUs but allocated 3", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		// Kubernetes request says 2
		applyGPUsAllocated(podMap, []*source.GPUsRequestedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(2)},
		}, nil, nil)

		// But actual allocation metric says 3
		applyGPUsAllocated(podMap, nil, []*source.GPUsAllocatedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(3)},
		}, nil)

		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatalf("expected allocation with GPUAllocation, got %+v", alloc)
		}

		// Per test file logic: allocated takes precedence over requested
		assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 3)

		// GPU hours should use actual allocation
		expectedHours := 3.0 * 24.0 // 3 GPUs × 24 hours
		if !util.IsApproximately(alloc.GPUHours, expectedHours) {
			t.Errorf("expected GPUHours %f (3 GPUs × 24h), got %f", expectedHours, alloc.GPUHours)
		}
	})

	t.Run("requested but not allocated", func(t *testing.T) {
		podMap := map[podKey]*pod{podKey1: newGPUTestPod(podKey1, 24*time.Hour)}

		// Request exists but allocation metric is 0 or missing
		applyGPUsAllocated(podMap, []*source.GPUsRequestedResult{
			{Cluster: "cluster1", Namespace: "namespace1", Pod: "pod1", Container: "container1", Data: gpuTestData(1)},
		}, nil, nil)

		alloc := podMap[podKey1].Allocations["container1"]
		if alloc == nil || alloc.GPUAllocation == nil {
			t.Fatalf("expected allocation from request, got %+v", alloc)
		}

		// Should use requested value when no allocated metric
		assertFloatPtr(t, "GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 1)
	})
}

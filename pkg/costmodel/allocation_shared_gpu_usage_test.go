package costmodel

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/util"
)

// sharedGPUPod is one container on a time-sliced or dedicated GPU.
// usageAvg and usageMax are nil when dcgm-exporter emitted no series for the pod.
type sharedGPUPod struct {
	name     string
	request  float64
	usageAvg *float64
	usageMax *float64
}

func applySharedGPUWindow(pods []sharedGPUPod) map[podKey]*pod {
	podMap := make(map[podKey]*pod, len(pods))
	var usageAvg []*source.GPUsUsageAvgResult
	var usageMax []*source.GPUsUsageMaxResult
	var allocated []*source.GPUsAllocatedResult

	for _, p := range pods {
		key := newPodKey("cluster1", "inference", p.name)
		podMap[key] = newGPUTestPod(key, 24*time.Hour)
		allocated = append(allocated, &source.GPUsAllocatedResult{
			Cluster: "cluster1", Namespace: "inference", Pod: p.name, Container: "server",
			Data: gpuTestData(p.request),
		})
		if p.usageAvg != nil {
			usageAvg = append(usageAvg, &source.GPUsUsageAvgResult{
				Cluster: "cluster1", Namespace: "inference", Pod: p.name, Container: "server",
				Data: gpuTestData(*p.usageAvg),
			})
		}
		if p.usageMax != nil {
			usageMax = append(usageMax, &source.GPUsUsageMaxResult{
				Cluster: "cluster1", Namespace: "inference", Pod: p.name, Container: "server",
				Data: gpuTestData(*p.usageMax),
			})
		}
	}

	applyGPUUsageAvg(podMap, usageAvg, nil)
	applyGPUUsageMax(podMap, usageMax, nil)
	applyGPUsAllocated(podMap, nil, allocated, nil)
	scaleSharedGPUUsage(podMap)
	return podMap
}

func sharedGPUAlloc(t *testing.T, podMap map[podKey]*pod, name string) *opencost.Allocation {
	t.Helper()
	thisPod, ok := podMap[newPodKey("cluster1", "inference", name)]
	if !ok {
		t.Fatalf("missing pod %s", name)
	}
	alloc := thisPod.Allocations["server"]
	if alloc == nil || alloc.GPUAllocation == nil {
		t.Fatalf("pod %s: expected GPU allocation, got %+v", name, alloc)
	}
	return alloc
}

func TestScaleSharedGPUUsage(t *testing.T) {
	deviceUsage := 0.80
	deviceMax := 0.90

	t.Run("two pods sharing a device", func(t *testing.T) {
		podMap := applySharedGPUWindow([]sharedGPUPod{
			{name: "vllm-0", request: 0.5, usageAvg: gpuTestPtr(deviceUsage), usageMax: gpuTestPtr(deviceMax)},
			{name: "vllm-1", request: 0.5, usageAvg: gpuTestPtr(deviceUsage), usageMax: gpuTestPtr(deviceMax)},
		})

		var usageSum float64
		for _, name := range []string{"vllm-0", "vllm-1"} {
			alloc := sharedGPUAlloc(t, podMap, name)
			assertFloatPtr(t, name+" GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 0.5)
			assertFloatPtr(t, name+" GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, 0.40)
			if alloc.RawAllocationOnly == nil {
				t.Fatalf("%s: expected GPUUsageMax", name)
			}
			assertFloatPtr(t, name+" GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, 0.45)
			if got := alloc.GPUEfficiency(); !util.IsApproximately(got, deviceUsage) {
				t.Errorf("%s: gpuEfficiency %f, want %f", name, got, deviceUsage)
			}
			usageSum += *alloc.GPUAllocation.GPUUsageAverage
		}
		if usageSum > deviceUsage+1e-9 {
			t.Errorf("usage sum %f exceeds device usage %f", usageSum, deviceUsage)
		}
	})

	t.Run("four pods sharing a device", func(t *testing.T) {
		pods := make([]sharedGPUPod, 4)
		for i := range pods {
			pods[i] = sharedGPUPod{
				name:     fmt.Sprintf("vllm-%d", i),
				request:  0.25,
				usageAvg: gpuTestPtr(deviceUsage),
				usageMax: gpuTestPtr(deviceMax),
			}
		}
		podMap := applySharedGPUWindow(pods)

		var usageSum float64
		for i := range pods {
			name := pods[i].name
			alloc := sharedGPUAlloc(t, podMap, name)
			assertFloatPtr(t, name+" GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 0.25)
			assertFloatPtr(t, name+" GPUUsageAverage", alloc.GPUAllocation.GPUUsageAverage, 0.20)
			if alloc.RawAllocationOnly == nil {
				t.Fatalf("%s: expected GPUUsageMax", name)
			}
			assertFloatPtr(t, name+" GPUUsageMax", alloc.RawAllocationOnly.GPUUsageMax, 0.225)
			if got := alloc.GPUEfficiency(); !util.IsApproximately(got, deviceUsage) {
				t.Errorf("%s: gpuEfficiency %f, want %f", name, got, deviceUsage)
			}
			if *alloc.GPUAllocation.GPUUsageAverage > *alloc.GPUAllocation.GPURequestAverage {
				t.Errorf("%s: usage %f exceeds share %f", name, *alloc.GPUAllocation.GPUUsageAverage, *alloc.GPUAllocation.GPURequestAverage)
			}
			usageSum += *alloc.GPUAllocation.GPUUsageAverage
		}
		if !util.IsApproximately(usageSum, deviceUsage) {
			t.Errorf("usage sum %f, want device usage %f", usageSum, deviceUsage)
		}
	})

	t.Run("dedicated GPU is unchanged", func(t *testing.T) {
		podMap := applySharedGPUWindow([]sharedGPUPod{
			{name: "train-0", request: 1, usageAvg: gpuTestPtr(deviceUsage), usageMax: gpuTestPtr(deviceMax)},
		})
		alloc := sharedGPUAlloc(t, podMap, "train-0")
		if alloc.GPUAllocation.GPUUsageAverage == nil || *alloc.GPUAllocation.GPUUsageAverage != deviceUsage {
			t.Errorf("dedicated GPUUsageAverage = %v, want %v", alloc.GPUAllocation.GPUUsageAverage, deviceUsage)
		}
		if alloc.RawAllocationOnly == nil || alloc.RawAllocationOnly.GPUUsageMax == nil || *alloc.RawAllocationOnly.GPUUsageMax != deviceMax {
			t.Errorf("dedicated GPUUsageMax = %v, want %v", alloc.RawAllocationOnly, deviceMax)
		}
		assertFloatPtr(t, "dedicated GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 1)
	})

	t.Run("multi-GPU request is unchanged", func(t *testing.T) {
		podMap := applySharedGPUWindow([]sharedGPUPod{
			{name: "train-8", request: 4, usageAvg: gpuTestPtr(0.5), usageMax: gpuTestPtr(0.9)},
		})
		alloc := sharedGPUAlloc(t, podMap, "train-8")
		if alloc.GPUAllocation.GPUUsageAverage == nil || *alloc.GPUAllocation.GPUUsageAverage != 0.5 {
			t.Errorf("multi-GPU GPUUsageAverage = %v, want 0.5", alloc.GPUAllocation.GPUUsageAverage)
		}
		if alloc.RawAllocationOnly == nil || alloc.RawAllocationOnly.GPUUsageMax == nil || *alloc.RawAllocationOnly.GPUUsageMax != 0.9 {
			t.Errorf("multi-GPU GPUUsageMax = %v, want 0.9", alloc.RawAllocationOnly)
		}
	})

	t.Run("missing telemetry stays unobserved", func(t *testing.T) {
		podMap := applySharedGPUWindow([]sharedGPUPod{
			{name: "vllm-0", request: 0.25},
			{name: "vllm-1", request: 0.25},
			{name: "vllm-2", request: 0.25},
			{name: "vllm-3", request: 0.25},
		})
		for _, name := range []string{"vllm-0", "vllm-1", "vllm-2", "vllm-3"} {
			alloc := sharedGPUAlloc(t, podMap, name)
			assertFloatPtr(t, name+" GPURequestAverage", alloc.GPUAllocation.GPURequestAverage, 0.25)
			if alloc.GPUAllocation.GPUUsageAverage != nil {
				t.Errorf("%s: expected nil GPUUsageAverage, got %f", name, *alloc.GPUAllocation.GPUUsageAverage)
			}
			if alloc.RawAllocationOnly != nil && alloc.RawAllocationOnly.GPUUsageMax != nil {
				t.Errorf("%s: expected nil GPUUsageMax, got %f", name, *alloc.RawAllocationOnly.GPUUsageMax)
			}
			if got := alloc.GPUEfficiency(); got != 0 {
				t.Errorf("%s: gpuEfficiency %f, want 0", name, got)
			}
		}
	})

	t.Run("default dcgm mapping scales only the pod that has a series", func(t *testing.T) {
		podMap := applySharedGPUWindow([]sharedGPUPod{
			{name: "vllm-0", request: 0.25},
			{name: "vllm-1", request: 0.25},
			{name: "vllm-2", request: 0.25},
			{name: "vllm-3", request: 0.25, usageAvg: gpuTestPtr(deviceUsage), usageMax: gpuTestPtr(deviceMax)},
		})
		for _, name := range []string{"vllm-0", "vllm-1", "vllm-2"} {
			alloc := sharedGPUAlloc(t, podMap, name)
			if alloc.GPUAllocation.GPUUsageAverage != nil {
				t.Errorf("%s: expected nil GPUUsageAverage, got %f", name, *alloc.GPUAllocation.GPUUsageAverage)
			}
		}
		observed := sharedGPUAlloc(t, podMap, "vllm-3")
		assertFloatPtr(t, "vllm-3 GPUUsageAverage", observed.GPUAllocation.GPUUsageAverage, 0.20)
		if observed.RawAllocationOnly == nil {
			t.Fatal("vllm-3: expected GPUUsageMax")
		}
		assertFloatPtr(t, "vllm-3 GPUUsageMax", observed.RawAllocationOnly.GPUUsageMax, 0.225)
		if got := observed.GPUEfficiency(); !util.IsApproximately(got, deviceUsage) {
			t.Errorf("vllm-3: gpuEfficiency %f, want %f", got, deviceUsage)
		}
	})
}

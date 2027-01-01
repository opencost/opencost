package costmodel

// scaleSharedGPUUsage converts device-wide DCGM usage into each sharer's
// portion of a time-sliced GPU.
//
// container_gpu_allocation is already scaled by GPU/VGPU, so a pod that
// requests one replica of a four-way time-sliced GPU has GPURequestAverage
// 0.25. QueryGPUsUsageAvg and QueryGPUsUsageMax still return
// DCGM_FI_PROF_GR_ENGINE_ACTIVE, which is a device-wide ratio. Copying that
// ratio onto every sharer makes gpuUsageAverage add up past the device and
// makes gpuEfficiency exceed 100% (for example 0.80 / 0.25 = 3.20).
//
// When the allocated share is a fraction of a GPU, usage and usage-max are
// multiplied by that share. The sharers' usage then sums to at most the
// device's usage, and efficiency is the device ratio relative to the share.
// Pods with no usage series stay unobserved. Dedicated GPUs, whose allocated
// share is at least one GPU, are left unchanged.
//
// The collector data source feeds the same apply helpers, so this pass covers
// both Prometheus and collector allocations. DCGM query strings are unchanged.
func scaleSharedGPUUsage(podMap map[podKey]*pod) {
	for _, thisPod := range podMap {
		if thisPod == nil {
			continue
		}
		for _, alloc := range thisPod.Allocations {
			if alloc == nil || alloc.GPUAllocation == nil || alloc.GPUAllocation.GPURequestAverage == nil {
				continue
			}
			share := *alloc.GPUAllocation.GPURequestAverage
			if share <= 0 || share >= 1 {
				continue
			}
			if alloc.GPUAllocation.GPUUsageAverage != nil {
				scaled := *alloc.GPUAllocation.GPUUsageAverage * share
				alloc.GPUAllocation.GPUUsageAverage = &scaled
			}
			if alloc.RawAllocationOnly != nil && alloc.RawAllocationOnly.GPUUsageMax != nil {
				scaled := *alloc.RawAllocationOnly.GPUUsageMax * share
				alloc.RawAllocationOnly.GPUUsageMax = &scaled
			}
		}
	}
}

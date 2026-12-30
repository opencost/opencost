package costmodel

// Regression tests for GPU request extraction in ComputeCostData.
//
// With NVIDIA GPU time-slicing configured with renameByDefault: true, the
// device plugin advertises the replicas of each physical GPU under the
// renamed resource nvidia.com/gpu.shared, and workloads request that name.
// getGPUCount already understands the renamed node capacity (Case 2 reads
// nvidia.com/gpu.shared when the GPU Feature Discovery labels are present),
// but ComputeCostData only extracted nvidia.com/gpu and
// k8s.amazonaws.com/vgpu from container requests/limits, so pods requesting
// the renamed resource recorded a GPU request of 0 and were allocated no GPU
// cost even though the node's GPU/VGPU counts were correct.
//
// The primary fixture is one physical GPU time-sliced into two advertised
// replicas, with two pods requesting one replica each: each pod must record
// GPUReq = 1, and gpuAllocationForRequest (the scaling the metrics emitter
// applies) must yield 0.5 physical GPU per pod, 1.0 in total.

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/clusters"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// gpuSharedClusterMap is a minimal clusters.ClusterMap for ComputeCostData.
type gpuSharedClusterMap struct{}

func (gpuSharedClusterMap) GetClusterIDs() []string { return []string{"cluster1"} }
func (gpuSharedClusterMap) AsMap() map[string]*clusters.ClusterInfo {
	return map[string]*clusters.ClusterInfo{}
}
func (gpuSharedClusterMap) InfoFor(string) *clusters.ClusterInfo { return nil }
func (gpuSharedClusterMap) NameFor(clusterID string) string      { return clusterID }
func (gpuSharedClusterMap) NameIDFor(clusterID string) string    { return clusterID }

func gpuSharedProvider(t *testing.T) models.Provider {
	t.Helper()
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())
	confMan := config.NewConfigFileManager(storage.NewFileStorage("/"))
	p := &provider.CustomProvider{
		Config: provider.NewProviderConfig(confMan, "default.json"),
	}
	require.NoError(t, p.DownloadPricingData())
	return p
}

// gpuSharedNode builds a node advertising `advertised` units of resourceName.
// When replicas > 0 the node also carries the GPU Feature Discovery labels of
// a time-slicing node: nvidia.com/gpu.count physical GPUs and
// nvidia.com/gpu.replicas schedulable replicas per GPU.
func gpuSharedNode(name, resourceName string, advertised, physical, replicas int64) *clustercache.Node {
	n := &clustercache.Node{
		Name: name,
		UID:  types.UID("uid-" + name),
		Status: v1.NodeStatus{
			Capacity: v1.ResourceList{
				v1.ResourceCPU:                resource.MustParse("16"),
				v1.ResourceMemory:             resource.MustParse("128Gi"),
				v1.ResourceName(resourceName): *resource.NewQuantity(advertised, resource.DecimalSI),
			},
		},
	}
	if replicas > 0 {
		n.Labels = map[string]string{
			"nvidia.com/gpu.count":    fmt.Sprintf("%d", physical),
			"nvidia.com/gpu.replicas": fmt.Sprintf("%d", replicas),
		}
	}
	return n
}

type gpuSharedPodMode int

const (
	gpuSharedRequest gpuSharedPodMode = iota
	gpuSharedLimitOnly
	gpuSharedNone
)

func gpuSharedPod(name, nodeName, resourceName string, mode gpuSharedPodMode) *clustercache.Pod {
	req := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("500m"),
		v1.ResourceMemory: resource.MustParse("1Gi"),
	}
	var lim v1.ResourceList
	switch mode {
	case gpuSharedRequest:
		req[v1.ResourceName(resourceName)] = resource.MustParse("1")
	case gpuSharedLimitOnly:
		// A container may set a GPU limit with no explicit request; the
		// extraction chain has an explicit limits fallback.
		lim = v1.ResourceList{v1.ResourceName(resourceName): resource.MustParse("1")}
	case gpuSharedNone:
	}
	return &clustercache.Pod{
		UID:       types.UID("uid-" + name),
		Name:      name,
		Namespace: "gpu-shared",
		Status:    clustercache.PodStatus{Phase: v1.PodRunning},
		Spec: clustercache.PodSpec{
			NodeName: nodeName,
			Containers: []clustercache.Container{
				{
					Name: "app",
					Resources: v1.ResourceRequirements{
						Requests: req,
						Limits:   lim,
					},
				},
			},
		},
	}
}

func TestComputeCostDataGPURequests(t *testing.T) {
	end := time.Now().UTC()
	start := end.Add(-time.Hour)

	// One physical GPU advertised as two time-sliced replicas.
	timeSlicedGPU := gpuSharedNode("gpu-node-1", "nvidia.com/gpu", 2, 1, 2)
	timeSlicedShared := gpuSharedNode("gpu-node-1", "nvidia.com/gpu.shared", 2, 1, 2)
	dedicated := gpuSharedNode("gpu-node-1", "nvidia.com/gpu", 1, 1, 0)
	awsVGPU := gpuSharedNode("gpu-node-1", "k8s.amazonaws.com/vgpu", 10, 1, 0)

	cases := []struct {
		name      string
		node      *clustercache.Node
		pods      []*clustercache.Pod
		wantReq   float64 // expected GPUReq for each GPU pod
		wantAlloc float64 // expected physical allocation for each GPU pod
		wantTotal float64 // expected sum of allocations across all pods
	}{
		{
			name: "standard NVIDIA time-sliced request",
			node: timeSlicedGPU,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-a1", "gpu-node-1", "nvidia.com/gpu", gpuSharedRequest),
				gpuSharedPod("pod-a2", "gpu-node-1", "nvidia.com/gpu", gpuSharedRequest),
			},
			wantReq: 1, wantAlloc: 0.5, wantTotal: 1,
		},
		{
			name: "renamed nvidia.com/gpu.shared request",
			node: timeSlicedShared,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-b1", "gpu-node-1", "nvidia.com/gpu.shared", gpuSharedRequest),
				gpuSharedPod("pod-b2", "gpu-node-1", "nvidia.com/gpu.shared", gpuSharedRequest),
			},
			wantReq: 1, wantAlloc: 0.5, wantTotal: 1,
		},
		{
			name: "renamed nvidia.com/gpu.shared limit only",
			node: timeSlicedShared,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-b3", "gpu-node-1", "nvidia.com/gpu.shared", gpuSharedLimitOnly),
			},
			wantReq: 1, wantAlloc: 0.5, wantTotal: 0.5,
		},
		{
			name: "dedicated NVIDIA GPU",
			node: dedicated,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-d1", "gpu-node-1", "nvidia.com/gpu", gpuSharedRequest),
			},
			wantReq: 1, wantAlloc: 1, wantTotal: 1,
		},
		{
			name: "AWS vGPU",
			node: awsVGPU,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-v1", "gpu-node-1", "k8s.amazonaws.com/vgpu", gpuSharedRequest),
			},
			// No vGPU daemonset in the mock cache, so the node counts as
			// 1 GPU / 10 vGPUs and one vGPU request is 0.1 physical GPU.
			wantReq: 1, wantAlloc: 0.1, wantTotal: 0.1,
		},
		{
			name: "no GPU request",
			node: timeSlicedGPU,
			pods: []*clustercache.Pod{
				gpuSharedPod("pod-c1", "gpu-node-1", "nvidia.com/gpu", gpuSharedNone),
			},
			wantReq: 0, wantAlloc: 0, wantTotal: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cm := &CostModel{
				Cache: &clustercache.MockClusterCache{
					Nodes: []*clustercache.Node{tc.node},
					Pods:  tc.pods,
				},
				Provider:   gpuSharedProvider(t),
				DataSource: source.NewMockOpenCostDataSource(),
				ClusterMap: gpuSharedClusterMap{},
			}

			nodeCost, err := cm.GetNodeCost()
			require.NoError(t, err)
			nc, ok := nodeCost[tc.node.Name]
			require.True(t, ok, "node cost missing for %s", tc.node.Name)

			data, err := cm.ComputeCostData(start, end)
			require.NoError(t, err)

			total := 0.0
			for _, pod := range tc.pods {
				key := NewContainerMetricFromValues(pod.Namespace, pod.Name, "app", tc.node.Name, coreenv.GetClusterID()).Key()
				cd, ok := data[key]
				require.True(t, ok, "no CostData for pod %s", pod.Name)
				require.Len(t, cd.GPUReq, 1)
				gpuReq := cd.GPUReq[0].Value
				assert.InDelta(t, tc.wantReq, gpuReq, 1e-9,
					"pod %s: GPUReq diverged from expectation", pod.Name)

				alloc := gpuAllocationForRequest(gpuReq, nc)
				assert.InDelta(t, tc.wantAlloc, alloc, 1e-9,
					"pod %s: physical GPU allocation diverged from expectation", pod.Name)
				total += alloc
			}
			assert.InDelta(t, tc.wantTotal, total, 1e-9,
				"total physical GPU allocation diverged from expectation")
		})
	}
}

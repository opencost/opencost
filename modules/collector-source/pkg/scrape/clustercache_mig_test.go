package scrape

import (
	"math"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

func TestScrapePods_MIGGPUAllocation(t *testing.T) {
	// GPU Feature Discovery labels for a node with MIG_STRATEGY=mixed
	migNode := func(name, product string) *clustercache.Node {
		return &clustercache.Node{
			Name: name,
			Labels: map[string]string{
				"nvidia.com/gpu.product":  product,
				"nvidia.com/gpu.count":    "1",
				"nvidia.com/gpu.replicas": "1",
				"nvidia.com/mig.strategy": "mixed",
			},
		}
	}
	pod := func(name, node string, res v1.ResourceRequirements) *clustercache.Pod {
		return &clustercache.Pod{
			UID:       types.UID(name),
			Name:      name,
			Namespace: "ns",
			Spec: clustercache.PodSpec{
				NodeName:   node,
				Containers: []clustercache.Container{{Name: "c", Resources: res}},
			},
		}
	}
	requests := func(r v1.ResourceList) v1.ResourceRequirements { return v1.ResourceRequirements{Requests: r} }

	ccs := &ClusterCacheScraper{clusterCache: &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{
			migNode("a100", "NVIDIA-A100-SXM4-80GB"),
			migNode("a30", "NVIDIA-A30"),
			{
				Name: "a100-shared",
				Labels: map[string]string{
					"nvidia.com/gpu.product":          "NVIDIA-A100-SXM4-80GB",
					"nvidia.com/mig-1g.10gb.replicas": "4",
				},
			},
		},
	}}
	pods := []*clustercache.Pod{
		pod("one-3g", "a100", requests(v1.ResourceList{"nvidia.com/mig-3g.40gb": resource.MustParse("1")})),
		pod("two-1g", "a100", requests(v1.ResourceList{"nvidia.com/mig-1g.10gb": resource.MustParse("2")})),
		pod("mixed-profiles", "a100", requests(v1.ResourceList{
			"nvidia.com/mig-1g.10gb": resource.MustParse("1"),
			"nvidia.com/mig-2g.20gb": resource.MustParse("1"),
		})),
		pod("limits-only", "a100", v1.ResourceRequirements{Limits: v1.ResourceList{"nvidia.com/mig-7g.80gb": resource.MustParse("1")}}),
		pod("a30-2g", "a30", requests(v1.ResourceList{"nvidia.com/mig-2g.12gb": resource.MustParse("1")})),
		pod("unknown-node", "missing", requests(v1.ResourceList{"nvidia.com/mig-1g.10gb": resource.MustParse("1")})),
		pod("time-sliced", "a100-shared", requests(v1.ResourceList{"nvidia.com/mig-1g.10gb.shared": resource.MustParse("1")})),
		pod("cpu-only", "a100", requests(v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")})),
	}
	want := map[string]float64{
		"one-3g":         3.0 / 7,
		"two-1g":         2.0 / 7,
		"mixed-profiles": 3.0 / 7,
		"limits-only":    1,
		"a30-2g":         2.0 / 4,
		"unknown-node":   1.0 / 7,
		"time-sliced":    1.0 / 28,
	}

	res := ccs.scrapePods(pods, nil, map[string]types.UID{}, map[string]types.UID{}, map[pvcKey]types.UID{})
	got := map[string]float64{}
	for _, u := range res {
		if u.Name == metric.ContainerGPUAllocation {
			got[u.Labels[source.PodLabel]] = u.Value
		}
	}
	if len(got) != len(want) {
		t.Errorf("got GPU allocation for %d pods, want %d: %v", len(got), len(want), got)
	}
	for p, w := range want {
		if g, ok := got[p]; !ok || math.Abs(g-w) > 1e-12 {
			t.Errorf("pod %s: container_gpu_allocation = %v (found %v), want %v", p, g, ok, w)
		}
	}
}

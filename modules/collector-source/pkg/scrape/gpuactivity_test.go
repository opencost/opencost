package scrape

import (
	"fmt"
	"math"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func gpuCache() *clustercache.MockClusterCache {
	container := clustercache.Container{
		Name:      "worker",
		Resources: v1.ResourceRequirements{Limits: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}},
	}
	status := v1.ContainerStatus{
		Name:  container.Name,
		State: v1.ContainerState{Running: &v1.ContainerStateRunning{}},
		AllocatedResourcesStatus: []v1.ResourceStatus{{
			Name:      "nvidia.com/gpu",
			Resources: []v1.ResourceHealth{{ResourceID: "GPU-A"}, {ResourceID: "GPU-B"}},
		}},
	}
	return &clustercache.MockClusterCache{
		Nodes: []*clustercache.Node{{Name: "node"}},
		Pods: []*clustercache.Pod{{
			Namespace: "ns", Name: "pod", UID: "uid",
			Spec:   clustercache.PodSpec{NodeName: "node", Containers: []clustercache.Container{container}},
			Status: clustercache.PodStatus{Phase: v1.PodRunning, ContainerStatuses: []v1.ContainerStatus{status}},
		}},
	}
}

func TestDCGMContainerActivity(t *testing.T) {
	for _, tc := range []struct {
		name, b                 string
		wantQuiet, wantComplete int
	}{
		{"together", "1010", 2, 4},
		{"partial", "1100", 1, 4},
		{"alternating", "0101", 0, 4},
		{"gap", "1-10", 1, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := gpuCache()
			quiet, complete := 0, 0
			for i, a := range "1010" {
				const line = "DCGM_FI_PROF_GR_ENGINE_ACTIVE{namespace=\"ns\",pod=\"pod\",container=\"worker\",UUID=\"GPU-%s\"} %c\n"
				raw := fmt.Sprintf(line, "A", a)
				if tc.b[i] != '-' {
					raw += fmt.Sprintf(line, "B", tc.b[i])
				}
				provider := target.NewDefaultTargetProvider(target.NewStringTarget(raw))
				scraper := &dcgmScraper{Scraper: newDCGMTargetScraper(provider, nil), cache: cache}
				for _, u := range scraper.Scrape() {
					if u.Name == metric.DCGMContainerGPUActivity {
						complete++
						if u.Value == 0 {
							quiet++
						}
					}
				}
			}
			if quiet != tc.wantQuiet || complete != tc.wantComplete {
				t.Fatalf("got %d/%d quiet, want %d/%d", quiet, complete, tc.wantQuiet, tc.wantComplete)
			}
		})
	}
}

// Missing or ambiguous data must not turn an incomplete scrape into a quiet one.
func TestDCGMIncompleteActivity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*clustercache.MockClusterCache, *metric.Update)
	}{
		{"no assignment", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			c.Pods[0].Status.ContainerStatuses[0].AllocatedResourcesStatus = nil
		}},
		{"partial assignment", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			status := &c.Pods[0].Status.ContainerStatuses[0].AllocatedResourcesStatus[0]
			status.Resources = status.Resources[:1]
		}},
		{"wrong limit", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			c.Pods[0].Spec.Containers[0].Resources.Limits["nvidia.com/gpu"] = resource.MustParse("3")
		}},
		{"stopped container", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			c.Pods[0].Status.ContainerStatuses[0].State.Running = nil
		}},
		{"shared", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			c.Nodes[0].Labels = map[string]string{"nvidia.com/gpu.sharing-strategy": "time-slicing"}
		}},
		{"replicas", func(c *clustercache.MockClusterCache, _ *metric.Update) {
			c.Nodes[0].Labels = map[string]string{"nvidia.com/gpu.replicas": "2"}
		}},
		{"duplicate", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Labels[source.UUIDLabel] = "GPU-A" }},
		{"unassigned", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Labels[source.UUIDLabel] = "GPU-C" }},
		{"other pod", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Labels[source.PodUIDLabel] = "old-uid" }},
		{"other container", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Labels[source.ContainerLabel] = "sidecar" }},
		{"MIG", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Labels["GPU_I_ID"] = "0" }},
		{"NaN", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Value = math.NaN() }},
		{"infinity", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Value = math.Inf(1) }},
		{"negative", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Value = -0.1 }},
		{"above one", func(_ *clustercache.MockClusterCache, u *metric.Update) { u.Value = 1.1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := gpuCache()
			row := func(uuid string) metric.Update {
				return metric.Update{Name: metric.DCGMFIPROFGRENGINEACTIVE, Labels: map[string]string{
					source.NamespaceLabel: "ns", source.PodLabel: "pod",
					source.ContainerLabel: "worker", source.UUIDLabel: uuid,
				}}
			}
			rows := []metric.Update{row("GPU-A"), row("GPU-B")}
			tc.change(cache, &rows[1])
			scraper := &dcgmScraper{Scraper: &staticScraper{updates: rows}, cache: cache}
			got := scraper.Scrape()
			if len(got) != 2 || got[0].Name != rows[0].Name || got[1].Name != rows[1].Name {
				t.Fatalf("expected only the original two DCGM rows, got %+v", got)
			}
		})
	}
}

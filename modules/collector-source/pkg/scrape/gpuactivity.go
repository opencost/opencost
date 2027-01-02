package scrape

import (
	"math"
	"strings"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	v1 "k8s.io/api/core/v1"
)

type dcgmScraper struct {
	Scraper
	cache clustercache.ClusterCache
}

// Match devices within a single scrape, before the store drops their timestamps.
// Only complete groups produce an update. The original DCGM rows stay intact.
func (s *dcgmScraper) Scrape() []metric.Update {
	updates := s.Scraper.Scrape()
	if len(updates) == 0 {
		return updates
	}
	pods := s.cache.GetAllPods()
	enrichPodUIDs(updates, pods)
	type key struct{ uid, container string }
	readings := make(map[key][]metric.Update)
	for _, u := range updates {
		if u.Name != metric.DCGMFIPROFGRENGINEACTIVE {
			continue
		}
		k := key{u.Labels[source.PodUIDLabel], u.Labels[source.ContainerLabel]}
		if k.uid != "" && k.container != "" {
			readings[k] = append(readings[k], u)
		}
	}
	if len(readings) == 0 {
		return updates
	}

	nodes := make(map[string]*clustercache.Node)
	for _, node := range s.cache.GetAllNodes() {
		nodes[node.Name] = node
	}
	for _, pod := range pods {
		if pod.Status.Phase != v1.PodRunning {
			continue
		}
		for i := range pod.Spec.Containers {
			c := &pod.Spec.Containers[i]
			rows := readings[key{string(pod.UID), c.Name}]
			if len(rows) == 0 {
				continue
			}
			node := nodes[pod.Spec.NodeName]
			if node == nil {
				continue
			}
			if replicas := node.Labels["nvidia.com/gpu.replicas"]; replicas != "" && replicas != "1" {
				continue
			}
			if sharing := node.Labels["nvidia.com/gpu.sharing-strategy"]; sharing != "" && sharing != "none" {
				continue
			}
			value, ok := gpuActivity(pod, c, rows)
			if !ok {
				continue
			}
			updates = append(updates, metric.Update{
				Name:  metric.DCGMContainerGPUActivity,
				Value: value,
				Labels: map[string]string{
					source.PodUIDLabel:    string(pod.UID),
					source.ContainerLabel: c.Name,
				},
			})
		}
	}
	return updates
}

// gpuActivity returns the highest observed engine activity for a complete scrape.
// The device plugin must report the same physical GPU UUIDs as DCGM. Neither the
// number of observed series nor the requested count alone proves coverage.
func gpuActivity(pod *clustercache.Pod, c *clustercache.Container, rows []metric.Update) (float64, bool) {
	const gpu = "nvidia.com/gpu"
	limit, ok := c.Resources.Limits[gpu]
	if !ok || limit.CmpInt64(int64(len(rows))) != 0 {
		return 0, false
	}

	var devices []v1.ResourceHealth
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != c.Name || status.State.Running == nil {
			continue
		}
		for _, resource := range status.AllocatedResourcesStatus {
			if resource.Name == gpu {
				devices = resource.Resources
			}
		}
	}
	if len(devices) != len(rows) {
		return 0, false
	}
	expected := make(map[string]bool, len(devices))
	for _, device := range devices {
		id := string(device.ResourceID)
		if len(id) <= len("GPU-") || !strings.HasPrefix(id, "GPU-") || strings.Contains(id, "::") || expected[id] {
			return 0, false
		}
		expected[id] = true
	}
	var peak float64
	for _, r := range rows {
		id := r.Labels[source.UUIDLabel]
		if !expected[id] || r.Labels[source.NamespaceLabel] != pod.Namespace || r.Labels[source.PodLabel] != pod.Name ||
			r.Labels["GPU_I_ID"] != "" || r.Labels["GPU_I_PROFILE"] != "" ||
			math.IsNaN(r.Value) || r.Value < 0 || r.Value > 1 {
			return 0, false
		}
		delete(expected, id)
		peak = max(peak, r.Value)
	}
	return peak, true
}

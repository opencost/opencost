package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/modules/collector-source/pkg/collector"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

// resolvedWorld is the multi-object replay input that replay.Resolve in tools/regression/internal/replay produces.
type resolvedWorld struct {
	ResolutionSeconds int `json:"resolution_seconds"`
	Days              int `json:"days"`
	Node              struct {
		Name       string  `json:"name"`
		CPU        float64 `json:"cpu"`
		Memory     float64 `json:"memory"`
		CPUPrice   float64 `json:"cpu_price"`
		MemPrice   float64 `json:"memory_price"`
		ProviderID string  `json:"provider_id"`
		GPUCount   float64 `json:"gpu_count"`
		GPUPrice   float64 `json:"gpu_price"`
	} `json:"node"`
	Clusters []struct {
		ID      string `json:"id"`
		NodeUID string `json:"node_uid"`
	} `json:"clusters"`
	Namespaces []struct {
		Name string `json:"name"`
		UID  string `json:"uid"`
	} `json:"namespaces"`
	Pods []worldPod `json:"pods"`
	// ReplicaSets carry the Deployment ownership the Collector reads from kube_replicaset_owner.
	ReplicaSets []struct {
		Name      string      `json:"name"`
		Namespace string      `json:"namespace"`
		UID       string      `json:"uid"`
		Owner     *worldOwner `json:"owner"`
	} `json:"replicasets"`
	Deployments []struct {
		Name        string            `json:"name"`
		Namespace   string            `json:"namespace"`
		UID         string            `json:"uid"`
		MatchLabels map[string]string `json:"match_labels"`
	} `json:"deployments"`
	Volumes []struct {
		PV             string  `json:"pv"`
		PVC            string  `json:"pvc"`
		Namespace      string  `json:"namespace"`
		StorageClass   string  `json:"storage_class"`
		Bytes          float64 `json:"bytes"`
		RequestedBytes float64 `json:"requested_bytes"`
		UsedBytes      float64 `json:"used_bytes"`
		Price          float64 `json:"price_per_gib_hour"`
		ProviderID     string  `json:"provider_id"`
		UID            string  `json:"uid"`
		PVCUID         string  `json:"pvc_uid"`
		Duplicate      bool    `json:"duplicate"`
	} `json:"volumes"`
}

type worldOwner struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	UID  string `json:"uid"`
}

type worldPod struct {
	Cluster       string            `json:"cluster"`
	Namespace     string            `json:"namespace"`
	Name          string            `json:"name"`
	UID           string            `json:"uid"`
	Container     string            `json:"container"`
	Labels        map[string]string `json:"labels"`
	CPURequest    float64           `json:"cpu_request"`
	CPUUsage      float64           `json:"cpu_usage"`
	MemoryRequest float64           `json:"memory_request"`
	MemoryUsage   float64           `json:"memory_usage"`
	Active        [2]float64        `json:"active"`
	Owner         *worldOwner       `json:"owner"`
	PVCs          []string          `json:"pvcs"`
	GPU           *struct {
		Count          float64           `json:"count"`
		Usage          float64           `json:"usage"`
		Allocation     *float64          `json:"allocation"`
		ExporterLabels map[string]string `json:"exporter_labels"`
	} `json:"gpu"`
}

var nonLabelCharacters = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// sanitizedPodLabels mirrors kube-state-metrics: keys that sanitize to the same name keep
// the first in sorted key order and number the others `_conflictN`.
func sanitizedPodLabels(labels map[string]string) map[string]string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make(map[string]string, len(labels))
	for _, key := range keys {
		name := "label_" + nonLabelCharacters.ReplaceAllString(key, "_")
		candidate := name
		for suffix := 1; ; suffix++ {
			if _, taken := result[candidate]; !taken {
				break
			}
			candidate = name + "_conflict" + strconv.Itoa(suffix)
		}
		result[candidate] = labels[key]
	}
	return result
}

func runWorld(anchorArg, root, worldPath string) error {
	if root == "" || worldPath == "" {
		return fmt.Errorf("output and world are required")
	}
	anchor, err := time.Parse(time.RFC3339, anchorArg)
	if err != nil || anchor.Location() != time.UTC || anchor != anchor.Truncate(24*time.Hour) {
		return fmt.Errorf("anchor must be UTC midnight in RFC3339")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		return fmt.Errorf("output directory must exist and be empty: %v", err)
	}
	data, err := os.ReadFile(worldPath)
	if err != nil {
		return fmt.Errorf("read world: %w", err)
	}
	var world resolvedWorld
	if err := json.Unmarshal(data, &world); err != nil {
		return fmt.Errorf("decode world: %w", err)
	}
	if world.ResolutionSeconds != 60 && world.ResolutionSeconds != 300 {
		return fmt.Errorf("supported replay cadences are one and five minutes")
	}
	if len(world.Clusters) != 1 || world.Clusters[0].ID != "pilot" {
		return fmt.Errorf("the Collector stores one cluster; multi-cluster worlds are Prometheus-only")
	}
	nodeUID := world.Clusters[0].NodeUID
	namespaceUIDs := map[string]string{}
	for _, namespace := range world.Namespaces {
		namespaceUIDs[namespace.Name] = namespace.UID
	}
	resolution, err := util.NewResolution(util.ResolutionConfiguration{Interval: "1h", Retention: 72})
	if err != nil {
		return fmt.Errorf("create resolution: %w", err)
	}
	resolutions := []*util.Resolution{resolution}
	repo := metric.NewMetricRepository(resolutions, collector.NewOpenCostMetricStore)
	wal, err := metric.NewWalinator("pilot", "Opencost", storage.NewFileStorage(root), resolutions, repo, 1)
	if err != nil {
		return fmt.Errorf("create WAL: %w", err)
	}
	node := map[string]string{source.NodeLabel: world.Node.Name, source.UIDLabel: nodeUID, source.ProviderIDLabel: world.Node.ProviderID, source.InstanceTypeLabel: "simulated"}
	start := anchor.Add(-time.Duration(world.Days) * 24 * time.Hour)
	step := time.Duration(world.ResolutionSeconds) * time.Second
	for timestamp := start; !timestamp.After(anchor); timestamp = timestamp.Add(step) {
		updates := []metric.Update{
			{Name: metric.KubeNodeLabels, Labels: node, Value: 1, AdditionalInfo: map[string]string{}},
			{Name: metric.KubeNodeStatusCapacityCPUCores, Labels: node, Value: world.Node.CPU},
			{Name: metric.KubeNodeStatusAllocatableCPUCores, Labels: node, Value: world.Node.CPU},
			{Name: metric.KubeNodeStatusCapacityMemoryBytes, Labels: node, Value: world.Node.Memory},
			{Name: metric.KubeNodeStatusAllocatableMemoryBytes, Labels: node, Value: world.Node.Memory},
			{Name: metric.NodeCPUHourlyCost, Labels: node, Value: world.Node.CPUPrice},
			{Name: metric.NodeRAMHourlyCost, Labels: node, Value: world.Node.MemPrice},
		}
		if world.Node.GPUCount > 0 {
			updates = append(updates,
				metric.Update{Name: metric.NodeGPUCount, Labels: node, Value: world.Node.GPUCount},
				metric.Update{Name: metric.NodeGPUHourlyCost, Labels: node, Value: world.Node.GPUPrice},
			)
		}
		for _, replicaSet := range world.ReplicaSets {
			labels := map[string]string{source.NamespaceLabel: replicaSet.Namespace, source.ReplicaSetLabel: replicaSet.Name, source.UIDLabel: replicaSet.UID, source.OwnerKindLabel: "<none>", source.OwnerNameLabel: "<none>", source.OwnerUIDLabel: ""}
			if replicaSet.Owner != nil {
				labels[source.OwnerKindLabel], labels[source.OwnerNameLabel], labels[source.OwnerUIDLabel] = replicaSet.Owner.Kind, replicaSet.Owner.Name, replicaSet.Owner.UID
			}
			updates = append(updates, metric.Update{Name: metric.KubeReplicasetOwner, Labels: labels, Value: 1, AdditionalInfo: labels})
		}
		for _, deployment := range world.Deployments {
			labels := map[string]string{source.NamespaceLabel: deployment.Namespace, source.DeploymentLabel: deployment.Name, source.UIDLabel: deployment.UID}
			updates = append(updates, metric.Update{Name: metric.DeploymentMatchLabels, Labels: labels, Value: 1, AdditionalInfo: sanitizedPodLabels(deployment.MatchLabels)})
		}
		for _, pod := range world.Pods {
			activeStart := anchor.Add(-time.Duration(pod.Active[0] * float64(time.Hour)))
			activeEnd := anchor.Add(-time.Duration(pod.Active[1] * float64(time.Hour)))
			if timestamp.Before(activeStart) || timestamp.After(activeEnd) {
				continue
			}
			labels := map[string]string{source.UIDLabel: pod.UID, source.PodLabel: pod.Name, source.NamespaceLabel: pod.Namespace, source.NamespaceUIDLabel: namespaceUIDs[pod.Namespace],
				source.NodeUIDLabel: nodeUID, source.NodeLabel: world.Node.Name, source.InstanceLabel: world.Node.Name, source.ContainerLabel: pod.Container}
			cpu := copyLabels(labels)
			cpu[source.ResourceLabel], cpu[source.UnitLabel] = "cpu", "core"
			ram := copyLabels(labels)
			ram[source.ResourceLabel], ram[source.UnitLabel] = "memory", "byte"
			updates = append(updates,
				metric.Update{Name: metric.PodInfo, Labels: labels, AdditionalInfo: labels, Value: 1},
				metric.Update{Name: metric.KubePodContainerStatusRunning, Labels: labels, Value: 1},
				metric.Update{Name: metric.KubePodLabels, Labels: labels, AdditionalInfo: sanitizedPodLabels(pod.Labels)},
				metric.Update{Name: metric.ContainerCPUAllocation, Labels: labels, Value: pod.CPURequest},
				metric.Update{Name: metric.ContainerMemoryAllocationBytes, Labels: labels, Value: pod.MemoryRequest},
				metric.Update{Name: metric.ContainerMemoryWorkingSetBytes, Labels: labels, Value: pod.MemoryUsage},
				metric.Update{Name: metric.ContainerCPUUsageSecondsTotal, Labels: labels, Value: timestamp.Sub(activeStart).Seconds() * pod.CPUUsage},
				metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: cpu, Value: pod.CPURequest},
				metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: ram, Value: pod.MemoryRequest},
			)
			if pod.Owner != nil {
				ownerLabels := map[string]string{source.NamespaceLabel: pod.Namespace, source.PodLabel: pod.Name, source.UIDLabel: pod.UID,
					source.OwnerKindLabel: pod.Owner.Kind, source.OwnerNameLabel: pod.Owner.Name, source.OwnerUIDLabel: pod.Owner.UID, source.ControllerLabel: "true"}
				updates = append(updates, metric.Update{Name: metric.KubePodOwner, Labels: ownerLabels, Value: 1, AdditionalInfo: ownerLabels})
			}
			if gpu := pod.GPU; gpu != nil {
				request := copyLabels(labels)
				request[source.ResourceLabel], request[source.UnitLabel] = "nvidia_com_gpu", "integer"
				allocation := gpu.Count
				if gpu.Allocation != nil {
					allocation = *gpu.Allocation
				}
				usage := copyLabels(labels)
				usage["pod_uid"] = pod.UID
				for key, value := range gpu.ExporterLabels {
					usage[key] = value
				}
				updates = append(updates,
					metric.Update{Name: metric.ContainerGPUAllocation, Labels: labels, Value: allocation},
					metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: request, Value: gpu.Count},
					metric.Update{Name: metric.DCGMFIPROFGRENGINEACTIVE, Labels: usage, Value: gpu.Usage},
				)
			}
			for _, claim := range pod.PVCs {
				for _, volume := range world.Volumes {
					if volume.PVC == claim && volume.Namespace == pod.Namespace {
						mount := copyLabels(labels)
						mount[source.PVLabel], mount[source.PVCLabel] = volume.PV, claim
						updates = append(updates, metric.Update{Name: metric.PodPVCAllocation, Labels: mount, Value: volume.RequestedBytes})
					}
				}
			}
		}
		for _, volume := range world.Volumes {
			pv := map[string]string{source.UIDLabel: volume.UID, source.PVLabel: volume.PV, source.VolumeNameLabel: volume.PV, source.ProviderIDLabel: volume.ProviderID, source.StorageClassLabel: volume.StorageClass}
			// The Collector reads each object from one informer, so it has no second exporter to duplicate a
			// volume; writing the same update twice in one set would sum both into the same interval, which
			// no scrape can produce. The Duplicate flag is Prometheus-only, and a volume is repeated per scrape.
			{
				updates = append(updates,
					metric.Update{Name: metric.KubePersistentVolumeCapacityBytes, Labels: pv, Value: volume.Bytes},
					metric.Update{Name: metric.PVHourlyCost, Labels: pv, Value: volume.Price},
					metric.Update{Name: metric.KubecostPVInfo, Labels: pv, Value: 1},
				)
				if volume.PVC != "" {
					pvc := map[string]string{source.UIDLabel: volume.PVCUID, source.NamespaceLabel: volume.Namespace, source.PVCLabel: volume.PVC, source.VolumeNameLabel: volume.PV, source.StorageClassLabel: volume.StorageClass, source.PVCUIDLabel: volume.PVCUID}
					updates = append(updates,
						metric.Update{Name: metric.KubePersistentVolumeClaimInfo, Labels: pvc, Value: 1},
						metric.Update{Name: metric.KubePersistentVolumeClaimResourceRequestsStorageBytes, Labels: pvc, Value: volume.RequestedBytes},
						metric.Update{Name: metric.KubeletVolumeStatsUsedBytes, Labels: pvc, Value: volume.UsedBytes},
					)
				}
			}
		}
		wal.Update(&metric.UpdateSet{Timestamp: timestamp, Updates: updates})
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil {
		return fmt.Errorf("read generated WAL: %w", err)
	}
	expectedFiles := world.Days*86400/world.ResolutionSeconds + 1
	if len(files) != expectedFiles {
		return fmt.Errorf("expected %d WAL files, got %d", expectedFiles, len(files))
	}
	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".bingen") {
			return fmt.Errorf("unexpected WAL entry %q", file.Name())
		}
	}
	return nil
}

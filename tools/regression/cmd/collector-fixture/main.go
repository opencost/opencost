// collector-fixture prepares simulated historical Collector updates using the production WAL writer.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/core/pkg/storage"
	"github.com/opencost/opencost/modules/collector-source/pkg/collector"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/util"
)

type inputs struct {
	ResolutionSeconds     int                `json:"resolution_seconds"`
	NodeCPU               float64            `json:"node_cpu_cores"`
	NodeMemory            float64            `json:"node_memory_bytes"`
	CPURequest            float64            `json:"container_cpu_request_cores"`
	CPUUsage              float64            `json:"container_cpu_usage_cores"`
	CPUAllocation         float64            `json:"container_cpu_allocation_cores"`
	MemoryRequest         float64            `json:"container_memory_request_bytes"`
	MemoryUsage           float64            `json:"container_memory_usage_bytes"`
	MemoryAllocation      float64            `json:"container_memory_allocation_bytes"`
	NetworkReceive        *float64           `json:"network_receive_bytes_per_second"`
	NetworkTransmit       *float64           `json:"network_transmit_bytes_per_second"`
	NetworkSecondReceive  *float64           `json:"network_second_receive_bytes_per_second"`
	NetworkSecondTransmit *float64           `json:"network_second_transmit_bytes_per_second"`
	NetworkReset          *int               `json:"network_reset_hours_before_T"`
	NetworkEgress         *float64           `json:"network_egress_bytes_per_second"`
	NetworkIngress        *float64           `json:"network_ingress_bytes_per_second"`
	NetworkService        string             `json:"network_internet_service"`
	NetworkPrices         map[string]float64 `json:"network_egress_prices"`
	GPU                   *struct {
		Count      float64  `json:"count"`
		Price      float64  `json:"price_per_hour"`
		Usage      float64  `json:"usage"`
		Shared     bool     `json:"shared"`
		Allocation *float64 `json:"allocation"`
	} `json:"gpu"`
	CPUPrice        float64           `json:"cpu_price"`
	MemoryPrice     float64           `json:"memory_price"`
	PodPhase        string            `json:"pod_phase"`
	OmitRequests    bool              `json:"omit_requests"`
	PodLabels       map[string]string `json:"pod_labels"`
	NodeLabels      map[string]string `json:"node_labels"`
	NamespaceLabels map[string]string `json:"namespace_labels"`
	Volume          *struct {
		PVName         string  `json:"pv_name"`
		PVCName        string  `json:"pvc_name"`
		StorageClass   string  `json:"storage_class"`
		Bytes          float64 `json:"bytes"`
		RequestedBytes float64 `json:"requested_bytes"`
		UsedBytes      float64 `json:"used_bytes"`
		Price          float64 `json:"price_per_gib_hour"`
		ProviderID     string  `json:"provider_id"`
	} `json:"volume"`
}

func main() {
	anchorArg := flag.String("anchor", "", "captured UTC midnight in RFC3339")
	root := flag.String("output", "", "empty storage directory")
	fixture := flag.String("fixture", "", "baseline fixture manifest")
	nodeUID := flag.String("node-uid", "", "simulated node UID")
	podUID := flag.String("pod-uid", "", "simulated pod UID")
	namespaceUID := flag.String("namespace-uid", "", "simulated namespace UID")
	clusterUID := flag.String("cluster-uid", "", "simulated cluster UID for full KubeModel replay")
	pvUID := flag.String("pv-uid", "", "simulated PV UID")
	pvcUID := flag.String("pvc-uid", "", "simulated PVC UID")
	container := flag.String("container", "", "simulated container name")
	world := flag.String("world", "", "resolved multi-object world written by tools/regression/world.py")
	observe := flag.String("observe-node-cpu", "", "Collector WAL directory to inspect")
	observeNetwork := flag.String("observe-pod-network", "", "Collector WAL directory to inspect for pod network counters")
	restoreLive := flag.String("restore-live-wal", "", "Collector WAL storage root to restore and query")
	restoreNodeCores := flag.Float64("restore-node-cores", math.NaN(), "expected restored node CPU capacity")
	restoreCPURequest := flag.Float64("restore-cpu-request", math.NaN(), "expected restored container CPU request")
	expectedCPU := flag.Float64("expected-node-cpu", math.NaN(), "expected node CPU counter in seconds")
	expectedReceive := flag.Float64("expected-network-receive", math.NaN(), "expected pod receive byte counter")
	expectedTransmit := flag.Float64("expected-network-transmit", math.NaN(), "expected pod transmit byte counter")
	flag.Parse()
	var err error
	if *world != "" {
		err = runWorld(*anchorArg, *root, *world)
	} else if *restoreLive != "" {
		err = restoreLiveWAL(*restoreLive, *nodeUID, *podUID, *restoreNodeCores, *restoreCPURequest)
	} else if *observe != "" {
		err = observeNodeCPU(*observe, *nodeUID, *expectedCPU)
	} else if *observeNetwork != "" {
		err = observePodNetwork(*observeNetwork, *podUID, *expectedReceive, *expectedTransmit)
	} else {
		err = runWithVolumeIDs(*anchorArg, *root, *fixture, *nodeUID, *podUID, *namespaceUID, *container, *pvUID, *pvcUID, *clusterUID)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runWithVolumeIDs(anchorArg, root, fixture, nodeUID, podUID, namespaceUID, container, pvUID, pvcUID string, clusterUIDs ...string) error {
	if len(clusterUIDs) > 1 {
		return fmt.Errorf("at most one cluster UID is supported")
	}
	clusterUID := ""
	if len(clusterUIDs) == 1 {
		clusterUID = clusterUIDs[0]
	}
	if root == "" || fixture == "" || nodeUID == "" || podUID == "" || namespaceUID == "" || container == "" {
		return fmt.Errorf("output, fixture and all simulated identities are required")
	}
	anchor, err := time.Parse(time.RFC3339, anchorArg)
	if err != nil || anchor.Location() != time.UTC || anchor != anchor.Truncate(24*time.Hour) {
		return fmt.Errorf("anchor must be UTC midnight in RFC3339")
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("read output directory: %w", err)
	}
	if len(entries) != 0 {
		return fmt.Errorf("output directory must be empty")
	}
	data, err := os.ReadFile(fixture)
	if err != nil {
		return fmt.Errorf("read fixture: %w", err)
	}
	var manifest struct {
		Inputs       inputs `json:"inputs"`
		ActiveWindow *struct {
			StartHoursBeforeT int `json:"start_hours_before_T"`
			EndHoursBeforeT   int `json:"end_hours_before_T"`
		} `json:"active_window"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return fmt.Errorf("decode fixture: %w", err)
	}
	values := manifest.Inputs
	if values.ResolutionSeconds == 0 {
		values.ResolutionSeconds = 300
	}
	if values.ResolutionSeconds != 60 && values.ResolutionSeconds != 300 {
		return fmt.Errorf("supported replay cadences are one and five minutes")
	}
	if values.PodPhase != "" && values.PodPhase != "absent" && values.PodPhase != "pending" {
		return fmt.Errorf("pod_phase must be absent or pending")
	}
	if values.Volume != nil && (pvUID == "" || pvcUID == "") {
		return fmt.Errorf("volume fixture requires PV and PVC UIDs")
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
	node := map[string]string{source.NodeLabel: "node-000000", source.UIDLabel: nodeUID, source.ProviderIDLabel: "pilot-provider", source.InstanceTypeLabel: "simulated"}
	pod := map[string]string{source.UIDLabel: podUID, source.PodLabel: "pod-000000", source.NamespaceLabel: "default", source.NamespaceUIDLabel: namespaceUID, source.NodeUIDLabel: nodeUID, source.NodeLabel: "node-000000", source.InstanceLabel: "node-000000", source.ContainerLabel: container}
	cpu := copyLabels(pod)
	cpu[source.ResourceLabel], cpu[source.UnitLabel] = "cpu", "core"
	ram := copyLabels(pod)
	ram[source.ResourceLabel], ram[source.UnitLabel] = "memory", "byte"
	podLabels := make(map[string]string, len(values.PodLabels))
	for key, value := range values.PodLabels {
		podLabels["label_"+key] = value
	}
	nodeLabels := make(map[string]string, len(values.NodeLabels))
	for key, value := range values.NodeLabels {
		nodeLabels["label_"+key] = value
	}
	namespaceLabels := make(map[string]string, len(values.NamespaceLabels))
	for key, value := range values.NamespaceLabels {
		namespaceLabels["label_"+key] = value
	}
	start := anchor.Add(-24 * time.Hour)
	activeStart, activeEnd := start, anchor
	if manifest.ActiveWindow != nil {
		activeStart = anchor.Add(-time.Duration(manifest.ActiveWindow.StartHoursBeforeT) * time.Hour)
		activeEnd = anchor.Add(-time.Duration(manifest.ActiveWindow.EndHoursBeforeT) * time.Hour)
		if activeStart.Before(start) || !activeStart.Before(activeEnd) || activeEnd.After(anchor) {
			return fmt.Errorf("active window must lie within the replay day")
		}
	}
	for timestamp := start; !timestamp.After(anchor); timestamp = timestamp.Add(time.Duration(values.ResolutionSeconds) * time.Second) {
		updates := []metric.Update{
			{Name: metric.KubeNodeLabels, Labels: node, Value: 1, AdditionalInfo: nodeLabels},
			{Name: metric.KubeNodeStatusCapacityCPUCores, Labels: node, Value: values.NodeCPU},
			{Name: metric.KubeNodeStatusAllocatableCPUCores, Labels: node, Value: values.NodeCPU},
			{Name: metric.KubeNodeStatusCapacityMemoryBytes, Labels: node, Value: values.NodeMemory},
			{Name: metric.KubeNodeStatusAllocatableMemoryBytes, Labels: node, Value: values.NodeMemory},
			{Name: metric.NodeCPUHourlyCost, Labels: node, Value: values.CPUPrice},
			{Name: metric.NodeRAMHourlyCost, Labels: node, Value: values.MemoryPrice},
		}
		if clusterUID != "" {
			cluster := map[string]string{source.UIDLabel: clusterUID, "cluster_name": "pilot", "provider": "custom", "region": "test-region", source.KubeModelVersion: "3"}
			namespace := map[string]string{source.NamespaceLabel: "default", source.UIDLabel: namespaceUID}
			updates = append(updates,
				metric.Update{Name: metric.ClusterInfo, Labels: cluster, Value: 1, AdditionalInfo: cluster},
				metric.Update{Name: metric.NamespaceInfo, Labels: namespace, Value: 1, AdditionalInfo: namespace},
				metric.Update{Name: metric.NodeInfo, Labels: node, Value: 1, AdditionalInfo: node},
			)
			for _, resource := range []struct {
				name, unit string
				value      float64
			}{{"cpu", "core", values.NodeCPU}, {"memory", "byte", values.NodeMemory}} {
				labels := copyLabels(node)
				labels[source.ResourceLabel], labels[source.UnitLabel] = resource.name, resource.unit
				updates = append(updates,
					metric.Update{Name: metric.NodeResourceCapacities, Labels: labels, Value: resource.value},
					metric.Update{Name: metric.NodeResourcesAllocatable, Labels: labels, Value: resource.value},
				)
			}
		}
		if len(namespaceLabels) != 0 {
			updates = append(updates, metric.Update{Name: metric.KubeNamespaceLabels, Labels: map[string]string{source.NamespaceLabel: "default", source.UIDLabel: namespaceUID}, AdditionalInfo: namespaceLabels})
		}
		if values.PodPhase == "pending" {
			unscheduled := map[string]string{source.UIDLabel: podUID, source.PodLabel: "pod-000000", source.NamespaceLabel: "default"}
			updates = append(updates, metric.Update{Name: metric.KubePodLabels, Labels: unscheduled, AdditionalInfo: podLabels})
		}
		if values.PodPhase == "" && !timestamp.Before(activeStart) && !timestamp.After(activeEnd) {
			updates = append(updates,
				metric.Update{Name: metric.PodInfo, Labels: pod, AdditionalInfo: pod},
				metric.Update{Name: metric.KubePodContainerStatusRunning, Labels: pod, Value: 1},
				metric.Update{Name: metric.KubePodLabels, Labels: pod, AdditionalInfo: podLabels},
				metric.Update{Name: metric.ContainerCPUAllocation, Labels: pod, Value: values.CPUAllocation},
				metric.Update{Name: metric.ContainerMemoryAllocationBytes, Labels: pod, Value: values.MemoryAllocation},
				metric.Update{Name: metric.ContainerMemoryWorkingSetBytes, Labels: pod, Value: values.MemoryUsage},
				metric.Update{Name: metric.ContainerCPUUsageSecondsTotal, Labels: pod, Value: timestamp.Sub(activeStart).Seconds() * values.CPUUsage},
			)
			if !values.OmitRequests {
				updates = append(updates,
					metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: cpu, Value: values.CPURequest},
					metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: ram, Value: values.MemoryRequest},
				)
			}
			networkStart := activeStart
			if values.NetworkReset != nil {
				reset := anchor.Add(-time.Duration(*values.NetworkReset) * time.Hour)
				if !timestamp.Before(reset) {
					networkStart = reset
				}
			}
			if values.NetworkReceive != nil {
				updates = append(updates, metric.Update{Name: metric.ContainerNetworkReceiveBytesTotal, Labels: pod, Value: timestamp.Sub(networkStart).Seconds() * *values.NetworkReceive})
			}
			if values.NetworkTransmit != nil {
				updates = append(updates, metric.Update{Name: metric.ContainerNetworkTransmitBytesTotal, Labels: pod, Value: timestamp.Sub(networkStart).Seconds() * *values.NetworkTransmit})
			}
			if values.NetworkSecondReceive != nil {
				updates = append(updates, metric.Update{Name: metric.ContainerNetworkReceiveBytesTotal, Labels: pod, Value: timestamp.Sub(networkStart).Seconds() * *values.NetworkSecondReceive})
			}
			if values.NetworkSecondTransmit != nil {
				updates = append(updates, metric.Update{Name: metric.ContainerNetworkTransmitBytesTotal, Labels: pod, Value: timestamp.Sub(networkStart).Seconds() * *values.NetworkSecondTransmit})
			}
			if values.NetworkEgress != nil {
				for _, destination := range []struct{ internet, sameRegion string }{{"false", "true"}, {"false", "false"}, {"true", "false"}} {
					labels := map[string]string{"uid": podUID, "pod_name": "pod-000000", "namespace": "default", "internet": destination.internet, "same_zone": "false", "same_region": destination.sameRegion}
					if values.NetworkService != "" {
						labels["service"] = values.NetworkService
					}
					updates = append(updates, metric.Update{Name: metric.KubecostPodNetworkEgressBytesTotal, Labels: labels, Value: timestamp.Sub(activeStart).Seconds() * *values.NetworkEgress})
					if values.NetworkIngress != nil {
						updates = append(updates, metric.Update{Name: metric.KubecostPodNetworkIngressBytesTotal, Labels: labels, Value: timestamp.Sub(activeStart).Seconds() * *values.NetworkIngress})
					}
				}
				for _, price := range []struct{ name, metricName string }{{"zone", metric.KubecostNetworkZoneEgressCost}, {"region", metric.KubecostNetworkRegionEgressCost}, {"internet", metric.KubecostNetworkInternetEgressCost}} {
					updates = append(updates, metric.Update{Name: price.metricName, Value: values.NetworkPrices[price.name]})
				}
			}
		}
		if gpu := values.GPU; gpu != nil {
			request := copyLabels(pod)
			resource := "nvidia_com_gpu"
			if gpu.Shared {
				resource = "nvidia_com_gpu_shared"
			}
			request[source.ResourceLabel], request[source.UnitLabel] = resource, "integer"
			allocation := gpu.Count
			if gpu.Allocation != nil {
				allocation = *gpu.Allocation
			}
			usage := copyLabels(pod)
			usage["pod_uid"] = podUID
			updates = append(updates,
				metric.Update{Name: metric.NodeGPUCount, Labels: node, Value: gpu.Count},
				metric.Update{Name: metric.NodeGPUHourlyCost, Labels: node, Value: gpu.Price},
				metric.Update{Name: metric.ContainerGPUAllocation, Labels: pod, Value: allocation},
				metric.Update{Name: metric.KubePodContainerResourceRequests, Labels: request, Value: gpu.Count},
				metric.Update{Name: metric.DCGMFIPROFGRENGINEACTIVE, Labels: usage, Value: gpu.Usage},
			)
		}
		if v := values.Volume; v != nil {
			pv := map[string]string{source.UIDLabel: pvUID, source.PVLabel: v.PVName, source.VolumeNameLabel: v.PVName, source.ProviderIDLabel: v.ProviderID, source.StorageClassLabel: v.StorageClass}
			pvc := map[string]string{source.UIDLabel: pvcUID, source.NamespaceLabel: "default", source.PVCLabel: v.PVCName, source.VolumeNameLabel: v.PVName, source.StorageClassLabel: v.StorageClass, source.PVCUIDLabel: pvcUID}
			mount := copyLabels(pod)
			mount[source.PVLabel], mount[source.PVCLabel] = v.PVName, v.PVCName
			updates = append(updates,
				metric.Update{Name: metric.KubePersistentVolumeCapacityBytes, Labels: pv, Value: v.Bytes},
				metric.Update{Name: metric.PVHourlyCost, Labels: pv, Value: v.Price},
				metric.Update{Name: metric.KubecostPVInfo, Labels: pv, Value: 1},
				metric.Update{Name: metric.KubePersistentVolumeClaimInfo, Labels: pvc, Value: 1},
				metric.Update{Name: metric.KubePersistentVolumeClaimResourceRequestsStorageBytes, Labels: pvc, Value: v.RequestedBytes},
				metric.Update{Name: metric.KubeletVolumeStatsUsedBytes, Labels: pvc, Value: v.UsedBytes},
				metric.Update{Name: metric.PodPVCAllocation, Labels: mount, Value: v.Bytes},
			)
		}
		wal.Update(&metric.UpdateSet{Timestamp: timestamp, Updates: updates})
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil {
		return fmt.Errorf("read generated WAL: %w", err)
	}
	expectedFiles := 86400/values.ResolutionSeconds + 1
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

func restoreLiveWAL(root, nodeUID, podUID string, expectedCores, expectedRequest float64) error {
	if nodeUID == "" || podUID == "" || math.IsNaN(expectedCores) || math.IsNaN(expectedRequest) || math.IsInf(expectedCores, 0) || math.IsInf(expectedRequest, 0) {
		return fmt.Errorf("restore requires node and pod identities and finite expected quantities")
	}
	paths, err := filepath.Glob(filepath.Join(root, "Opencost", "pilot", "collector", "*.bingen"))
	if err != nil || len(paths) == 0 {
		return fmt.Errorf("restore requires a nonempty Collector WAL: %v", err)
	}
	timestamp, err := time.Parse("20060102150405", strings.TrimSuffix(filepath.Base(paths[0]), ".bingen"))
	if err != nil {
		return fmt.Errorf("invalid WAL filename: %w", err)
	}
	resolution, err := util.NewResolution(util.ResolutionConfiguration{Interval: "1h", Retention: 72})
	if err != nil {
		return fmt.Errorf("create restore resolution: %w", err)
	}
	resolutions := []*util.Resolution{resolution}
	repo := metric.NewMetricRepository(resolutions, collector.NewOpenCostMetricStore)
	wal, err := metric.NewWalinator("pilot", "Opencost", storage.NewFileStorage(root), resolutions, repo, 1)
	if err != nil {
		return fmt.Errorf("create restore WAL: %w", err)
	}
	wal.Start()
	store, err := repo.GetCollector("1h", timestamp)
	if err != nil {
		return fmt.Errorf("query restored interval: %w", err)
	}
	for _, check := range []struct {
		id       metric.MetricCollectorID
		uid      string
		expected float64
	}{{metric.NodeCPUCoresCapacityID, nodeUID, expectedCores}, {metric.CPURequestsID, podUID, expectedRequest}} {
		results, err := store.Query(check.id)
		if err != nil {
			return fmt.Errorf("query restored %s: %w", check.id, err)
		}
		if len(results) != 1 || results[0].MetricLabels[source.UIDLabel] != check.uid || len(results[0].Values) != 1 || math.Abs(results[0].Values[0].Value-check.expected) > 1e-9 {
			return fmt.Errorf("restored %s: expected UID %s and value %g, got %+v", check.id, check.uid, check.expected, results)
		}
		fmt.Printf("Restored %s: UID %s value %g\n", check.id, check.uid, results[0].Values[0].Value)
	}
	return nil
}

func observeNodeCPU(root, nodeUID string, expected float64) error {
	if nodeUID == "" || math.IsNaN(expected) || math.IsInf(expected, 0) || expected < 0 {
		return fmt.Errorf("node UID and a finite nonnegative expected counter are required")
	}
	found := false
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path != root {
				return fmt.Errorf("unexpected Collector WAL directory %q", path)
			}
			return nil
		}
		if !entry.Type().IsRegular() || !strings.HasSuffix(path, ".bingen") {
			return fmt.Errorf("unexpected Collector WAL file %q", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var updateSet metric.UpdateSet
		if err := updateSet.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode Collector WAL: %w", err)
		}
		for _, update := range updateSet.Updates {
			if update.Name == metric.NodeCPUSecondsTotal && update.Labels[source.KubernetesNodeLabel] == "node-000000" && update.Labels[source.UIDLabel] == nodeUID && update.Value == expected {
				found = true
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("inspect Collector WAL: %w", err)
	}
	if !found {
		return fmt.Errorf("node CPU counter %g seconds not found for the simulated node", expected)
	}
	fmt.Printf("Observed node CPU counter: %g seconds\n", expected)
	return nil
}

func observePodNetwork(root, podUID string, receive, transmit float64) error {
	if podUID == "" || math.IsNaN(receive) || math.IsNaN(transmit) || math.IsInf(receive, 0) || math.IsInf(transmit, 0) || receive < 0 || transmit < 0 {
		return fmt.Errorf("pod UID and finite nonnegative expected counters are required")
	}
	foundReceive, foundTransmit := false, false
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path != root {
				return fmt.Errorf("unexpected Collector WAL directory %q", path)
			}
			return nil
		}
		if !entry.Type().IsRegular() || !strings.HasSuffix(path, ".bingen") {
			return fmt.Errorf("unexpected Collector WAL file %q", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			return fmt.Errorf("decode Collector WAL: %w", err)
		}
		for _, update := range set.Updates {
			if update.Labels[source.UIDLabel] != podUID || update.Labels[source.PodLabel] != "pod-000000" || update.Labels[source.NamespaceLabel] != "default" {
				continue
			}
			switch update.Name {
			case metric.ContainerNetworkReceiveBytesTotal:
				if update.Value != receive {
					return fmt.Errorf("unexpected pod receive counter %g", update.Value)
				}
				foundReceive = true
			case metric.ContainerNetworkTransmitBytesTotal:
				if update.Value != transmit {
					return fmt.Errorf("unexpected pod transmit counter %g", update.Value)
				}
				foundTransmit = true
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("inspect Collector WAL: %w", err)
	}
	if !foundReceive || !foundTransmit {
		return fmt.Errorf("pod network counters %g/%g not found", receive, transmit)
	}
	fmt.Printf("Observed pod network counters: %g received, %g transmitted bytes\n", receive, transmit)
	return nil
}

func copyLabels(labels map[string]string) map[string]string {
	copy := make(map[string]string, len(labels))
	for key, value := range labels {
		copy[key] = value
	}
	return copy
}

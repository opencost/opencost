// Package replay generates the simulated historical telemetry that a Prometheus source
// replays: a single-pod baseline day from one fixture, and multi-object worlds.
package replay

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

const (
	secondsPerDay  = 86400
	defaultCadence = 300
)

// ErrAnchor is returned for an anchor that is not a UTC midnight.
var ErrAnchor = errors.New("anchor must be UTC midnight")

// Fixture is a baseline fixture file such as baseline.json.
type Fixture struct {
	Inputs       Inputs        `json:"inputs"`
	ActiveWindow *ActiveWindow `json:"active_window"`
}

// ActiveWindow restricts the workload series to part of the replay day.
type ActiveWindow struct {
	StartHoursBeforeT Num `json:"start_hours_before_T"`
	EndHoursBeforeT   Num `json:"end_hours_before_T"`
}

// Inputs are the simulated values of a baseline fixture. Pointer fields are required by
// Validate or optional features.
type Inputs struct {
	NodeCPUCores                *Num              `json:"node_cpu_cores"`
	NodeMemoryBytes             *Num              `json:"node_memory_bytes"`
	CPUPrice                    *Num              `json:"cpu_price"`
	MemoryPrice                 *Num              `json:"memory_price"`
	ContainerCPURequestCores    *Num              `json:"container_cpu_request_cores"`
	ContainerCPUUsageCores      *Num              `json:"container_cpu_usage_cores"`
	ContainerMemoryRequestBytes *Num              `json:"container_memory_request_bytes"`
	ContainerMemoryUsageBytes   *Num              `json:"container_memory_usage_bytes"`
	ContainerCPUAllocationCores *Num              `json:"container_cpu_allocation_cores"`
	ContainerMemoryAllocation   *Num              `json:"container_memory_allocation_bytes"`
	PodLabels                   map[string]string `json:"pod_labels"`
	NodeLabels                  map[string]string `json:"node_labels"`
	NamespaceLabels             map[string]string `json:"namespace_labels"`
	ResolutionSeconds           *Num              `json:"resolution_seconds"`
	OmitRequests                bool              `json:"omit_requests"`
	PodPhase                    *string           `json:"pod_phase"`
	GPU                         *GPUInputs        `json:"gpu"`
	Volume                      *VolumeInputs     `json:"volume"`

	NetworkReceiveRate       *Num `json:"network_receive_bytes_per_second"`
	NetworkTransmitRate      *Num `json:"network_transmit_bytes_per_second"`
	NetworkSecondReceiveRate *Num `json:"network_second_receive_bytes_per_second"`
	NetworkSecondTransmit    *Num `json:"network_second_transmit_bytes_per_second"`
	NetworkResetHoursBeforeT *Num `json:"network_reset_hours_before_T"`

	NetworkEgressPrices    *orderedNums `json:"network_egress_prices"`
	NetworkEgressRate      *Num         `json:"network_egress_bytes_per_second"`
	NetworkIngressRate     *Num         `json:"network_ingress_bytes_per_second"`
	NetworkInternetService string       `json:"network_internet_service"`
}

// GPUInputs describes the node's GPU and the pod's use of it.
type GPUInputs struct {
	Count        Num  `json:"count"`
	PricePerHour Num  `json:"price_per_hour"`
	Usage        Num  `json:"usage"`
	Shared       bool `json:"shared"`
	Allocation   *Num `json:"allocation"`
}

// VolumeInputs describes the bound PersistentVolume and its claim.
type VolumeInputs struct {
	PVName          string `json:"pv_name"`
	PVCName         string `json:"pvc_name"`
	StorageClass    string `json:"storage_class"`
	Bytes           Num    `json:"bytes"`
	RequestedBytes  Num    `json:"requested_bytes"`
	UsedBytes       Num    `json:"used_bytes"`
	PricePerGiBHour Num    `json:"price_per_gib_hour"`
	ProviderID      string `json:"provider_id"`
}

// LoadFixture reads a baseline fixture file.
func LoadFixture(path string) (*Fixture, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fixture Fixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &fixture, nil
}

func (in Inputs) missing() string {
	required := []struct {
		name  string
		value *Num
	}{
		{"node_cpu_cores", in.NodeCPUCores}, {"node_memory_bytes", in.NodeMemoryBytes},
		{"cpu_price", in.CPUPrice}, {"memory_price", in.MemoryPrice},
		{"container_cpu_request_cores", in.ContainerCPURequestCores}, {"container_cpu_usage_cores", in.ContainerCPUUsageCores},
		{"container_memory_request_bytes", in.ContainerMemoryRequestBytes}, {"container_memory_usage_bytes", in.ContainerMemoryUsageBytes},
		{"container_cpu_allocation_cores", in.ContainerCPUAllocationCores}, {"container_memory_allocation_bytes", in.ContainerMemoryAllocation},
	}
	for _, field := range required {
		if field.value == nil {
			return field.name
		}
	}
	if in.PodLabels == nil {
		return "pod_labels"
	}
	return ""
}

// BaselineParams are the identities the cluster assigned to the simulated objects.
type BaselineParams struct {
	Anchor       time.Time
	NodeUID      string
	PodUID       string
	NamespaceUID string
	ClusterUID   string
	PVUID        string
	PVCUID       string
	Container    string
}

// ParseAnchor reads an RFC 3339 instant and requires it to be a UTC midnight.
func ParseAnchor(text string) (time.Time, error) {
	anchor, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid anchor %q: %w", text, err)
	}
	if _, offset := anchor.Zone(); offset != 0 || anchor.Unix()%secondsPerDay != 0 || anchor.Nanosecond() != 0 {
		return time.Time{}, ErrAnchor
	}
	return anchor.UTC(), nil
}

// GenerateBaseline writes the baseline replay for the day ending at params.Anchor.
func GenerateBaseline(w io.Writer, fixture *Fixture, params BaselineParams) error {
	if params.Anchor.Unix()%secondsPerDay != 0 {
		return ErrAnchor
	}
	inputs := fixture.Inputs
	if name := inputs.missing(); name != "" {
		return fmt.Errorf("fixture is missing input %s", name)
	}
	end := params.Anchor.Unix()
	start := end - secondsPerDay
	cadence := int64(defaultCadence)
	if inputs.ResolutionSeconds != nil {
		cadence = inputs.ResolutionSeconds.Int64()
	}
	if cadence != 60 && cadence != 300 {
		return errors.New("supported replay cadences are one and five minutes")
	}
	var activeStart, activeEnd int64
	if active := fixture.ActiveWindow; active != nil {
		activeStart = end - active.StartHoursBeforeT.Int64()*3600
		activeEnd = end - active.EndHoursBeforeT.Int64()*3600
		if !(start <= activeStart && activeStart < activeEnd && activeEnd <= end) {
			return errors.New("active window must lie within the replay day")
		}
	}
	if phase := inputs.PodPhase; phase != nil && *phase != "absent" && *phase != "pending" {
		return errors.New("pod_phase must be absent or pending")
	}
	if inputs.NetworkEgressPrices != nil && inputs.NetworkEgressRate == nil {
		return errors.New("fixture is missing input network_egress_bytes_per_second")
	}
	if inputs.Volume != nil && (params.PVUID == "" || params.PVCUID == "") {
		return errors.New("the volume fixture requires the actual simulated PV and PVC UIDs")
	}

	items := baselineSeries(inputs, params)
	out := make([]outSeries, 0, len(items))
	for _, item := range items {
		first, stop, counterStart := start-600, end+1, start-600
		switch item.name {
		case "node_cpu_hourly_cost":
			first, stop = start-3600, end+3601
		case "up":
			stop = end + 86401
		}
		if fixture.ActiveWindow != nil && (strings.HasPrefix(item.name, "container_") || strings.HasPrefix(item.name, "kube_pod_") || item.name == "pod_info") {
			first, stop, counterStart = activeStart, activeEnd+1, activeStart
		}
		series := outSeries{name: item.name, labels: item.labels, kind: item.kind, first: first, stop: stop}
		switch item.mode {
		case modeCPUUsage:
			series.reading = counter(counterStart, *inputs.ContainerCPUUsageCores)
		case modeRate:
			origin := counterStart
			var resetAt int64
			reset := inputs.NetworkResetHoursBeforeT != nil && strings.HasPrefix(item.name, "container_network_")
			if reset {
				resetAt = end - inputs.NetworkResetHoursBeforeT.Int64()*3600
			}
			rate := item.value
			series.reading = func(timestamp int64) Num {
				if reset && timestamp >= resetAt {
					return Int(timestamp - resetAt).Mul(rate)
				}
				return Int(timestamp - origin).Mul(rate)
			}
		default:
			series.reading = constant(item.value)
		}
		out = append(out, series)
	}
	return writeOpenMetrics(w, out, cadence)
}

const (
	modeGauge = iota
	modeCPUUsage
	modeRate
)

type baselineEntry struct {
	name   string
	labels Labels
	value  Num
	mode   int
	kind   string
}

func gauge(name string, labels Labels, value Num) baselineEntry {
	return baselineEntry{name: name, labels: labels, value: value, kind: "gauge"}
}

func rateCounter(name string, labels Labels, rate Num) baselineEntry {
	return baselineEntry{name: name, labels: labels, value: rate, mode: modeRate, kind: "counter"}
}

func baselineSeries(inputs Inputs, params BaselineParams) []baselineEntry {
	node := Labels{"cluster_id": "pilot", "node": "node-000000", "uid": params.NodeUID, "provider_id": "pilot-provider", "instance_type": "simulated"}
	pod := Labels{"cluster_id": "pilot", "namespace": "default", "pod": "pod-000000", "node": "node-000000", "uid": params.PodUID, "container": params.Container, "provider_id": "pilot-provider"}
	prefixed := func(labels map[string]string) Labels {
		result := Labels{}
		for key, value := range labels {
			result["label_"+key] = value
		}
		return result
	}
	gpuCost := Int(0)
	if inputs.GPU != nil {
		gpuCost = inputs.GPU.Count.Mul(inputs.GPU.PricePerHour)
	}
	nodeTotal := Float(0.08017 + gpuCost.Float())
	series := []baselineEntry{
		gauge("up", Labels{"job": "fixture"}, Int(1)),
		gauge("kube_node_status_capacity_cpu_cores", node, *inputs.NodeCPUCores),
		gauge("kube_node_status_allocatable_cpu_cores", node, *inputs.NodeCPUCores),
		gauge("kube_node_status_capacity_memory_bytes", node, *inputs.NodeMemoryBytes),
		gauge("kube_node_status_allocatable_memory_bytes", node, *inputs.NodeMemoryBytes),
		gauge("node_cpu_hourly_cost", node, *inputs.CPUPrice),
		gauge("node_ram_hourly_cost", node, *inputs.MemoryPrice),
		gauge("node_total_hourly_cost", node, nodeTotal),
		gauge("kube_node_labels", merged(node, prefixed(inputs.NodeLabels)), Int(1)),
		gauge("kube_pod_container_status_running", pod, Int(1)),
		gauge("kube_pod_labels", merged(pod, prefixed(inputs.PodLabels)), Int(1)),
		gauge("container_cpu_allocation", pod, *inputs.ContainerCPUAllocationCores),
		gauge("container_memory_allocation_bytes", pod, *inputs.ContainerMemoryAllocation),
		gauge("container_memory_working_set_bytes", pod, *inputs.ContainerMemoryUsageBytes),
		{name: "container_cpu_usage_seconds_total", labels: pod, mode: modeCPUUsage, kind: "counter"},
		gauge("kube_pod_container_resource_requests", merged(pod, Labels{"resource": "cpu", "unit": "core"}), *inputs.ContainerCPURequestCores),
		gauge("kube_pod_container_resource_requests", merged(pod, Labels{"resource": "memory", "unit": "byte"}), *inputs.ContainerMemoryRequestBytes),
		gauge("pod_info", Labels{"cluster_id": "pilot", "uid": params.PodUID, "pod": "pod-000000", "node_uid": params.NodeUID, "namespace_uid": params.NamespaceUID}, Int(1)),
	}
	if params.ClusterUID != "" {
		cpu, memory := Labels{"resource": "cpu", "unit": "core"}, Labels{"resource": "memory", "unit": "byte"}
		series = append(series,
			gauge("cluster_info", Labels{"cluster_id": "pilot", "uid": params.ClusterUID, "provider": "custom", "region": "test-region", "kubemodel_version": "3"}, Int(1)),
			gauge("namespace_info", Labels{"cluster_id": "pilot", "namespace": "default", "uid": params.NamespaceUID}, Int(1)),
			gauge("node_info", node, Int(1)),
			gauge("kube_node_status_capacity", merged(node, cpu), *inputs.NodeCPUCores),
			gauge("kube_node_status_capacity", merged(node, memory), *inputs.NodeMemoryBytes),
			gauge("kube_node_status_allocatable", merged(node, cpu), *inputs.NodeCPUCores),
			gauge("kube_node_status_allocatable", merged(node, memory), *inputs.NodeMemoryBytes),
		)
	}
	if gpu := inputs.GPU; gpu != nil {
		resource := "nvidia_com_gpu"
		if gpu.Shared {
			resource = "nvidia_com_gpu_shared"
		}
		allocation := gpu.Count
		if gpu.Allocation != nil {
			allocation = *gpu.Allocation
		}
		insertAt := 0
		for i, entry := range series {
			if entry.name == "pod_info" {
				insertAt = i
				break
			}
		}
		request := gauge("kube_pod_container_resource_requests", merged(pod, Labels{"resource": resource, "unit": "integer"}), gpu.Count)
		series = append(series[:insertAt], append([]baselineEntry{request}, series[insertAt:]...)...)
		series = append(series,
			gauge("node_gpu_count", node, gpu.Count),
			gauge("node_gpu_hourly_cost", node, gpu.PricePerHour),
			gauge("container_gpu_allocation", pod, allocation),
			gauge("DCGM_FI_PROF_GR_ENGINE_ACTIVE", merged(pod, Labels{"pod_uid": params.PodUID}), gpu.Usage),
		)
	}
	for _, direction := range []struct {
		name          string
		first, second *Num
	}{{"receive", inputs.NetworkReceiveRate, inputs.NetworkSecondReceiveRate}, {"transmit", inputs.NetworkTransmitRate, inputs.NetworkSecondTransmit}} {
		name := "container_network_" + direction.name + "_bytes_total"
		if direction.first != nil {
			series = append(series, rateCounter(name, merged(pod, Labels{"interface": "eth0"}), *direction.first))
		}
		if direction.second != nil {
			series = append(series, rateCounter(name, merged(pod, Labels{"interface": "eth1"}), *direction.second))
		}
	}
	if prices := inputs.NetworkEgressPrices; prices != nil {
		for _, route := range []struct{ internet, sameRegion string }{{"false", "true"}, {"false", "false"}, {"true", "false"}} {
			labels := merged(pod, Labels{"pod_name": "pod-000000", "internet": route.internet, "same_zone": "false", "same_region": route.sameRegion})
			if inputs.NetworkInternetService != "" {
				labels["service"] = inputs.NetworkInternetService
			}
			series = append(series, rateCounter("kubecost_pod_network_egress_bytes_total", labels, *inputs.NetworkEgressRate))
			if inputs.NetworkIngressRate != nil {
				series = append(series, rateCounter("kubecost_pod_network_ingress_bytes_total", labels, *inputs.NetworkIngressRate))
			}
		}
		for _, destination := range prices.Keys {
			series = append(series, gauge("kubecost_network_"+destination+"_egress_cost", Labels{"cluster_id": "pilot"}, prices.Values[destination]))
		}
	}
	if volume := inputs.Volume; volume != nil {
		pv := Labels{"cluster_id": "pilot", "persistentvolume": volume.PVName, "uid": params.PVUID}
		pvc := Labels{"cluster_id": "pilot", "namespace": "default", "persistentvolumeclaim": volume.PVCName, "uid": params.PVCUID}
		series = append(series,
			gauge("kube_persistentvolume_capacity_bytes", pv, volume.Bytes),
			gauge("pv_hourly_cost", merged(pv, Labels{"volumename": volume.PVName, "provider_id": volume.ProviderID}), volume.PricePerGiBHour),
			gauge("kubecost_pv_info", merged(pv, Labels{"provider_id": volume.ProviderID, "storageclass": volume.StorageClass}), Int(1)),
			gauge("kube_persistentvolumeclaim_info", merged(pvc, Labels{"volumename": volume.PVName, "storageclass": volume.StorageClass}), Int(1)),
			gauge("kube_persistentvolumeclaim_resource_requests_storage_bytes", pvc, volume.RequestedBytes),
			gauge("kubelet_volume_stats_used_bytes", pvc, volume.UsedBytes),
			gauge("pod_pvc_allocation", merged(pod, Labels{"persistentvolume": volume.PVName, "persistentvolumeclaim": volume.PVCName}), volume.Bytes),
		)
	}
	if inputs.OmitRequests {
		series = filterSeries(series, func(e baselineEntry) bool { return e.name != "kube_pod_container_resource_requests" })
	}
	if phase := inputs.PodPhase; phase != nil {
		series = filterSeries(series, func(e baselineEntry) bool {
			return !strings.HasPrefix(e.name, "container_") && !strings.HasPrefix(e.name, "kube_pod_") && e.name != "pod_info"
		})
		if *phase == "pending" {
			unscheduled := Labels{"cluster_id": "pilot", "namespace": "default", "pod": "pod-000000", "uid": params.PodUID}
			series = append(series, gauge("kube_pod_labels", merged(unscheduled, prefixed(inputs.PodLabels)), Int(1)))
		}
	}
	if len(inputs.NamespaceLabels) > 0 {
		labels := merged(Labels{"cluster_id": "pilot", "namespace": "default", "uid": params.NamespaceUID}, prefixed(inputs.NamespaceLabels))
		series = append(series, gauge("kube_namespace_labels", labels, Int(1)))
	}
	return series
}

func filterSeries(series []baselineEntry, keep func(baselineEntry) bool) []baselineEntry {
	kept := series[:0:0]
	for _, entry := range series {
		if keep(entry) {
			kept = append(kept, entry)
		}
	}
	return kept
}

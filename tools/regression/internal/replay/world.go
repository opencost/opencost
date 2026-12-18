package replay

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const (
	// GiB is the byte count memory prices are quoted against.
	GiB          = 1 << 30
	NodeName     = "node-000000"
	ProviderID   = "pilot-provider"
	conflictText = "_conflict"
)

// World is a world fixture (world-*.json): several simulated pods, workloads, volumes and
// clusters described at once.
type World struct {
	ID       string        `json:"id"`
	Inputs   WorldInputs   `json:"inputs"`
	Objects  WorldObjects  `json:"objects"`
	Clusters []ClusterSpec `json:"clusters"`
}

type WorldInputs struct {
	NodeCPUCores      Num    `json:"node_cpu_cores"`
	NodeMemoryBytes   Num    `json:"node_memory_bytes"`
	CPUPrice          Num    `json:"cpu_price"`
	MemoryPrice       Num    `json:"memory_price"`
	ResolutionSeconds *Num   `json:"resolution_seconds"`
	Days              *Num   `json:"days"`
	ClusterLabel      string `json:"cluster_label"`
	GPUCount          *Num   `json:"gpu_count"`
	GPUPrice          *Num   `json:"gpu_price"`
}

type WorldObjects struct {
	Pods      []Pod      `json:"pods"`
	Workloads []Workload `json:"workloads"`
	Volumes   []Volume   `json:"volumes"`
}

// ClusterSpec adds a simulated cluster whose pods share the pilot's names but not its
// identities; PodOverrides replace fields of the pilot's pod of the same name.
type ClusterSpec struct {
	ID           string                     `json:"id"`
	NodeCPUScale *Num                       `json:"node_cpu_scale"`
	PodOverrides map[string]json.RawMessage `json:"pod_overrides"`
}

// Pod is a pod in a world fixture, and the same pod once resolved against the cluster.
type Pod struct {
	Cluster       string            `json:"cluster,omitempty"`
	Namespace     string            `json:"namespace"`
	Name          string            `json:"name"`
	UID           string            `json:"uid,omitempty"`
	Container     string            `json:"container,omitempty"`
	Node          string            `json:"node,omitempty"`
	Labels        map[string]string `json:"labels"`
	CPURequest    Num               `json:"cpu_request"`
	CPUUsage      Num               `json:"cpu_usage"`
	MemoryRequest Num               `json:"memory_request"`
	MemoryUsage   Num               `json:"memory_usage"`
	Active        [2]int64          `json:"active"`
	EndState      string            `json:"end_state,omitempty"`
	Incarnations  []Incarnation     `json:"incarnations,omitempty"`
	Owner         *Owner            `json:"owner"`
	PVCs          []string          `json:"pvcs"`
	GPU           *PodGPU           `json:"gpu"`
	KubeState     string            `json:"kube_state,omitempty"`
}

type Incarnation struct {
	ID     string   `json:"id"`
	Active [2]int64 `json:"active"`
}

type Owner struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	UID  string `json:"uid"`
}

type PodGPU struct {
	Count          Num               `json:"count"`
	Usage          Num               `json:"usage"`
	Allocation     *Num              `json:"allocation,omitempty"`
	ExporterLabels map[string]string `json:"exporter_labels,omitempty"`
}

// Workload is a Deployment or a CronJob with one pre-created Job.
type Workload struct {
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Replicas  int    `json:"replicas"`
	Job       string `json:"job"`
	Template  Pod    `json:"template"`
}

// Volume is a PersistentVolume and, when PVC is set, its bound claim.
type Volume struct {
	PV              string `json:"pv"`
	PVC             string `json:"pvc"`
	Namespace       string `json:"namespace"`
	StorageClass    string `json:"storage_class"`
	Bytes           Num    `json:"bytes"`
	RequestedBytes  Num    `json:"requested_bytes"`
	UsedBytes       Num    `json:"used_bytes"`
	PricePerGiBHour Num    `json:"price_per_gib_hour"`
	ProviderID      string `json:"provider_id"`
	Duplicate       bool   `json:"duplicate"`
	UID             string `json:"uid,omitempty"`
	PVCUID          string `json:"pvc_uid,omitempty"`
}

// LoadWorld reads a world fixture by path.
func LoadWorld(path string) (*World, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var world World
	if err := json.Unmarshal(data, &world); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	var shape struct {
		Objects map[string]json.RawMessage `json:"objects"`
	}
	if err := json.Unmarshal(data, &shape); err != nil || len(shape.Objects) == 0 {
		return nil, fmt.Errorf("%s is not a world fixture", filepath.Base(path))
	}
	return &world, nil
}

var nonLabelChars = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// SanitizedLabels prefixes and sanitizes pod labels as kube-state-metrics does. Two keys that
// sanitize to the same name cannot share one Prometheus label, so the later one in sorted key
// order gets a _conflictN suffix.
func SanitizedLabels(labels map[string]string) Labels {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := Labels{}
	for _, key := range keys {
		name := "label_" + nonLabelChars.ReplaceAllString(key, "_")
		candidate := name
		for suffix := 1; ; suffix++ {
			if _, taken := result[candidate]; !taken {
				break
			}
			candidate = name + conflictText + strconv.Itoa(suffix)
		}
		result[candidate] = labels[key]
	}
	return result
}

// Prices are the node prices a pod's cost derives from.
type Prices struct {
	CPU    float64
	Memory float64
	GPU    float64
}

// Cost is the cost of one pod over some hours.
type Cost struct {
	Hours float64
	CPU   float64
	RAM   float64
	GPU   float64
}

// PodCost is the independent cost of a pod over its whole active span, from requests and
// prices, never from product output.
func PodCost(pod Pod, prices Prices) Cost {
	return PodCostOver(pod, prices, float64(pod.Active[0]-pod.Active[1]))
}

// PodCostOver is PodCost over an explicit number of hours.
func PodCostOver(pod Pod, prices Prices, hours float64) Cost {
	cost := Cost{
		Hours: hours,
		CPU:   hours * max(pod.CPURequest.Float(), pod.CPUUsage.Float()) * prices.CPU,
		RAM:   hours * max(pod.MemoryRequest.Float(), pod.MemoryUsage.Float()) / GiB * prices.Memory,
	}
	if pod.GPU != nil {
		cost.GPU = hours * pod.GPU.Count.Float() * prices.GPU
	}
	return cost
}

// Manifests are the cluster-scoped objects a world needs before its pods.
type Manifests struct {
	Namespaces []map[string]any
	Volumes    []map[string]any
	Claims     []map[string]any
}

// KubernetesManifests returns the namespaces, volumes and claims to apply to the cluster.
func KubernetesManifests(world *World) Manifests {
	var manifests Manifests
	namespaces := map[string]bool{}
	for _, pod := range world.Objects.Pods {
		namespaces[pod.Namespace] = true
	}
	for _, workload := range world.Objects.Workloads {
		namespaces[workload.Namespace] = true
	}
	for _, volume := range world.Objects.Volumes {
		if volume.PVC != "" {
			namespaces[volume.Namespace] = true
		}
	}
	names := make([]string, 0, len(namespaces))
	for name := range namespaces {
		if name != "default" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		manifests.Namespaces = append(manifests.Namespaces, map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": name}})
	}
	for _, volume := range world.Objects.Volumes {
		spec := map[string]any{
			"capacity": map[string]any{"storage": volume.Bytes.String()}, "accessModes": []string{"ReadWriteMany"},
			"persistentVolumeReclaimPolicy": "Retain", "storageClassName": volume.StorageClass,
			"hostPath": map[string]any{"path": "/simulated-" + volume.PV},
		}
		if volume.PVC != "" {
			spec["claimRef"] = map[string]any{"namespace": volume.Namespace, "name": volume.PVC}
			manifests.Claims = append(manifests.Claims, map[string]any{
				"apiVersion": "v1", "kind": "PersistentVolumeClaim",
				"metadata": map[string]any{"name": volume.PVC, "namespace": volume.Namespace},
				"spec": map[string]any{
					"accessModes": []string{"ReadWriteMany"}, "resources": map[string]any{"requests": map[string]any{"storage": volume.RequestedBytes.String()}},
					"storageClassName": volume.StorageClass, "volumeName": volume.PV,
				},
			})
		}
		manifests.Volumes = append(manifests.Volumes, map[string]any{"apiVersion": "v1", "kind": "PersistentVolume", "metadata": map[string]any{"name": volume.PV}, "spec": spec})
	}
	return manifests
}

// PodManifest is the Pod to create for a simulated pod, pinned to the simulated node.
func PodManifest(pod Pod, name string, workloadLabels map[string]string) map[string]any {
	requests := map[string]any{"cpu": pod.CPURequest.String(), "memory": strconv.FormatInt(pod.MemoryRequest.Int64(), 10)}
	container := map[string]any{"name": "container-0", "image": "registry.k8s.io/pause:3.10", "resources": map[string]any{"requests": requests}}
	spec := map[string]any{"nodeName": NodeName, "containers": []any{container}}
	if len(pod.PVCs) > 0 {
		mounts, volumes := []any{}, []any{}
		for i, claim := range pod.PVCs {
			volume := fmt.Sprintf("data-%d", i)
			mounts = append(mounts, map[string]any{"name": volume, "mountPath": "/" + volume})
			volumes = append(volumes, map[string]any{"name": volume, "persistentVolumeClaim": map[string]any{"claimName": claim}})
		}
		container["volumeMounts"] = mounts
		spec["volumes"] = volumes
	}
	if pod.GPU != nil {
		count := pod.GPU.Count.String()
		requests["nvidia.com/gpu"] = count
		container["resources"].(map[string]any)["limits"] = map[string]any{"nvidia.com/gpu": count}
	}
	labels := map[string]any{}
	for key, value := range pod.Labels {
		labels[key] = value
	}
	for key, value := range workloadLabels {
		labels[key] = value
	}
	return map[string]any{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name, "namespace": pod.Namespace, "labels": labels}, "spec": spec}
}

// WorkloadManifests returns the Deployment, or the CronJob and its Job. The Job's owner
// reference carries the CronJob's UID once uids["cronjob"] is known.
func WorkloadManifests(workload Workload, uids map[string]string) ([]map[string]any, error) {
	template := workload.Template
	template.Namespace = workload.Namespace
	pod := PodManifest(template, "template", map[string]string{"regression/workload": workload.Name})
	podSpec := pod["spec"].(map[string]any)
	specTemplate := map[string]any{"metadata": map[string]any{"labels": pod["metadata"].(map[string]any)["labels"]}, "spec": podSpec}
	meta := map[string]any{"name": workload.Name, "namespace": workload.Namespace}
	switch workload.Kind {
	case "Deployment":
		return []map[string]any{{
			"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta,
			"spec": map[string]any{"replicas": workload.Replicas, "selector": map[string]any{"matchLabels": map[string]any{"regression/workload": workload.Name}}, "template": specTemplate},
		}}, nil
	case "CronJob":
		jobSpec := map[string]any{"restartPolicy": "Never"}
		for key, value := range podSpec {
			jobSpec[key] = value
		}
		specTemplate["spec"] = jobSpec
		cronjob := map[string]any{
			"apiVersion": "batch/v1", "kind": "CronJob", "metadata": meta,
			"spec": map[string]any{"schedule": "0 0 1 1 *", "suspend": true, "jobTemplate": map[string]any{"spec": map[string]any{"template": specTemplate}}},
		}
		uid, ok := uids["cronjob"]
		if !ok {
			uid = "PENDING"
		}
		job := map[string]any{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{
				"name": workload.Job, "namespace": workload.Namespace,
				"ownerReferences": []any{map[string]any{"apiVersion": "batch/v1", "kind": "CronJob", "name": workload.Name, "uid": uid, "controller": true, "blockOwnerDeletion": true}},
			},
			"spec": map[string]any{"template": specTemplate},
		}
		return []map[string]any{cronjob, job}, nil
	}
	return nil, fmt.Errorf("unsupported workload kind %s", workload.Kind)
}

// Resolved is the replay input: the fixture combined with the identities read back from
// the cluster. Both telemetry generators replay it.
type Resolved struct {
	ResolutionSeconds int                 `json:"resolution_seconds"`
	Days              int                 `json:"days"`
	ClusterLabel      string              `json:"cluster_label"`
	Node              ResolvedNode        `json:"node"`
	Clusters          []ResolvedCluster   `json:"clusters"`
	Namespaces        []ResolvedNamespace `json:"namespaces"`
	Pods              []Pod               `json:"pods"`
	ReplicaSets       []ReplicaSet        `json:"replicasets"`
	Deployments       []Deployment        `json:"deployments"`
	Volumes           []Volume            `json:"volumes"`
}

type ResolvedNode struct {
	Name       string `json:"name"`
	CPU        Num    `json:"cpu"`
	Memory     Num    `json:"memory"`
	CPUPrice   Num    `json:"cpu_price"`
	MemPrice   Num    `json:"memory_price"`
	ProviderID string `json:"provider_id"`
	GPUCount   Num    `json:"gpu_count"`
	GPUPrice   Num    `json:"gpu_price"`
}

type ResolvedCluster struct {
	ID           string `json:"id"`
	NodeUID      string `json:"node_uid"`
	NodeCPUScale Num    `json:"node_cpu_scale"`
}

type ResolvedNamespace struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
}

type ReplicaSet struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	UID       string `json:"uid"`
	Owner     *Owner `json:"owner"`
}

type Deployment struct {
	Name        string            `json:"name"`
	Namespace   string            `json:"namespace"`
	UID         string            `json:"uid"`
	MatchLabels map[string]string `json:"match_labels"`
}

// Observed is what the probe read back from the cluster after applying the manifests.
type Observed struct {
	NodeUID     string                    `json:"node_uid"`
	Namespaces  map[string]string         `json:"namespaces"`
	Pods        []ObservedPod             `json:"pods"`
	ReplicaSets []ReplicaSet              `json:"replicasets"`
	Deployments []Deployment              `json:"deployments"`
	Volumes     map[string]ObservedVolume `json:"volumes"`
}

// ObservedPod is one pod the cluster holds. Spec names a fixture pod, Workload a workload
// whose template the pod came from; Active, when set, overrides the fixture's span.
type ObservedPod struct {
	Cluster   string            `json:"cluster"`
	Namespace string            `json:"namespace"`
	Name      string            `json:"name"`
	UID       string            `json:"uid"`
	Spec      string            `json:"spec"`
	Workload  string            `json:"workload"`
	Active    []int64           `json:"active"`
	Labels    map[string]string `json:"labels"`
	Owner     *Owner            `json:"owner"`
	KubeState string            `json:"kube_state"`
}

type ObservedVolume struct {
	UID    string `json:"uid"`
	PVCUID string `json:"pvc_uid"`
}

// Resolve combines the fixture with the identities read from the cluster.
func Resolve(world *World, observed Observed) (*Resolved, error) {
	inputs := world.Inputs
	resolved := &Resolved{
		ResolutionSeconds: 300, Days: 1, ClusterLabel: "cluster_id",
		Node:        ResolvedNode{Name: NodeName, CPU: inputs.NodeCPUCores, Memory: inputs.NodeMemoryBytes, CPUPrice: inputs.CPUPrice, MemPrice: inputs.MemoryPrice, ProviderID: ProviderID},
		Deployments: observed.Deployments, ReplicaSets: observed.ReplicaSets,
	}
	if inputs.ResolutionSeconds != nil {
		resolved.ResolutionSeconds = int(inputs.ResolutionSeconds.Int64())
	}
	if inputs.Days != nil {
		resolved.Days = int(inputs.Days.Int64())
	}
	if inputs.ClusterLabel != "" {
		resolved.ClusterLabel = inputs.ClusterLabel
	}
	if inputs.GPUCount != nil {
		resolved.Node.GPUCount = *inputs.GPUCount
	}
	if inputs.GPUPrice != nil {
		resolved.Node.GPUPrice = *inputs.GPUPrice
	}
	clusters := world.Clusters
	if len(clusters) == 0 {
		clusters = []ClusterSpec{{ID: "pilot"}}
	}
	for _, cluster := range clusters {
		nodeUID := observed.NodeUID
		if cluster.ID != "pilot" {
			nodeUID = syntheticUID(cluster.ID, "node")
		}
		scale := Int(1)
		if cluster.NodeCPUScale != nil {
			scale = *cluster.NodeCPUScale
		}
		resolved.Clusters = append(resolved.Clusters, ResolvedCluster{ID: cluster.ID, NodeUID: nodeUID, NodeCPUScale: scale})
	}
	names := make([]string, 0, len(observed.Namespaces))
	for name := range observed.Namespaces {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		resolved.Namespaces = append(resolved.Namespaces, ResolvedNamespace{Name: name, UID: observed.Namespaces[name]})
	}
	for _, item := range observed.Pods {
		var spec Pod
		if item.Workload != "" {
			i := slices.IndexFunc(world.Objects.Workloads, func(w Workload) bool { return w.Name == item.Workload })
			if i < 0 {
				return nil, fmt.Errorf("pod %s names unknown workload %s", item.Name, item.Workload)
			}
			spec = world.Objects.Workloads[i].Template
		} else {
			i := slices.IndexFunc(world.Objects.Pods, func(p Pod) bool { return p.Name == item.Spec })
			if i < 0 {
				return nil, fmt.Errorf("pod %s names unknown spec %s", item.Name, item.Spec)
			}
			spec = world.Objects.Pods[i]
		}
		active := spec.Active
		if len(item.Active) > 0 {
			active = [2]int64(item.Active)
		}
		labels := map[string]string{}
		for key, value := range spec.Labels {
			labels[key] = value
		}
		for key, value := range item.Labels {
			labels[key] = value
		}
		cluster := item.Cluster
		if cluster == "" {
			cluster = "pilot"
		}
		state := item.KubeState
		if state == "" {
			state = "running"
		}
		resolved.Pods = append(resolved.Pods, Pod{
			Cluster: cluster, Namespace: item.Namespace, Name: item.Name, UID: item.UID, Container: "container-0", Node: NodeName, Labels: labels,
			CPURequest: spec.CPURequest, CPUUsage: spec.CPUUsage, MemoryRequest: spec.MemoryRequest, MemoryUsage: spec.MemoryUsage,
			Active: active, Owner: item.Owner, PVCs: orEmpty(spec.PVCs), GPU: spec.GPU, KubeState: state,
		})
	}
	for _, volume := range world.Objects.Volumes {
		uids, ok := observed.Volumes[volume.PV]
		if !ok {
			return nil, fmt.Errorf("no identities observed for volume %s", volume.PV)
		}
		volume.UID, volume.PVCUID = uids.UID, uids.PVCUID
		resolved.Volumes = append(resolved.Volumes, volume)
	}
	if len(world.Clusters) > 0 {
		resolved.Pods = append(resolved.Pods, syntheticClusterPods(world)...)
	}
	return resolved, nil
}

func orEmpty(claims []string) []string {
	if claims == nil {
		return []string{}
	}
	return claims
}

func syntheticUID(parts ...string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("https://regression.invalid/"+strings.Join(parts, "/"))).String()
}

// syntheticClusterPods are the pods of the non-pilot clusters: the pilot's pod names with
// other identities and sizes.
func syntheticClusterPods(world *World) []Pod {
	var result []Pod
	for _, cluster := range world.Clusters {
		if cluster.ID == "pilot" {
			continue
		}
		for _, pod := range world.Objects.Pods {
			spec := pod
			if override, ok := cluster.PodOverrides[pod.Name]; ok {
				var fields map[string]json.RawMessage
				if json.Unmarshal(override, &fields) == nil {
					if _, replaces := fields["labels"]; replaces {
						spec.Labels = nil
					}
					_ = json.Unmarshal(override, &spec)
				}
			}
			result = append(result, Pod{
				Cluster: cluster.ID, Namespace: pod.Namespace, Name: pod.Name, UID: syntheticUID(cluster.ID, pod.Namespace, pod.Name), Container: "container-0", Node: NodeName,
				Labels: spec.Labels, CPURequest: spec.CPURequest, CPUUsage: spec.CPUUsage, MemoryRequest: spec.MemoryRequest, MemoryUsage: spec.MemoryUsage,
				Active: spec.Active, PVCs: []string{}, KubeState: "running",
			})
		}
	}
	return result
}

// LoadResolved reads a resolved world file.
func LoadResolved(path string) (*Resolved, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var resolved Resolved
	if err := json.Unmarshal(data, &resolved); err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return &resolved, nil
}

// EmitOpenMetrics writes the world's historical series. anchorEpoch is the UTC midnight T in
// seconds.
func EmitOpenMetrics(w io.Writer, resolved *Resolved, anchorEpoch int64) error {
	cadence := int64(resolved.ResolutionSeconds)
	end := anchorEpoch
	start := end - secondsPerDay*int64(resolved.Days)
	clusterKey := resolved.ClusterLabel
	node := resolved.Node
	namespaces := map[string]string{}
	for _, namespace := range resolved.Namespaces {
		namespaces[namespace.Name] = namespace.UID
	}
	var series []outSeries
	add := func(name string, labels Labels, value Num, first, stop int64) {
		series = append(series, outSeries{name: name, labels: labels, kind: "gauge", first: first, stop: stop, reading: constant(value)})
	}
	addGauge := func(name string, labels Labels, value Num) { add(name, labels, value, start-600, end+1) }
	addCounter := func(name string, labels Labels, rate Num, first, stop int64) {
		series = append(series, outSeries{name: name, labels: labels, kind: "counter", first: first, stop: stop, reading: counter(first, rate)})
	}

	add("up", Labels{"job": "fixture"}, Int(1), start-600, end+86401)
	for _, cluster := range resolved.Clusters {
		nodeLabels := Labels{clusterKey: cluster.ID, "node": node.Name, "uid": cluster.NodeUID, "provider_id": node.ProviderID, "instance_type": "simulated"}
		cpu, memory := node.CPU.Mul(cluster.NodeCPUScale), node.Memory.Mul(cluster.NodeCPUScale)
		addGauge("kube_node_status_capacity_cpu_cores", nodeLabels, cpu)
		addGauge("kube_node_status_allocatable_cpu_cores", nodeLabels, cpu)
		addGauge("kube_node_status_capacity_memory_bytes", nodeLabels, memory)
		addGauge("kube_node_status_allocatable_memory_bytes", nodeLabels, memory)
		add("node_cpu_hourly_cost", nodeLabels, node.CPUPrice, start-3600, end+3601)
		addGauge("node_ram_hourly_cost", nodeLabels, node.MemPrice)
		total := cpu.Float()*node.CPUPrice.Float() + memory.Float()/GiB*node.MemPrice.Float() + node.GPUCount.Float()*node.GPUPrice.Float()
		addGauge("node_total_hourly_cost", nodeLabels, Float(total))
		addGauge("kube_node_labels", nodeLabels, Int(1))
		if node.GPUCount.Float() != 0 {
			addGauge("node_gpu_count", nodeLabels, node.GPUCount)
			addGauge("node_gpu_hourly_cost", nodeLabels, node.GPUPrice)
		}
	}
	for _, pod := range resolved.Pods {
		cid := pod.Cluster
		labels := Labels{clusterKey: cid, "namespace": pod.Namespace, "pod": pod.Name, "node": pod.Node, "uid": pod.UID, "container": pod.Container, "provider_id": node.ProviderID}
		i := slices.IndexFunc(resolved.Clusters, func(c ResolvedCluster) bool { return c.ID == cid })
		if i < 0 {
			return fmt.Errorf("pod %s belongs to unknown cluster %s", pod.Name, cid)
		}
		nodeUID := resolved.Clusters[i].NodeUID
		first, stop := end-pod.Active[0]*3600, end-pod.Active[1]*3600+1
		addWindowed := func(name string, labels Labels, value Num) { add(name, labels, value, first, stop) }
		addWindowed("kube_pod_container_status_running", labels, Int(1))
		addWindowed("kube_pod_labels", merged(labels, SanitizedLabels(pod.Labels)), Int(1))
		addWindowed("container_cpu_allocation", labels, pod.CPURequest)
		addWindowed("container_memory_allocation_bytes", labels, pod.MemoryRequest)
		addWindowed("container_memory_working_set_bytes", labels, pod.MemoryUsage)
		addCounter("container_cpu_usage_seconds_total", labels, pod.CPUUsage, first, stop)
		addWindowed("kube_pod_container_resource_requests", merged(labels, Labels{"resource": "cpu", "unit": "core"}), pod.CPURequest)
		addWindowed("kube_pod_container_resource_requests", merged(labels, Labels{"resource": "memory", "unit": "byte"}), pod.MemoryRequest)
		addWindowed("pod_info", Labels{clusterKey: cid, "uid": pod.UID, "pod": pod.Name, "node_uid": nodeUID, "namespace_uid": namespaces[pod.Namespace]}, Int(1))
		if owner := pod.Owner; owner != nil {
			addWindowed("kube_pod_owner", Labels{clusterKey: cid, "namespace": pod.Namespace, "pod": pod.Name, "uid": pod.UID, "owner_kind": owner.Kind, "owner_name": owner.Name, "owner_uid": owner.UID, "controller": "true"}, Int(1))
		}
		if gpu := pod.GPU; gpu != nil {
			allocation := gpu.Count
			if gpu.Allocation != nil {
				allocation = *gpu.Allocation
			}
			addWindowed("kube_pod_container_resource_requests", merged(labels, Labels{"resource": "nvidia_com_gpu", "unit": "integer"}), gpu.Count)
			addWindowed("container_gpu_allocation", labels, allocation)
			addWindowed("DCGM_FI_PROF_GR_ENGINE_ACTIVE", merged(labels, Labels{"pod_uid": pod.UID}, gpu.ExporterLabels), gpu.Usage)
		}
		for _, claim := range pod.PVCs {
			j := slices.IndexFunc(resolved.Volumes, func(v Volume) bool { return v.PVC == claim && v.Namespace == pod.Namespace })
			if j < 0 {
				return fmt.Errorf("pod %s mounts claim %s that no volume binds", pod.Name, claim)
			}
			volume := resolved.Volumes[j]
			addWindowed("pod_pvc_allocation", merged(labels, Labels{"persistentvolume": volume.PV, "persistentvolumeclaim": claim}), volume.RequestedBytes)
		}
	}
	for _, replicaSet := range resolved.ReplicaSets {
		labels := Labels{clusterKey: "pilot", "namespace": replicaSet.Namespace, "replicaset": replicaSet.Name, "uid": replicaSet.UID, "owner_kind": "<none>", "owner_name": "<none>", "owner_uid": "", "controller": "<none>"}
		if owner := replicaSet.Owner; owner != nil {
			labels["owner_kind"], labels["owner_name"], labels["owner_uid"], labels["controller"] = owner.Kind, owner.Name, owner.UID, "true"
		}
		addGauge("kube_replicaset_owner", labels, Int(1))
	}
	for _, deployment := range resolved.Deployments {
		// The selector, as the cost model exports it, is how pods are attributed to a Deployment.
		addGauge("deployment_match_labels", merged(Labels{clusterKey: "pilot", "namespace": deployment.Namespace, "deployment": deployment.Name, "uid": deployment.UID}, SanitizedLabels(deployment.MatchLabels)), Int(1))
	}
	for _, volume := range resolved.Volumes {
		pv := Labels{clusterKey: "pilot", "persistentvolume": volume.PV, "uid": volume.UID}
		copies := []Labels{{}}
		if volume.Duplicate {
			copies = append(copies, Labels{"instance": "kube-state-metrics-replica-b"})
		}
		for _, extra := range copies {
			addGauge("kube_persistentvolume_capacity_bytes", merged(pv, extra), volume.Bytes)
			addGauge("pv_hourly_cost", merged(pv, extra, Labels{"volumename": volume.PV, "provider_id": volume.ProviderID}), volume.PricePerGiBHour)
			addGauge("kubecost_pv_info", merged(pv, extra, Labels{"provider_id": volume.ProviderID, "storageclass": volume.StorageClass}), Int(1))
		}
		if volume.PVC == "" {
			continue
		}
		pvc := Labels{clusterKey: "pilot", "namespace": volume.Namespace, "persistentvolumeclaim": volume.PVC, "uid": volume.PVCUID}
		for _, extra := range copies {
			addGauge("kube_persistentvolumeclaim_info", merged(pvc, extra, Labels{"volumename": volume.PV, "storageclass": volume.StorageClass}), Int(1))
			addGauge("kube_persistentvolumeclaim_resource_requests_storage_bytes", merged(pvc, extra), volume.RequestedBytes)
			addGauge("kubelet_volume_stats_used_bytes", merged(pvc, extra), volume.UsedBytes)
		}
	}
	return writeOpenMetrics(w, series, cadence)
}

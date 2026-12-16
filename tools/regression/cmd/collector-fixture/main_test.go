package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestCollectorScenarios(t *testing.T) {
	scenarios := []struct {
		name  string
		check func(*testing.T)
	}{
		{"AboveRequestFixtureWritesAllocationHistory", checkAboveRequestFixtureWritesAllocationHistory},
		{"SharedGPUReplay", checkSharedGPUReplay},
		{"DedicatedGPUReplay", checkDedicatedGPUReplay},
		{"NamespaceLabelsReplay", checkNamespaceLabelsReplay},
		{"NetworkCostReplay", checkNetworkCostReplay},
		{"NetworkInterfacesReplay", checkNetworkInterfacesReplay},
		{"NetworkResetReplay", checkNetworkResetReplay},
		{"NetworkCounterReplay", checkNetworkCounterReplay},
		{"NodeLabelsReplay", checkNodeLabelsReplay},
		{"PartialLifetimeLimitsWorkloadHistory", checkPartialLifetimeLimitsWorkloadHistory},
		{"BoundVolumeReplay", checkBoundVolumeReplay},
		{"OneMinuteReplay", checkOneMinuteReplay},
		{"BaselineWritesCollectorHistory", checkBaselineWritesCollectorHistory},
		{"BaselineRejectsNonMidnightAnchor", checkBaselineRejectsNonMidnightAnchor},
		{"BaselineRejectsNonemptyStorage", checkBaselineRejectsNonemptyStorage},
		{"ZeroRequestFixturePreservesAllocationHistory", checkZeroRequestFixturePreservesAllocationHistory},
		{"MissingRequestOmitsRequestSeries", checkMissingRequestOmitsRequestSeries},
		{"PendingPodReplaysOnlyLabels", checkPendingPodReplaysOnlyLabels},
		{"AbsentPodReplaysNoWorkload", checkAbsentPodReplaysNoWorkload},
		{"UnexpectedWALFile", checkUnexpectedWALFile},
		{"FullModelReplayIdentities", checkFullModelReplayIdentities},
		{"RestoreWALQueriesFixtureMetrics", checkRestoreWALQueriesFixtureMetrics},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, scenario.check)
	}
}

func checkRestoreWALQueriesFixtureMetrics(t *testing.T) {
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	node, pod, namespace := "4d80e6cb-bd7d-4376-9883-765346fb4b18", "6705c05a-6bea-4bd2-899d-d62b32cd0578", "5adadeba-47f0-47a0-96b1-25bcb9180630"
	if err := runWithVolumeIDs(anchor, root, "../../baseline.json", node, pod, namespace, "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	if err := restoreLiveWAL(root, node, pod, 2, 0.5); err != nil {
		t.Fatalf("production WAL restore did not expose fixture metrics: %v", err)
	}
	if err := restoreLiveWAL(root, node, "wrong-pod-uid", 2, 0.5); err == nil {
		t.Fatal("WAL restore accepted the wrong pod identity")
	}
}

func checkFullModelReplayIdentities(t *testing.T) {
	root := t.TempDir()
	cluster := "f0a7d654-283e-4478-b1fd-abf4ccf186d0"
	node := "4d80e6cb-bd7d-4376-9883-765346fb4b18"
	namespace := "5adadeba-47f0-47a0-96b1-25bcb9180630"
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../baseline.json", node, "6705c05a-6bea-4bd2-899d-d62b32cd0578", namespace, "container-0", "", "", cluster); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector", "20261212000000.bingen")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var set metric.UpdateSet
	if err := set.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{metric.ClusterInfo: cluster, metric.NamespaceInfo: namespace, metric.NodeInfo: node}
	for _, update := range set.Updates {
		if uid, ok := want[update.Name]; ok && update.Labels[source.UIDLabel] == uid {
			delete(want, update.Name)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing full-model identities: %v", want)
	}
}

func checkUnexpectedWALFile(t *testing.T) {
	for _, kind := range []string{"file", "directory", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "unexpected")
			var err error
			switch kind {
			case "file":
				err = os.WriteFile(path, []byte("unexpected"), 0o600)
			case "directory":
				err = os.Mkdir(path, 0o700)
			case "symlink":
				err = os.Symlink(filepath.Join(t.TempDir(), "other.bingen"), path+".bingen")
			}
			if err != nil {
				t.Fatal(err)
			}
			for name, check := range map[string]func() error{
				"node":    func() error { return observeNodeCPU(root, "node-uid", 2) },
				"network": func() error { return observePodNetwork(root, "pod-uid", 1000, 2000) },
			} {
				t.Run(name, func(t *testing.T) {
					err := check()
					want := kind
					if want == "symlink" {
						want = "file"
					}
					if err == nil || !strings.Contains(err.Error(), "unexpected Collector WAL "+want) {
						t.Fatalf("got %v, want unexpected Collector WAL %s error", err, want)
					}
				})
			}
		})
	}
}

func checkAboveRequestFixtureWritesAllocationHistory(t *testing.T) {
	assertAllocationHistory(t, "../../usage-above.json", map[string]float64{
		metric.ContainerCPUAllocation:         1,
		metric.ContainerMemoryAllocationBytes: 2147483648,
	})
}

func assertAllocationHistory(t *testing.T, fixture string, want map[string]float64) {
	t.Helper()
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := runWithVolumeIDs(anchor, root, fixture, "node-uid", "pod-uid", "namespace-uid", "app", "", ""); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil || len(files) != 289 {
		t.Fatalf("got %d WAL files and error %v, want 289 files", len(files), err)
	}
	data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var update metric.UpdateSet
	if err := update.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	for _, entry := range update.Updates {
		if expected, ok := want[entry.Name]; ok {
			if entry.Value != expected || entry.Labels["uid"] != "pod-uid" {
				t.Errorf("%s: got %v and labels %v, want %v for pod-uid", entry.Name, entry.Value, entry.Labels, expected)
			}
			delete(want, entry.Name)
		}
	}
	if len(want) != 0 {
		t.Fatalf("allocation updates missing: %v", want)
	}
}

func lastUpdate(t *testing.T, root string) metric.UpdateSet {
	t.Helper()
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 289 {
		t.Fatalf("expected 289 updates, got %d: %v", len(files), err)
	}
	data, err := os.ReadFile(filepath.Join(path, files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var set metric.UpdateSet
	if err := set.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	return set
}

func checkSharedGPUReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../gpu-shared.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	set := lastUpdate(t, root)
	allocation, request := false, false
	for _, update := range set.Updates {
		if update.Name == metric.ContainerGPUAllocation {
			if update.Value != 0.5 || update.Labels["uid"] != "pod-uid" {
				t.Fatalf("unexpected shared GPU allocation: %+v", update)
			}
			allocation = true
		}
		if update.Name == metric.KubePodContainerResourceRequests && update.Labels["resource"] == "nvidia_com_gpu_shared" {
			if update.Value != 1 || update.Labels["unit"] != "integer" {
				t.Fatalf("unexpected shared GPU request: %+v", update)
			}
			request = true
		}
	}
	if !allocation || !request {
		t.Fatalf("missing shared allocation %t or request %t", allocation, request)
	}
}

func checkDedicatedGPUReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../gpu-dedicated.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	set := lastUpdate(t, root)
	want := map[string]float64{metric.NodeGPUCount: 1, metric.NodeGPUHourlyCost: 0.95, metric.ContainerGPUAllocation: 1, metric.DCGMFIPROFGRENGINEACTIVE: 0.4}
	gotRequest := false
	for _, update := range set.Updates {
		if expected, ok := want[update.Name]; ok {
			if update.Value != expected {
				t.Fatalf("%s value is %g, want %g", update.Name, update.Value, expected)
			}
			if update.Name == metric.ContainerGPUAllocation && update.Labels["uid"] != "pod-uid" {
				t.Fatalf("wrong GPU pod identity: %+v", update)
			}
			delete(want, update.Name)
		}
		if update.Name == metric.KubePodContainerResourceRequests && update.Labels["resource"] == "nvidia_com_gpu" {
			if update.Value != 1 || update.Labels["unit"] != "integer" {
				t.Fatalf("unexpected GPU request: %+v", update)
			}
			gotRequest = true
		}
	}
	if len(want) != 0 || !gotRequest {
		t.Fatalf("missing GPU inputs: %v, request %t", want, gotRequest)
	}
}

func checkNamespaceLabelsReplay(t *testing.T) {
	root := t.TempDir()
	const namespaceUID = "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f"
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../namespace-labels.json", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "46b8ab45-46f6-431b-8bd3-ef823620c994", namespaceUID, "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil || len(files) != 289 {
		t.Fatalf("expected a day of five-minute WAL updates, got %d: %v", len(files), err)
	}
	for _, file := range []os.DirEntry{files[0], files[len(files)-1]} {
		data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, update := range set.Updates {
			if update.Name == metric.KubeNamespaceLabels {
				found = true
				if update.Labels["namespace"] != "default" || update.Labels["uid"] != namespaceUID || update.AdditionalInfo["label_team"] != "platform" || update.AdditionalInfo["label_cost_center"] != "engineering" {
					t.Fatalf("unexpected namespace label history: %+v", update)
				}
			}
		}
		if !found {
			t.Fatalf("namespace label history missing from %s", file.Name())
		}
	}
}

func checkNetworkCostReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../network-cost.json", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "46b8ab45-46f6-431b-8bd3-ef823620c994", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 289 {
		t.Fatalf("expected a day of five-minute WAL updates, got %d: %v", len(files), err)
	}
	data, err := os.ReadFile(filepath.Join(path, files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var set metric.UpdateSet
	if err := set.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	wantPrices := map[string]float64{metric.KubecostNetworkZoneEgressCost: 0.01, metric.KubecostNetworkRegionEgressCost: 0.02, metric.KubecostNetworkInternetEgressCost: 0.08}
	wantRoutes := map[string]bool{"false/true": true, "false/false": true, "true/false": true}
	wantIngress := map[string]bool{"false/true": true, "false/false": true, "true/false": true}
	for _, update := range set.Updates {
		if expected, ok := wantPrices[update.Name]; ok {
			if update.Value != expected {
				t.Fatalf("%s price is %g, want %g", update.Name, update.Value, expected)
			}
			delete(wantPrices, update.Name)
		}
		if update.Name == metric.KubecostPodNetworkEgressBytesTotal {
			route := update.Labels["internet"] + "/" + update.Labels["same_region"]
			if !wantRoutes[route] || update.Labels["same_zone"] != "false" || update.Labels["pod_name"] != "pod-000000" || update.Labels["service"] != "external-api" || update.Value != 90596966400 {
				t.Fatalf("unexpected egress counter: %+v", update)
			}
			delete(wantRoutes, route)
		}
		if update.Name == metric.KubecostPodNetworkIngressBytesTotal {
			route := update.Labels["internet"] + "/" + update.Labels["same_region"]
			if !wantIngress[route] || update.Labels["same_zone"] != "false" || update.Labels["pod_name"] != "pod-000000" || update.Labels["service"] != "external-api" || update.Value != 45298483200 {
				t.Fatalf("unexpected ingress counter: %+v", update)
			}
			delete(wantIngress, route)
		}
	}
	if len(wantPrices) != 0 || len(wantRoutes) != 0 || len(wantIngress) != 0 {
		t.Fatalf("missing prices %v, egress %v or ingress %v", wantPrices, wantRoutes, wantIngress)
	}
}

func checkNetworkInterfacesReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../network-interfaces.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	set := lastUpdate(t, root)
	values := map[string][]float64{}
	for _, update := range set.Updates {
		if update.Name == metric.ContainerNetworkReceiveBytesTotal || update.Name == metric.ContainerNetworkTransmitBytesTotal {
			if update.Labels["uid"] != "pod-uid" {
				t.Fatalf("wrong pod identity: %+v", update)
			}
			values[update.Name] = append(values[update.Name], update.Value)
		}
	}
	for _, check := range []struct {
		name            string
		smaller, larger float64
	}{{metric.ContainerNetworkReceiveBytesTotal, 345600000, 864000000}, {metric.ContainerNetworkTransmitBytesTotal, 518400000, 1728000000}} {
		got := values[check.name]
		sort.Float64s(got)
		if len(got) != 2 || got[0] != check.smaller || got[1] != check.larger {
			t.Fatalf("%s counters are %v, want %g and %g", check.name, got, check.smaller, check.larger)
		}
	}
}

func checkNetworkResetReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../network-reset.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 289 {
		t.Fatalf("expected 289 updates, got %d: %v", len(files), err)
	}
	for _, check := range []struct {
		index             int
		receive, transmit float64
	}{{143, 429000000, 858000000}, {144, 0, 0}, {145, 3000000, 6000000}} {
		data, err := os.ReadFile(filepath.Join(path, files[check.index].Name()))
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		want := map[string]float64{metric.ContainerNetworkReceiveBytesTotal: check.receive, metric.ContainerNetworkTransmitBytesTotal: check.transmit}
		for _, update := range set.Updates {
			if expected, ok := want[update.Name]; ok {
				if update.Value != expected || update.Labels["uid"] != "pod-uid" {
					t.Fatalf("unexpected reset counter: %+v, want %g", update, expected)
				}
				delete(want, update.Name)
			}
		}
		if len(want) != 0 {
			t.Fatalf("missing reset counters: %v", want)
		}
	}
}

func checkNetworkCounterReplay(t *testing.T) {
	root := t.TempDir()
	const podUID = "46b8ab45-46f6-431b-8bd3-ef823620c994"
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../network-traffic.json", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", podUID, "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil || len(files) != 289 {
		t.Fatalf("expected a day of five-minute WAL updates, got %d: %v", len(files), err)
	}
	data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var set metric.UpdateSet
	if err := set.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{metric.ContainerNetworkReceiveBytesTotal: 864000000, metric.ContainerNetworkTransmitBytesTotal: 1728000000}
	for _, update := range set.Updates {
		if expected, ok := want[update.Name]; ok {
			if update.Value != expected || update.Labels["uid"] != podUID || update.Labels["pod"] != "pod-000000" {
				t.Fatalf("unexpected network counter: %+v, want %g", update, expected)
			}
			delete(want, update.Name)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing network counters: %v", want)
	}
}

func checkNodeLabelsReplay(t *testing.T) {
	root := t.TempDir()
	const nodeUID = "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6"
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../node-labels.json", nodeUID, "46b8ab45-46f6-431b-8bd3-ef823620c994", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil || len(files) != 289 {
		t.Fatalf("expected a day of five-minute WAL updates, got %d: %v", len(files), err)
	}
	for _, file := range []os.DirEntry{files[0], files[len(files)-1]} {
		data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, update := range set.Updates {
			if update.Name == metric.KubeNodeLabels {
				found = true
				if update.Labels["node"] != "node-000000" || update.Labels["uid"] != nodeUID || update.AdditionalInfo["label_team"] != "core-infrastructure" || update.AdditionalInfo["label_cost_center"] != "operations" || update.AdditionalInfo["label_nodepool"] != "batch" {
					t.Fatalf("unexpected node label history: %+v", update)
				}
			}
		}
		if !found {
			t.Fatalf("node label history missing from %s", file.Name())
		}
	}
}

func checkPartialLifetimeLimitsWorkloadHistory(t *testing.T) {
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := runWithVolumeIDs(anchor, root, "../../partial-lifetime.json", "node-uid", "pod-uid", "namespace-uid", "app", "", ""); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 289 {
		t.Fatalf("got %d WAL files and error %v, want 289 files", len(files), err)
	}
	for _, tc := range []struct {
		index     int
		workload  bool
		testLabel string
	}{{71, false, "before"}, {72, true, "first"}, {216, true, "last"}, {217, false, "after"}} {
		t.Run(tc.testLabel, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(dir, files[tc.index].Name()))
			if err != nil {
				t.Fatal(err)
			}
			var update metric.UpdateSet
			if err := update.UnmarshalBinary(data); err != nil {
				t.Fatal(err)
			}
			hasWorkload, hasNode := false, false
			for _, entry := range update.Updates {
				if entry.Name == metric.KubePodContainerStatusRunning {
					hasWorkload = true
				}
				if entry.Name == metric.KubeNodeStatusCapacityCPUCores {
					hasNode = true
				}
			}
			if hasWorkload != tc.workload || !hasNode {
				t.Fatalf("workload=%v node=%v, want workload=%v and node=true", hasWorkload, hasNode, tc.workload)
			}
		})
	}
}

func checkBoundVolumeReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../pv-bound.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "pv-uid", "pvc-uid"); err != nil {
		t.Fatal(err)
	}
	set := lastUpdate(t, root)
	want := map[string]float64{metric.KubePersistentVolumeCapacityBytes: 10737418240, metric.PVHourlyCost: 0.01, metric.KubePersistentVolumeClaimInfo: 1, metric.KubePersistentVolumeClaimResourceRequestsStorageBytes: 8589934592, metric.KubeletVolumeStatsUsedBytes: 3221225472, metric.PodPVCAllocation: 10737418240}
	for _, update := range set.Updates {
		if expected, ok := want[update.Name]; ok {
			if update.Value != expected {
				t.Fatalf("%s value is %g, want %g", update.Name, update.Value, expected)
			}
			if update.Name == metric.KubePersistentVolumeCapacityBytes && update.Labels["uid"] != "pv-uid" {
				t.Fatalf("wrong PV UID: %+v", update)
			}
			if update.Name == metric.KubePersistentVolumeClaimInfo && update.Labels["uid"] != "pvc-uid" {
				t.Fatalf("wrong PVC UID: %+v", update)
			}
			if update.Name == metric.PodPVCAllocation && (update.Labels["uid"] != "pod-uid" || update.Labels["persistentvolumeclaim"] != "claim-regression") {
				t.Fatalf("wrong mount identity: %+v", update)
			}
			delete(want, update.Name)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing volume inputs: %v", want)
	}
}

func checkOneMinuteReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../resolution-1m.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 1441 {
		t.Fatalf("expected 1441 one-minute WAL updates, got %d: %v", len(files), err)
	}
	var previous int64
	for i, file := range files {
		data, err := os.ReadFile(filepath.Join(path, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var set metric.UpdateSet
		if err := set.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		timestamp := set.Timestamp.Unix()
		if i > 0 && timestamp-previous != 60 {
			t.Fatalf("timestamp spacing is %d seconds, want 60", timestamp-previous)
		}
		previous = timestamp
	}
}

func checkBaselineWritesCollectorHistory(t *testing.T) {
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := runWithVolumeIDs(anchor, root, "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app", "", ""); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(root, "Opencost", "pilot", "collector"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 289 {
		t.Fatalf("expected 289 five-minute updates, got %d", len(files))
	}
	data, err := os.ReadFile(filepath.Join(root, "Opencost", "pilot", "collector", files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var update metric.UpdateSet
	if err := update.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile("../../baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Inputs struct {
			PodLabels map[string]string `json:"pod_labels"`
		} `json:"inputs"`
	}
	if err := json.Unmarshal(fixture, &manifest); err != nil {
		t.Fatal(err)
	}
	found := false
	foundLabels := false
	for _, entry := range update.Updates {
		if entry.Name == metric.KubePodLabels {
			foundLabels = true
			for key, want := range manifest.Inputs.PodLabels {
				if got := entry.AdditionalInfo["label_"+key]; got != want {
					t.Fatalf("unexpected label %s: got %q, want %q", key, got, want)
				}
			}
			if entry.Labels["uid"] != "pod-uid" {
				t.Fatalf("unexpected label identity: %+v", entry.Labels)
			}
		}
		if entry.Name == metric.ContainerCPUUsageSecondsTotal {
			found = true
			if entry.Value != 21600 || entry.Labels["uid"] != "pod-uid" || entry.Labels["container"] != "app" {
				t.Fatalf("unexpected final counter: %+v", entry)
			}
		}
	}
	if !found {
		t.Fatal("missing workload CPU counter")
	}
	if !foundLabels {
		t.Fatal("missing pod label history")
	}
}

func checkBaselineRejectsNonMidnightAnchor(t *testing.T) {
	err := runWithVolumeIDs("2026-12-13T01:00:00Z", t.TempDir(), "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app", "", "")
	if err == nil || !strings.Contains(err.Error(), "UTC midnight") {
		t.Fatalf("expected a UTC-midnight error, got %v", err)
	}
}

func checkBaselineRejectsNonemptyStorage(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "existing"), []byte("existing data"), 0600); err != nil {
		t.Fatal(err)
	}
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	err := runWithVolumeIDs(anchor, root, "../../baseline.json", "node-uid", "pod-uid", "namespace-uid", "app", "", "")
	if err == nil || !strings.Contains(err.Error(), "must be empty") {
		t.Fatalf("expected a nonempty-storage error, got %v", err)
	}
}

func checkZeroRequestFixturePreservesAllocationHistory(t *testing.T) {
	assertAllocationHistory(t, "../../zero-request.json", map[string]float64{
		metric.ContainerCPUAllocation:         0.25,
		metric.ContainerMemoryAllocationBytes: 805306368,
	})
}

func updateNames(set metric.UpdateSet) map[string]int {
	names := map[string]int{}
	for _, update := range set.Updates {
		names[update.Name]++
	}
	return names
}

func checkMissingRequestOmitsRequestSeries(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../missing-request.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	names := updateNames(lastUpdate(t, root))
	if names[metric.KubePodContainerResourceRequests] != 0 {
		t.Fatalf("request series replayed for a pod that declares none: %v", names)
	}
	if names[metric.ContainerCPUAllocation] != 1 || names[metric.ContainerMemoryAllocationBytes] != 1 {
		t.Fatalf("allocation history must remain: %v", names)
	}
}

func checkPendingPodReplaysOnlyLabels(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../pending-pod.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	names := updateNames(lastUpdate(t, root))
	for _, name := range []string{metric.PodInfo, metric.KubePodContainerStatusRunning, metric.ContainerCPUAllocation, metric.ContainerMemoryAllocationBytes, metric.KubePodContainerResourceRequests, metric.ContainerMemoryWorkingSetBytes} {
		if names[name] != 0 {
			t.Errorf("pending pod replayed %s", name)
		}
	}
	if names[metric.KubePodLabels] != 1 {
		t.Fatalf("pending pod labels: got %d series, want 1", names[metric.KubePodLabels])
	}
	if names[metric.KubeNodeStatusCapacityCPUCores] == 0 {
		t.Fatalf("node capacity must remain for idle cost: %v", names)
	}
}

func checkAbsentPodReplaysNoWorkload(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../empty-input.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "", ""); err != nil {
		t.Fatal(err)
	}
	names := updateNames(lastUpdate(t, root))
	for _, name := range []string{metric.PodInfo, metric.KubePodLabels, metric.ContainerCPUAllocation, metric.KubePodContainerResourceRequests} {
		if names[name] != 0 {
			t.Errorf("absent pod replayed %s", name)
		}
	}
	if names[metric.KubeNodeStatusCapacityCPUCores] == 0 {
		t.Fatalf("node capacity must remain for idle cost: %v", names)
	}
}

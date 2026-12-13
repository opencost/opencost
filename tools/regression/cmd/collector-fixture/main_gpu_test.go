package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedDedicatedGPUReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../gpu-dedicated.json", "node-uid", "pod-uid", "namespace-uid", "container-0"); err != nil {
		t.Fatal(err)
	}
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

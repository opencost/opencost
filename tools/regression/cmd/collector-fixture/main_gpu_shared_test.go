package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedSharedGPUReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../gpu-shared.json", "node-uid", "pod-uid", "namespace-uid", "container-0"); err != nil {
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

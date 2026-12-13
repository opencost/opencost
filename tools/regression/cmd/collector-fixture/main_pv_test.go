package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedBoundVolumeReplay(t *testing.T) {
	root := t.TempDir()
	if err := runWithVolumeIDs("2026-12-13T00:00:00Z", root, "../../pv-bound.json", "node-uid", "pod-uid", "namespace-uid", "container-0", "pv-uid", "pvc-uid"); err != nil {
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

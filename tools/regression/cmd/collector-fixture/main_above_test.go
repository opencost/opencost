package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedAboveRequestFixtureWritesAllocationHistory(t *testing.T) {
	assertAllocationHistory(t, "../../usage-above.json", map[string]float64{
		metric.ContainerCPUAllocation:         1,
		metric.ContainerMemoryAllocationBytes: 2147483648,
	})
}

func assertAllocationHistory(t *testing.T, fixture string, want map[string]float64) {
	t.Helper()
	root := t.TempDir()
	anchor := time.Now().UTC().Truncate(24 * time.Hour).Format(time.RFC3339)
	if err := run(anchor, root, fixture, "node-uid", "pod-uid", "namespace-uid", "app"); err != nil {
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

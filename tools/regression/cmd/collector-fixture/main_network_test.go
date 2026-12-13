package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedNetworkCounterReplay(t *testing.T) {
	root := t.TempDir()
	const podUID = "46b8ab45-46f6-431b-8bd3-ef823620c994"
	if err := run("2026-12-13T00:00:00Z", root, "../../network-traffic.json", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", podUID, "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0"); err != nil {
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

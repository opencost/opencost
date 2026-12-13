package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedNodeLabelsReplay(t *testing.T) {
	root := t.TempDir()
	const nodeUID = "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6"
	if err := run("2026-12-13T00:00:00Z", root, "../../node-labels.json", nodeUID, "46b8ab45-46f6-431b-8bd3-ef823620c994", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0"); err != nil {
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

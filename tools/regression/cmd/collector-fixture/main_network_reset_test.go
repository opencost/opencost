package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedNetworkResetReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../network-reset.json", "node-uid", "pod-uid", "namespace-uid", "container-0"); err != nil {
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

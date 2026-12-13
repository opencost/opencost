package main

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedNetworkInterfacesReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../network-interfaces.json", "node-uid", "pod-uid", "namespace-uid", "container-0"); err != nil {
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
